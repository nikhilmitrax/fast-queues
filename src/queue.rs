use crate::buffer::{ReadBuffer, WriteBuffer};
use crate::claims::{OwnedReadClaim, SlotReadView};
use crate::error::{closed_error, queue_empty, queue_full, runtime_error, value_error};
use crate::py_common::{
    build_bytes_list, mpmc_step_limit, normalize_producer_claim_limit, public_producer_claim_limit,
    recv_batch_loop, resolve_get_batch_args, resolve_put_batch_args, send_batch_loop,
    send_empty_batch, validate_payload_size, validate_ring_dimensions, wait_blocking,
    PreparedManyBatch, OPTIMISTIC_INLINE_MAX_BYTES,
};
use crate::ring::{RawMpmcReadClaim, SharedRing, TryGetClaim, TryGetInto, TryGetManyClaim, TryPut};
use crate::wait::{validate_timeout, ParkAttempt};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyType};
use std::sync::Arc;

const DEFAULT_PRODUCER_CLAIM_LIMIT: usize = 64;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct Queue {
    ring: Arc<SharedRing>,
    producer_claim_limit: usize,
    producer_claim_limit_auto: bool,
}

struct RawReadGuard<'a> {
    ring: &'a SharedRing,
    raw: RawMpmcReadClaim,
}

impl Drop for RawReadGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        unsafe {
            self.ring.release_get_raw(self.raw.slot_addr, self.raw.pos);
        }
    }
}

type QueueReduceTuple = (Py<PyAny>, (String, usize, usize, Option<usize>));

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096, producer_claim_limit = None))]
    pub fn new(
        capacity: usize,
        slot_size: usize,
        producer_claim_limit: Option<usize>,
    ) -> PyResult<Self> {
        validate_ring_dimensions(capacity, slot_size, "slot_size", false)?;
        let (limit, is_auto) =
            normalize_producer_claim_limit(producer_claim_limit, DEFAULT_PRODUCER_CLAIM_LIMIT)?;
        let ring = SharedRing::create(capacity, slot_size).map_err(runtime_error)?;
        Ok(Self {
            ring: Arc::new(ring),
            producer_claim_limit: limit,
            producer_claim_limit_auto: is_auto,
        })
    }

    #[classmethod]
    #[pyo3(signature = (name, capacity, slot_size, producer_claim_limit = None))]
    fn _from_descriptor(
        _cls: &Bound<'_, PyType>,
        name: String,
        capacity: usize,
        slot_size: usize,
        producer_claim_limit: Option<usize>,
    ) -> PyResult<Self> {
        let (limit, is_auto) =
            normalize_producer_claim_limit(producer_claim_limit, DEFAULT_PRODUCER_CLAIM_LIMIT)?;
        let ring = SharedRing::open(&name, capacity, slot_size).map_err(runtime_error)?;
        Ok(Self {
            ring: Arc::new(ring),
            producer_claim_limit: limit,
            producer_claim_limit_auto: is_auto,
        })
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<QueueReduceTuple> {
        let module = py.import("fast_multiprocessing._rust")?;
        let rebuild = module
            .getattr("Queue")?
            .getattr("_from_descriptor")?
            .unbind();
        let (name, capacity, slot_size) = self.ring.descriptor();
        Ok((
            rebuild,
            (
                name.to_string(),
                capacity,
                slot_size,
                public_producer_claim_limit(
                    self.producer_claim_limit,
                    self.producer_claim_limit_auto,
                ),
            ),
        ))
    }

    #[getter]
    pub fn capacity(&self) -> usize {
        self.ring.capacity()
    }

    #[getter]
    pub fn slot_size(&self) -> usize {
        self.ring.slot_size()
    }

    #[getter]
    pub fn producer_claim_limit(&self) -> Option<usize> {
        public_producer_claim_limit(self.producer_claim_limit, self.producer_claim_limit_auto)
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.ring.is_closed()
    }

    pub fn qsize(&self) -> usize {
        self.ring.qsize()
    }

    pub fn empty(&self) -> bool {
        self.ring.qsize() == 0
    }

    pub fn full(&self) -> bool {
        self.ring.qsize() == self.ring.capacity()
    }

    pub fn close(&self) {
        self.ring.close();
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_value = None, _traceback = None))]
    fn __exit__(
        &self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_value: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        self.ring.close();
        false
    }

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let buf = ReadBuffer::get(data)?;
        let payload_len = buf.len();
        validate_payload_size(payload_len, self.ring.slot_size(), false)?;

        let src_addr = buf.addr();
        if !block || payload_len <= OPTIMISTIC_INLINE_MAX_BYTES {
            match unsafe {
                self.ring
                    .try_put_from_ptr(src_addr as *const u8, payload_len)
            } {
                TryPut::Stored => return Ok(()),
                TryPut::Closed => return Err(closed_error()),
                TryPut::Full if !block => return Err(queue_full(py)),
                TryPut::Full => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        wait_blocking(py, header_addr, false, timeout_dur, || {
            match unsafe {
                self.ring
                    .try_put_from_ptr(src_addr as *const u8, payload_len)
            } {
                TryPut::Stored => ParkAttempt::Ready(()),
                TryPut::Closed => ParkAttempt::Closed,
                TryPut::Full => ParkAttempt::Pending,
            }
        })
    }

    pub fn put_nowait(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        self.put(py, data, false, None)
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn get(&self, py: Python<'_>, block: bool, timeout: Option<f64>) -> PyResult<Py<PyBytes>> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        if !block || self.ring.slot_size() <= OPTIMISTIC_INLINE_MAX_BYTES {
            match self.ring.try_claim_get(false) {
                TryGetClaim::Loaded(claim) => {
                    let out = PyBytes::new(py, claim.as_slice()).unbind();
                    drop(claim);
                    return Ok(out);
                }
                TryGetClaim::Closed => return Err(closed_error()),
                TryGetClaim::Empty if !block => return Err(queue_empty(py)),
                TryGetClaim::Empty => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let raw = wait_blocking(py, header_addr, true, timeout_dur, || {
            match self.ring.try_claim_get_raw(false) {
                Ok(raw) => ParkAttempt::Ready(raw),
                Err(TryGetInto::Closed) => ParkAttempt::Closed,
                Err(TryGetInto::Empty) => ParkAttempt::Pending,
                Err(TryGetInto::Loaded(_) | TryGetInto::PayloadTooLarge(_)) => unreachable!(),
            }
        })?;
        let guard = RawReadGuard {
            ring: &self.ring,
            raw,
        };
        let slice =
            unsafe { std::slice::from_raw_parts(guard.raw.ptr_addr as *const u8, guard.raw.len) };
        let out = PyBytes::new(py, slice).unbind();
        drop(guard);
        Ok(out)
    }

    pub fn get_nowait(&self, py: Python<'_>) -> PyResult<Py<PyBytes>> {
        self.get(py, false, None)
    }

    #[pyo3(signature = (buffer, block = true, timeout = None))]
    pub fn get_into(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let buf = WriteBuffer::get(buffer)?;
        let max_len = buf.len();
        let dst_addr = buf.addr();
        if !block || self.ring.slot_size() <= OPTIMISTIC_INLINE_MAX_BYTES {
            match unsafe {
                self.ring
                    .try_get_into_ptr(dst_addr as *mut u8, max_len, false)
            } {
                TryGetInto::Loaded(len) => return Ok(len),
                TryGetInto::PayloadTooLarge(msg_len) => {
                    return Err(value_error(format!(
                        "buffer length {max_len} is smaller than message length {msg_len}"
                    )));
                }
                TryGetInto::Closed => return Err(closed_error()),
                TryGetInto::Empty if !block => return Err(queue_empty(py)),
                TryGetInto::Empty => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let outcome = wait_blocking(py, header_addr, true, timeout_dur, || {
            match unsafe {
                self.ring
                    .try_get_into_ptr(dst_addr as *mut u8, max_len, false)
            } {
                TryGetInto::Loaded(len) => ParkAttempt::Ready(Ok(len)),
                TryGetInto::PayloadTooLarge(msg_len) => ParkAttempt::Ready(Err(msg_len)),
                TryGetInto::Closed => ParkAttempt::Closed,
                TryGetInto::Empty => ParkAttempt::Pending,
            }
        })?;
        outcome.map_err(|msg_len| {
            value_error(format!(
                "buffer length {max_len} is smaller than message length {msg_len}"
            ))
        })
    }

    #[pyo3(signature = (messages, block = true, timeout = None))]
    pub fn put_many(
        &self,
        py: Python<'_>,
        messages: &Bound<'_, PyAny>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let slot_size = self.ring.slot_size();
        let header_addr = self.ring.header() as *const _ as usize;
        let claim_limit = self.producer_claim_limit;

        match PreparedManyBatch::prepare(py, messages, slot_size, false)? {
            PreparedManyBatch::Empty => send_empty_batch(py, header_addr),
            PreparedManyBatch::Repeated {
                ptr_addr,
                len,
                count,
                mut keepalive,
            } => {
                let total_bytes = len.saturating_mul(count);
                let res = send_batch_loop(
                    py,
                    header_addr,
                    count,
                    total_bytes,
                    block,
                    timeout_dur,
                    Some(&mut keepalive),
                    |rem| mpmc_step_limit(rem, claim_limit, block),
                    |_sent, req| unsafe {
                        self.ring.try_put_many_repeated_from_ptr(
                            ptr_addr as *const u8,
                            len,
                            req,
                            true,
                        )
                    },
                );
                drop(keepalive);
                res
            }
            PreparedManyBatch::Slices {
                slices,
                total_bytes,
                mut keepalive,
            } => {
                let total = slices.len();
                let res = send_batch_loop(
                    py,
                    header_addr,
                    total,
                    total_bytes,
                    block,
                    timeout_dur,
                    Some(&mut keepalive),
                    |rem| mpmc_step_limit(rem, claim_limit, block),
                    |sent, req| unsafe {
                        self.ring
                            .try_put_many_from_slices(&slices[sent..sent + req], true)
                    },
                );
                drop(keepalive);
                res
            }
        }
    }

    #[pyo3(signature = (max_messages, block = true, timeout = None))]
    pub fn get_many<'py>(
        &self,
        py: Python<'py>,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyList>> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let approx_bytes = max_messages
            .min(self.ring.capacity())
            .saturating_mul(self.ring.slot_size());

        if !block || approx_bytes <= OPTIMISTIC_INLINE_MAX_BYTES {
            match self.ring.try_get_many_claim(max_messages, false) {
                TryGetManyClaim::Loaded(claim) => {
                    let count = claim.len();
                    let list = unsafe {
                        build_bytes_list(py, count, |idx| {
                            let s = claim.as_slice(idx);
                            (s.as_ptr(), s.len())
                        })
                    };
                    drop(claim);
                    return list;
                }
                TryGetManyClaim::Closed => return Err(closed_error()),
                TryGetManyClaim::Empty if !block => return Err(queue_empty(py)),
                TryGetManyClaim::Empty => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let claim = wait_blocking(py, header_addr, true, timeout_dur, || {
            match self.ring.try_get_many_claim(max_messages, false) {
                TryGetManyClaim::Loaded(c) => ParkAttempt::Ready(c),
                TryGetManyClaim::Closed => ParkAttempt::Closed,
                TryGetManyClaim::Empty => ParkAttempt::Pending,
            }
        })?;
        let count = claim.len();
        let list = unsafe {
            build_bytes_list(py, count, |idx| {
                let s = claim.as_slice(idx);
                (s.as_ptr(), s.len())
            })
        };
        drop(claim);
        list
    }

    #[pyo3(signature = (buffer, max_messages = None, *, stride = None, block = true, timeout = None))]
    pub fn put_batch(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        max_messages: Option<usize>,
        stride: Option<usize>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let slot_size = self.ring.slot_size();
        let (buf, resolved_stride, count) =
            resolve_put_batch_args(buffer, max_messages, stride, slot_size, false)?;
        let src_addr = buf.addr();
        let total_bytes = resolved_stride.saturating_mul(count);
        let header_addr = self.ring.header() as *const _ as usize;
        let claim_limit = self.producer_claim_limit;

        send_batch_loop(
            py,
            header_addr,
            count,
            total_bytes,
            block,
            timeout_dur,
            None,
            |rem| mpmc_step_limit(rem, claim_limit, block),
            |sent, req| unsafe {
                let ptr = (src_addr + sent * resolved_stride) as *const u8;
                self.ring
                    .try_put_batch_from_ptr(ptr, resolved_stride, req, true)
            },
        )
    }

    #[pyo3(signature = (buffer, max_messages = None, *, stride = None, lengths = None, check = true, block = true, timeout = None))]
    #[allow(clippy::too_many_arguments)]
    pub fn get_batch_into(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        max_messages: Option<usize>,
        stride: Option<usize>,
        lengths: Option<&Bound<'_, PyAny>>,
        check: bool,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let slot_size = self.ring.slot_size();
        let (buf, lengths_buf, resolved_stride, count) =
            resolve_get_batch_args(buffer, max_messages, stride, lengths, slot_size, false)?;

        let dst_addr = buf.addr();
        let lengths_addr = lengths_buf.as_ref().map(|l| l.addr());
        let total_bytes = resolved_stride.saturating_mul(count.min(self.ring.capacity()));
        let header_addr = self.ring.header() as *const _ as usize;

        recv_batch_loop(
            py,
            header_addr,
            total_bytes,
            resolved_stride,
            block,
            timeout_dur,
            || unsafe {
                self.ring.try_get_batch_into_ptr(
                    dst_addr as *mut u8,
                    resolved_stride,
                    lengths_addr.map(|a| a as *mut u64),
                    check,
                    false,
                    count,
                )
            },
        )
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn claim_get(
        &self,
        py: Python<'_>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<SlotReadView> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        match self.ring.try_claim_get_raw(false) {
            Ok(raw) => {
                return Ok(SlotReadView::new(OwnedReadClaim::Mpmc {
                    ring: Arc::clone(&self.ring),
                    slot_addr: raw.slot_addr,
                    pos: raw.pos,
                    ptr_addr: raw.ptr_addr,
                    len: raw.len,
                }));
            }
            Err(TryGetInto::Closed) => return Err(closed_error()),
            Err(TryGetInto::Empty) if !block => return Err(queue_empty(py)),
            Err(TryGetInto::Empty) => {}
            Err(TryGetInto::Loaded(_) | TryGetInto::PayloadTooLarge(_)) => unreachable!(),
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let raw = wait_blocking(py, header_addr, true, timeout_dur, || {
            match self.ring.try_claim_get_raw(false) {
                Ok(raw) => ParkAttempt::Ready(raw),
                Err(TryGetInto::Closed) => ParkAttempt::Closed,
                Err(TryGetInto::Empty) => ParkAttempt::Pending,
                Err(TryGetInto::Loaded(_) | TryGetInto::PayloadTooLarge(_)) => unreachable!(),
            }
        })?;
        Ok(SlotReadView::new(OwnedReadClaim::Mpmc {
            ring: Arc::clone(&self.ring),
            slot_addr: raw.slot_addr,
            pos: raw.pos,
            ptr_addr: raw.ptr_addr,
            len: raw.len,
        }))
    }
}
