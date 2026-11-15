use crate::buffer::{ReadBuffer, WriteBuffer};
use crate::claims::{OwnedReadClaim, OwnedWriteClaim, SlotReadView, SlotWriteView};
use crate::error::{closed_error, queue_empty, queue_full, runtime_error, value_error};
use crate::fixed_spsc_ring::{FixedSpscRing, FixedSpscTryGetClaim, FixedSpscTryGetManyClaim};
use crate::py_common::{
    build_bytes_list, recv_batch_loop, resolve_fixed_size_arg, resolve_get_batch_args,
    resolve_put_batch_args, send_batch_loop, send_empty_batch, spsc_step_limit,
    validate_payload_size, validate_ring_dimensions, wait_blocking, PreparedManyBatch,
    OPTIMISTIC_INLINE_MAX_BYTES,
};
use crate::ring::{TryGetFixedInto, TryGetMany, TryGetManyFixedInto, TryPut};
use crate::sync::{AtomicBool, Ordering};
use crate::wait::{validate_timeout, ParkAttempt};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyType};
use std::sync::Arc;

const DEFAULT_RECORD_SIZE: usize = 64;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct FixedSpscQueue {
    ring: Arc<FixedSpscRing>,
}

struct FixedSpscRawReadGuard<'a> {
    ring: &'a FixedSpscRing,
    pos: u64,
}

impl Drop for FixedSpscRawReadGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        unsafe {
            self.ring.release_get_raw(self.pos);
        }
    }
}

struct FixedSpscProducerClaimGuard<'a> {
    ring: &'a FixedSpscRing,
    active: bool,
}

impl<'a> FixedSpscProducerClaimGuard<'a> {
    fn acquire(ring: &'a FixedSpscRing) -> PyResult<Self> {
        if !ring.try_begin_producer_claim() {
            return Err(runtime_error(
                "cannot call producer method while a claim_put() view is active",
            ));
        }
        Ok(Self { ring, active: true })
    }

    #[inline]
    fn defuse(mut self) {
        self.active = false;
    }
}

impl Drop for FixedSpscProducerClaimGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.ring.end_producer_claim();
        }
    }
}

struct FixedSpscConsumerClaimGuard<'a> {
    ring: &'a FixedSpscRing,
    active: bool,
}

impl<'a> FixedSpscConsumerClaimGuard<'a> {
    fn acquire(ring: &'a FixedSpscRing) -> PyResult<Self> {
        if !ring.try_begin_consumer_claim() {
            return Err(runtime_error(
                "cannot call consumer method while a claim_get() view is active",
            ));
        }
        Ok(Self { ring, active: true })
    }

    #[inline]
    fn defuse(mut self) {
        self.active = false;
    }
}

impl Drop for FixedSpscConsumerClaimGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.ring.end_consumer_claim();
        }
    }
}

impl FixedSpscQueue {
    #[inline(always)]
    fn ensure_no_producer_claim(&self) -> PyResult<()> {
        if self.ring.has_active_producer_claim() {
            return Err(runtime_error(
                "cannot call producer method while a claim_put() view is active",
            ));
        }
        Ok(())
    }

    #[inline(always)]
    fn ensure_no_consumer_claim(&self) -> PyResult<()> {
        if self.ring.has_active_consumer_claim() {
            return Err(runtime_error(
                "cannot call consumer method while a claim_get() view is active",
            ));
        }
        Ok(())
    }
}

#[pymethods]
impl FixedSpscQueue {
    #[new]
    #[pyo3(signature = (capacity = 4096, record_size = None, *, slot_size = None))]
    pub fn new(
        capacity: usize,
        record_size: Option<usize>,
        slot_size: Option<usize>,
    ) -> PyResult<Self> {
        let resolved_size = resolve_fixed_size_arg(record_size, slot_size, DEFAULT_RECORD_SIZE)?;
        validate_ring_dimensions(capacity, resolved_size, "record_size", true)?;
        let ring = FixedSpscRing::create(capacity, resolved_size).map_err(runtime_error)?;
        Ok(Self {
            ring: Arc::new(ring),
        })
    }

    #[classmethod]
    fn _from_descriptor(
        _cls: &Bound<'_, PyType>,
        name: String,
        capacity: usize,
        record_size: usize,
    ) -> PyResult<Self> {
        let ring = FixedSpscRing::open(&name, capacity, record_size).map_err(runtime_error)?;
        Ok(Self {
            ring: Arc::new(ring),
        })
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, (String, usize, usize))> {
        let module = py.import("fast_multiprocessing._rust")?;
        let rebuild = module
            .getattr("FixedSpscQueue")?
            .getattr("_from_descriptor")?
            .unbind();
        let (name, capacity, record_size) = self.ring.descriptor();
        Ok((rebuild, (name.to_string(), capacity, record_size)))
    }

    #[getter]
    pub fn capacity(&self) -> usize {
        self.ring.capacity()
    }

    #[getter]
    pub fn record_size(&self) -> usize {
        self.ring.record_size()
    }

    #[getter]
    pub fn slot_size(&self) -> usize {
        self.ring.record_size()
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
        self.ensure_no_producer_claim()?;
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let buf = ReadBuffer::get(data)?;
        self.ensure_no_producer_claim()?;
        let record_size = self.ring.record_size();
        validate_payload_size(buf.len(), record_size, true)?;

        let src_addr = buf.addr();
        if !block || record_size <= OPTIMISTIC_INLINE_MAX_BYTES {
            match unsafe { self.ring.try_put_from_ptr(src_addr as *const u8) } {
                TryPut::Stored => return Ok(()),
                TryPut::Closed => return Err(closed_error()),
                TryPut::Full if !block => return Err(queue_full(py)),
                TryPut::Full => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let outcome = wait_blocking(py, header_addr, false, timeout_dur, || {
            if self.ring.has_active_producer_claim() {
                return ParkAttempt::Ready(false);
            }
            match unsafe { self.ring.try_put_from_ptr(src_addr as *const u8) } {
                TryPut::Stored => ParkAttempt::Ready(true),
                TryPut::Closed => ParkAttempt::Closed,
                TryPut::Full => ParkAttempt::Pending,
            }
        })?;
        if !outcome {
            return Err(runtime_error(
                "cannot call producer method while a claim_put() view is active",
            ));
        }
        Ok(())
    }

    pub fn put_nowait(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        self.put(py, data, false, None)
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn get(&self, py: Python<'_>, block: bool, timeout: Option<f64>) -> PyResult<Py<PyBytes>> {
        self.ensure_no_consumer_claim()?;
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        if !block || self.ring.record_size() <= OPTIMISTIC_INLINE_MAX_BYTES {
            match self.ring.try_claim_get() {
                FixedSpscTryGetClaim::Loaded(claim) => {
                    let out = PyBytes::new(py, claim.as_slice()).unbind();
                    drop(claim);
                    return Ok(out);
                }
                FixedSpscTryGetClaim::Closed => return Err(closed_error()),
                FixedSpscTryGetClaim::Empty if !block => return Err(queue_empty(py)),
                FixedSpscTryGetClaim::Empty => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let (pos, ptr_addr, len) = wait_blocking(py, header_addr, true, timeout_dur, || {
            if self.ring.has_active_consumer_claim() {
                return ParkAttempt::Ready(None);
            }
            match self.ring.try_claim_get_raw() {
                Ok(raw) => ParkAttempt::Ready(Some(raw)),
                Err(TryGetFixedInto::Closed) => ParkAttempt::Closed,
                Err(TryGetFixedInto::Empty) => ParkAttempt::Pending,
                Err(TryGetFixedInto::Loaded(_)) => unreachable!(),
            }
        })?
        .ok_or_else(|| {
            runtime_error("cannot call consumer method while a claim_get() view is active")
        })?;
        let guard = FixedSpscRawReadGuard {
            ring: &self.ring,
            pos,
        };
        let slice = unsafe { std::slice::from_raw_parts(ptr_addr as *const u8, len) };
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
        self.ensure_no_consumer_claim()?;
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let buf = WriteBuffer::get(buffer)?;
        self.ensure_no_consumer_claim()?;
        let record_size = self.ring.record_size();
        if buf.len() < record_size {
            return Err(value_error(format!(
                "buffer length {} is smaller than record_size {record_size}",
                buf.len()
            )));
        }

        let dst_addr = buf.addr();
        if !block || record_size <= OPTIMISTIC_INLINE_MAX_BYTES {
            match unsafe { self.ring.try_get_into_ptr(dst_addr as *mut u8) } {
                TryGetFixedInto::Loaded(len) => return Ok(len),
                TryGetFixedInto::Closed => return Err(closed_error()),
                TryGetFixedInto::Empty if !block => return Err(queue_empty(py)),
                TryGetFixedInto::Empty => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        wait_blocking(py, header_addr, true, timeout_dur, || {
            if self.ring.has_active_consumer_claim() {
                return ParkAttempt::Ready(None);
            }
            match unsafe { self.ring.try_get_into_ptr(dst_addr as *mut u8) } {
                TryGetFixedInto::Loaded(len) => ParkAttempt::Ready(Some(len)),
                TryGetFixedInto::Closed => ParkAttempt::Closed,
                TryGetFixedInto::Empty => ParkAttempt::Pending,
            }
        })?
        .ok_or_else(|| {
            runtime_error("cannot call consumer method while a claim_get() view is active")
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
        self.ensure_no_producer_claim()?;
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let record_size = self.ring.record_size();
        let capacity = self.ring.capacity();
        let header_addr = self.ring.header() as *const _ as usize;

        let prepared = PreparedManyBatch::prepare(py, messages, record_size, true)?;
        self.ensure_no_producer_claim()?;
        let claim_conflict = AtomicBool::new(false);

        let res = match prepared {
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
                    |rem| spsc_step_limit(rem, capacity, block),
                    |_sent, req| {
                        if self.ring.has_active_producer_claim() {
                            claim_conflict.store(true, Ordering::Relaxed);
                            return crate::ring::TryPutMany::Closed;
                        }
                        unsafe {
                            self.ring
                                .try_put_many_repeated_from_ptr(ptr_addr as *const u8, req)
                        }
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
                    |rem| spsc_step_limit(rem, capacity, block),
                    |sent, req| {
                        if self.ring.has_active_producer_claim() {
                            claim_conflict.store(true, Ordering::Relaxed);
                            return crate::ring::TryPutMany::Closed;
                        }
                        unsafe {
                            self.ring
                                .try_put_many_from_slices(&slices[sent..sent + req])
                        }
                    },
                );
                drop(keepalive);
                res
            }
        };
        if let Err(err) = res {
            if claim_conflict.load(Ordering::Relaxed) {
                let sent = err
                    .value(py)
                    .getattr("sent")
                    .and_then(|v| v.extract::<usize>())
                    .unwrap_or(0);
                let conflict_err =
                    runtime_error("cannot call producer method while a claim_put() view is active");
                let _ = conflict_err.value(py).setattr("sent", sent);
                return Err(conflict_err);
            }
            return Err(err);
        }
        res
    }

    #[pyo3(signature = (max_messages, block = true, timeout = None))]
    pub fn get_many<'py>(
        &self,
        py: Python<'py>,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyList>> {
        self.ensure_no_consumer_claim()?;
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let approx_bytes = max_messages
            .min(self.ring.capacity())
            .saturating_mul(self.ring.record_size());

        if !block || approx_bytes <= OPTIMISTIC_INLINE_MAX_BYTES {
            match self.ring.try_claim_get_many(max_messages) {
                FixedSpscTryGetManyClaim::Loaded(claim) => {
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
                FixedSpscTryGetManyClaim::Closed => return Err(closed_error()),
                FixedSpscTryGetManyClaim::Empty if !block => return Err(queue_empty(py)),
                FixedSpscTryGetManyClaim::Empty => {}
            }
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let claim = wait_blocking(py, header_addr, true, timeout_dur, || {
            if self.ring.has_active_consumer_claim() {
                return ParkAttempt::Ready(None);
            }
            match self.ring.try_claim_get_many(max_messages) {
                FixedSpscTryGetManyClaim::Loaded(c) => ParkAttempt::Ready(Some(c)),
                FixedSpscTryGetManyClaim::Closed => ParkAttempt::Closed,
                FixedSpscTryGetManyClaim::Empty => ParkAttempt::Pending,
            }
        })?
        .ok_or_else(|| {
            runtime_error("cannot call consumer method while a claim_get() view is active")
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
        self.ensure_no_producer_claim()?;
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let record_size = self.ring.record_size();
        let capacity = self.ring.capacity();
        let (buf, resolved_stride, count) =
            resolve_put_batch_args(buffer, max_messages, stride, record_size, true)?;
        self.ensure_no_producer_claim()?;
        let src_addr = buf.addr();
        let total_bytes = resolved_stride.saturating_mul(count);
        let header_addr = self.ring.header() as *const _ as usize;
        let claim_conflict = AtomicBool::new(false);

        let res = send_batch_loop(
            py,
            header_addr,
            count,
            total_bytes,
            block,
            timeout_dur,
            None,
            |rem| spsc_step_limit(rem, capacity, block),
            |sent, req| {
                if self.ring.has_active_producer_claim() {
                    claim_conflict.store(true, Ordering::Relaxed);
                    return crate::ring::TryPutMany::Closed;
                }
                unsafe {
                    let ptr = (src_addr + sent * resolved_stride) as *const u8;
                    self.ring.try_put_batch_from_ptr(ptr, req)
                }
            },
        );
        if let Err(err) = res {
            if claim_conflict.load(Ordering::Relaxed) {
                let sent = err
                    .value(py)
                    .getattr("sent")
                    .and_then(|v| v.extract::<usize>())
                    .unwrap_or(0);
                let conflict_err =
                    runtime_error("cannot call producer method while a claim_put() view is active");
                let _ = conflict_err.value(py).setattr("sent", sent);
                return Err(conflict_err);
            }
            return Err(err);
        }
        res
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
        self.ensure_no_consumer_claim()?;
        let _ = check;
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let record_size = self.ring.record_size();
        let (buf, lengths_buf, resolved_stride, count) =
            resolve_get_batch_args(buffer, max_messages, stride, lengths, record_size, true)?;
        self.ensure_no_consumer_claim()?;

        let dst_addr = buf.addr();
        let lengths_addr = lengths_buf.as_ref().map(|l| l.addr());
        let total_bytes = resolved_stride.saturating_mul(count.min(self.ring.capacity()));
        let header_addr = self.ring.header() as *const _ as usize;
        let claim_conflict = AtomicBool::new(false);

        let res = recv_batch_loop(
            py,
            header_addr,
            total_bytes,
            resolved_stride,
            block,
            timeout_dur,
            || {
                if self.ring.has_active_consumer_claim() {
                    claim_conflict.store(true, Ordering::Relaxed);
                    return TryGetMany::Closed;
                }
                match unsafe {
                    self.ring.try_get_batch_into_ptr(
                        dst_addr as *mut u8,
                        lengths_addr.map(|a| a as *mut u64),
                        count,
                    )
                } {
                    TryGetManyFixedInto::Loaded(n) => TryGetMany::Loaded(n),
                    TryGetManyFixedInto::Empty => TryGetMany::Empty,
                    TryGetManyFixedInto::Closed => TryGetMany::Closed,
                }
            },
        );
        if res.is_err() && claim_conflict.load(Ordering::Relaxed) {
            return Err(runtime_error(
                "cannot call consumer method while a claim_get() view is active",
            ));
        }
        res
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn claim_get(
        &self,
        py: Python<'_>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<SlotReadView> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let claim_guard = FixedSpscConsumerClaimGuard::acquire(&self.ring)?;
        match self.ring.try_claim_get_raw() {
            Ok((pos, ptr_addr, len)) => {
                let view = SlotReadView::new(OwnedReadClaim::FixedSpsc {
                    ring: Arc::clone(&self.ring),
                    pos,
                    ptr_addr,
                    len,
                });
                claim_guard.defuse();
                return Ok(view);
            }
            Err(TryGetFixedInto::Closed) => return Err(closed_error()),
            Err(TryGetFixedInto::Empty) if !block => return Err(queue_empty(py)),
            Err(TryGetFixedInto::Empty) => {}
            Err(TryGetFixedInto::Loaded(_)) => unreachable!(),
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let (pos, ptr_addr, len) =
            wait_blocking(py, header_addr, true, timeout_dur, || {
                match self.ring.try_claim_get_raw() {
                    Ok(raw) => ParkAttempt::Ready(raw),
                    Err(TryGetFixedInto::Closed) => ParkAttempt::Closed,
                    Err(TryGetFixedInto::Empty) => ParkAttempt::Pending,
                    Err(TryGetFixedInto::Loaded(_)) => unreachable!(),
                }
            })?;
        let view = SlotReadView::new(OwnedReadClaim::FixedSpsc {
            ring: Arc::clone(&self.ring),
            pos,
            ptr_addr,
            len,
        });
        claim_guard.defuse();
        Ok(view)
    }

    #[pyo3(signature = (length = None, block = true, timeout = None))]
    pub fn claim_put(
        &self,
        py: Python<'_>,
        length: Option<usize>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<SlotWriteView> {
        let timeout_dur = validate_timeout(block, timeout).map_err(value_error)?;
        let record_size = self.ring.record_size();
        if let Some(len) = length {
            if len != record_size {
                return Err(value_error(format!(
                    "length {len} must equal record_size {record_size}"
                )));
            }
        }

        let claim_guard = FixedSpscProducerClaimGuard::acquire(&self.ring)?;
        match self.ring.try_claim_put_raw() {
            Ok((pos, ptr_addr, cap)) => {
                let claim = OwnedWriteClaim::fixed_spsc(Arc::clone(&self.ring), pos, ptr_addr, cap);
                claim_guard.defuse();
                return Ok(SlotWriteView::new(claim, record_size, Some(record_size)));
            }
            Err(TryPut::Closed) => return Err(closed_error()),
            Err(TryPut::Full) if !block => return Err(queue_full(py)),
            Err(TryPut::Full) => {}
            Err(TryPut::Stored) => unreachable!(),
        }

        let header_addr = self.ring.header() as *const _ as usize;
        let (pos, ptr_addr, cap) =
            wait_blocking(py, header_addr, false, timeout_dur, || {
                match self.ring.try_claim_put_raw() {
                    Ok(raw) => ParkAttempt::Ready(raw),
                    Err(TryPut::Closed) => ParkAttempt::Closed,
                    Err(TryPut::Full) => ParkAttempt::Pending,
                    Err(TryPut::Stored) => unreachable!(),
                }
            })?;
        let claim = OwnedWriteClaim::fixed_spsc(Arc::clone(&self.ring), pos, ptr_addr, cap);
        claim_guard.defuse();
        Ok(SlotWriteView::new(claim, record_size, Some(record_size)))
    }
}
