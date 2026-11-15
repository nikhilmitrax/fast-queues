use crate::buffer::{ReadBuffer, WritableLengthBuffer, WriteBuffer};
use crate::error::{closed_error, queue_empty, queue_full, value_error};
use crate::layout::{is_closed_acquire, Header};
use crate::ring::{TryGetMany, TryPutMany};
use crate::wait::{run_wait_slice, ParkAttempt, WaitSliceOutcome};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyList, PyTuple};
use std::ffi::c_char;
use std::time::{Duration, Instant};

/// Payloads up to 64 KiB attempt one non-blocking ring operation inline before releasing
/// the Python GIL, avoiding two atomic thread-state exchanges (`PyEval_SaveThread` +
/// `PyEval_RestoreThread`) and `Instant::now()` when space/messages are immediately ready.
pub const OPTIMISTIC_INLINE_MAX_BYTES: usize = 64 * 1024;

#[inline]
pub fn validate_ring_dimensions(
    capacity: usize,
    slot_size: usize,
    size_name: &str,
    allow_capacity_one: bool,
) -> PyResult<()> {
    if capacity == 0 {
        return Err(value_error("capacity must be greater than 0"));
    }
    if !allow_capacity_one && capacity < 2 {
        return Err(value_error("MPMC capacity must be at least 2"));
    }
    if !capacity.is_power_of_two() {
        return Err(value_error("capacity must be a power of two"));
    }
    if slot_size == 0 {
        return Err(value_error(format!("{size_name} must be greater than 0")));
    }
    Ok(())
}

#[inline(always)]
pub fn validate_payload_size(len: usize, slot_size: usize, exact_fixed: bool) -> PyResult<()> {
    if exact_fixed {
        if len != slot_size {
            return Err(value_error(format!(
                "payload length {len} must equal record_size {slot_size}"
            )));
        }
    } else if len > slot_size {
        return Err(value_error(format!(
            "payload length {len} exceeds slot_size {slot_size}"
        )));
    }
    Ok(())
}

#[inline]
pub fn resolve_fixed_size_arg(
    record_size: Option<usize>,
    slot_size: Option<usize>,
    default_record_size: usize,
) -> PyResult<usize> {
    match (record_size, slot_size) {
        (None, None) => Ok(default_record_size),
        (Some(r), None) => Ok(r),
        (None, Some(s)) => Ok(s),
        (Some(r), Some(s)) if r == s => Ok(r),
        (Some(_), Some(_)) => Err(value_error(
            "record_size and slot_size must match when both are provided",
        )),
    }
}

#[inline]
pub fn normalize_producer_claim_limit(
    producer_claim_limit: Option<usize>,
    default_limit: usize,
) -> PyResult<(usize, bool)> {
    match producer_claim_limit {
        Some(0) => Err(value_error("producer_claim_limit must be greater than 0")),
        Some(limit) => Ok((limit, false)),
        None => Ok((default_limit, true)),
    }
}

#[inline(always)]
pub fn public_producer_claim_limit(limit: usize, is_auto: bool) -> Option<usize> {
    if is_auto {
        None
    } else {
        Some(limit)
    }
}

#[inline(always)]
pub fn spsc_step_limit(remaining: usize, capacity: usize, block: bool) -> usize {
    if block && remaining >= capacity {
        (capacity / 2).max(1)
    } else {
        remaining
    }
}

#[inline(always)]
pub fn mpmc_step_limit(remaining: usize, claim_limit: usize, block: bool) -> usize {
    if block {
        remaining.min(claim_limit)
    } else {
        remaining
    }
}

pub fn wait_blocking<T, F>(
    py: Python<'_>,
    header_addr: usize,
    is_consumer: bool,
    timeout_dur: Option<Duration>,
    mut try_op: F,
) -> PyResult<T>
where
    T: Send,
    F: FnMut() -> ParkAttempt<T> + Send,
{
    let deadline = timeout_dur.and_then(|d| Instant::now().checked_add(d));
    let mut first_slice = true;
    loop {
        let outcome = py.detach(|| {
            let header = unsafe { &*(header_addr as *const Header) };
            run_wait_slice(header, is_consumer, first_slice, deadline, &mut try_op)
        });
        match outcome {
            WaitSliceOutcome::Ready(v) => return Ok(v),
            WaitSliceOutcome::Closed => return Err(closed_error()),
            WaitSliceOutcome::TimedOut => {
                return Err(if is_consumer {
                    queue_empty(py)
                } else {
                    queue_full(py)
                });
            }
            WaitSliceOutcome::CheckSignals => {
                py.check_signals()?;
                first_slice = false;
            }
        }
    }
}

#[inline]
pub fn resolve_put_batch_args(
    buffer: &Bound<'_, PyAny>,
    max_messages: Option<usize>,
    stride: Option<usize>,
    slot_size: usize,
    exact_fixed: bool,
) -> PyResult<(ReadBuffer, usize, usize)> {
    let (buf, row_stride) = if stride.is_some() {
        (ReadBuffer::get(buffer)?, None)
    } else {
        ReadBuffer::get_with_optional_row_stride(buffer)?
    };

    let resolved_stride = resolve_batch_stride(stride, row_stride, slot_size, exact_fixed)?;
    let resolved_count = resolve_batch_count(buf.len(), max_messages, resolved_stride)?;
    Ok((buf, resolved_stride, resolved_count))
}

#[inline]
pub fn resolve_get_batch_args(
    buffer: &Bound<'_, PyAny>,
    max_messages: Option<usize>,
    stride: Option<usize>,
    lengths: Option<&Bound<'_, PyAny>>,
    slot_size: usize,
    exact_fixed: bool,
) -> PyResult<(WriteBuffer, Option<WritableLengthBuffer>, usize, usize)> {
    let (buf, row_stride) = if stride.is_some() {
        (WriteBuffer::get(buffer)?, None)
    } else {
        WriteBuffer::get_with_optional_row_stride(buffer)?
    };

    let resolved_stride = resolve_batch_stride(stride, row_stride, slot_size, exact_fixed)?;
    let resolved_count = resolve_batch_count(buf.len(), max_messages, resolved_stride)?;
    let lengths_buf = match lengths {
        Some(obj) => Some(WritableLengthBuffer::get(obj, resolved_count)?),
        None => None,
    };
    Ok((buf, lengths_buf, resolved_stride, resolved_count))
}

#[inline(always)]
fn resolve_batch_stride(
    explicit_stride: Option<usize>,
    row_stride: Option<usize>,
    slot_size: usize,
    exact_fixed: bool,
) -> PyResult<usize> {
    if let Some(s) = explicit_stride {
        if exact_fixed {
            if s != slot_size {
                return Err(value_error(format!(
                    "stride {s} must equal record_size {slot_size}"
                )));
            }
        } else if s > slot_size {
            return Err(value_error(format!(
                "stride {s} exceeds slot_size {slot_size}"
            )));
        }
        Ok(s)
    } else if exact_fixed {
        if let Some(rs) = row_stride {
            if rs != slot_size {
                return Err(value_error(format!(
                    "buffer row stride {rs} must equal record_size {slot_size}"
                )));
            }
        }
        Ok(slot_size)
    } else {
        let s = row_stride.unwrap_or(slot_size);
        if s > slot_size {
            return Err(value_error(format!(
                "stride {s} exceeds slot_size {slot_size}"
            )));
        }
        Ok(s)
    }
}

#[inline(always)]
fn resolve_batch_count(
    buf_len: usize,
    max_messages: Option<usize>,
    stride: usize,
) -> PyResult<usize> {
    if let Some(m) = max_messages {
        if m == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let required = stride
            .checked_mul(m)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
        if buf_len < required {
            return Err(value_error(format!(
                "buffer length {buf_len} is smaller than required {required}"
            )));
        }
        Ok(m)
    } else {
        if stride == 0 {
            return Err(value_error("max_messages is required when stride is 0"));
        }
        if buf_len == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        if !buf_len.is_multiple_of(stride) {
            return Err(value_error(format!(
                "buffer length {buf_len} must be a multiple of stride {stride}"
            )));
        }
        Ok(buf_len / stride)
    }
}

/// Directly constructs a Python `list[bytes]` via `PyList_New` + `PyList_SET_ITEM`,
/// avoiding an intermediate Rust `Vec<Py<PyBytes>>` allocation and second pass.
#[inline]
pub unsafe fn build_bytes_list<'py, F>(
    py: Python<'py>,
    count: usize,
    mut slice_at: F,
) -> PyResult<Bound<'py, PyList>>
where
    F: FnMut(usize) -> (*const u8, usize),
{
    unsafe {
        let list_ptr = ffi::PyList_New(count as ffi::Py_ssize_t);
        if list_ptr.is_null() {
            return Err(PyErr::fetch(py));
        }
        for index in 0..count {
            let (ptr, len) = slice_at(index);
            let src = if len == 0 {
                std::ptr::null()
            } else {
                ptr as *const c_char
            };
            let bytes_ptr = ffi::PyBytes_FromStringAndSize(src, len as ffi::Py_ssize_t);
            if bytes_ptr.is_null() {
                ffi::Py_DECREF(list_ptr);
                return Err(PyErr::fetch(py));
            }
            ffi::PyList_SET_ITEM(list_ptr, index as ffi::Py_ssize_t, bytes_ptr);
        }
        Ok(Bound::from_owned_ptr(py, list_ptr).cast_into_unchecked::<PyList>())
    }
}

pub struct BatchKeepalive {
    owned_objs: Vec<Py<PyAny>>,
    read_buffers: Vec<ReadBuffer>,
    unpinned_list_ptrs: Option<(*mut ffi::PyObject, usize)>,
}

impl BatchKeepalive {
    fn new() -> Self {
        Self {
            owned_objs: Vec::new(),
            read_buffers: Vec::new(),
            unpinned_list_ptrs: None,
        }
    }

    /// Ensures any `PyBytes` items borrowed from a mutable `PyList` have owned reference
    /// counts before releasing the GIL via `py.detach()`.
    pub fn pin_for_detach(&mut self, py: Python<'_>, start_offset: usize) {
        if let Some((list_obj_ptr, total)) = self.unpinned_list_ptrs.take() {
            if start_offset < total {
                self.owned_objs.reserve(total - start_offset);
                unsafe {
                    let item_ptrs = (*(list_obj_ptr as *mut ffi::PyListObject)).ob_item;
                    for idx in start_offset..total {
                        let ptr = *item_ptrs.add(idx);
                        ffi::Py_INCREF(ptr);
                        self.owned_objs.push(Py::<PyAny>::from_owned_ptr(py, ptr));
                    }
                }
            }
        }
    }
}

pub enum PreparedManyBatch {
    Empty,
    Repeated {
        ptr_addr: usize,
        len: usize,
        count: usize,
        keepalive: BatchKeepalive,
    },
    Slices {
        slices: Vec<(usize, usize)>,
        total_bytes: usize,
        keepalive: BatchKeepalive,
    },
}

impl PreparedManyBatch {
    pub fn prepare(
        py: Python<'_>,
        messages: &Bound<'_, PyAny>,
        slot_size: usize,
        exact_fixed: bool,
    ) -> PyResult<Self> {
        if let Ok(list) = messages.cast::<PyList>() {
            return unsafe {
                prepare_sequence(
                    py,
                    (*(list.as_ptr() as *mut ffi::PyListObject)).ob_item
                        as *const *mut ffi::PyObject,
                    list.len(),
                    Some(list.as_ptr()),
                    slot_size,
                    exact_fixed,
                )
            };
        }
        if let Ok(tuple) = messages.cast::<PyTuple>() {
            return unsafe {
                prepare_sequence(
                    py,
                    (*(tuple.as_ptr() as *mut ffi::PyTupleObject))
                        .ob_item
                        .as_ptr(),
                    tuple.len(),
                    None,
                    slot_size,
                    exact_fixed,
                )
            };
        }

        let mut keepalive = BatchKeepalive::new();
        let mut slices: Vec<(usize, usize)> = Vec::new();
        let mut total_bytes = 0usize;
        let mut repeated: Option<(usize, usize)> = None;
        let mut all_same = true;

        for item_res in messages.try_iter()? {
            let item = item_res?;
            let item_ptr = item.as_ptr();
            let (addr, len) = if unsafe { ffi::PyBytes_CheckExact(item_ptr) } != 0 {
                let addr = unsafe { ffi::PyBytes_AS_STRING(item_ptr) } as usize;
                let len = unsafe { ffi::Py_SIZE(item_ptr) } as usize;
                validate_payload_size(len, slot_size, exact_fixed)?;
                keepalive.owned_objs.push(item.unbind());
                (addr, len)
            } else {
                let rbuf = ReadBuffer::get(&item)?;
                let addr = rbuf.addr();
                let len = rbuf.len();
                validate_payload_size(len, slot_size, exact_fixed)?;
                keepalive.read_buffers.push(rbuf);
                keepalive.owned_objs.push(item.unbind());
                (addr, len)
            };

            if all_same {
                match repeated {
                    None => repeated = Some((addr, len)),
                    Some(first) if first == (addr, len) => {}
                    Some(_) => all_same = false,
                }
            }
            total_bytes = total_bytes.saturating_add(len);
            slices.push((addr, len));
        }

        if slices.is_empty() {
            return Ok(Self::Empty);
        }
        if all_same {
            let (ptr_addr, len) = repeated.unwrap();
            return Ok(Self::Repeated {
                ptr_addr,
                len,
                count: slices.len(),
                keepalive,
            });
        }
        Ok(Self::Slices {
            slices,
            total_bytes,
            keepalive,
        })
    }
}

unsafe fn prepare_sequence(
    py: Python<'_>,
    item_ptrs: *const *mut ffi::PyObject,
    count: usize,
    mutable_list_ptr: Option<*mut ffi::PyObject>,
    slot_size: usize,
    exact_fixed: bool,
) -> PyResult<PreparedManyBatch> {
    if count == 0 {
        return Ok(PreparedManyBatch::Empty);
    }

    let mut keepalive = BatchKeepalive::new();

    if let Some(first_ptr) = unsafe { detect_repeated_ptr(item_ptrs, count) } {
        if unsafe { ffi::PyBytes_CheckExact(first_ptr) } != 0 {
            let ptr_addr = unsafe { ffi::PyBytes_AS_STRING(first_ptr) } as usize;
            let len = unsafe { ffi::Py_SIZE(first_ptr) } as usize;
            validate_payload_size(len, slot_size, exact_fixed)?;
            if mutable_list_ptr.is_some() {
                unsafe {
                    ffi::Py_INCREF(first_ptr);
                    keepalive
                        .owned_objs
                        .push(Py::<PyAny>::from_owned_ptr(py, first_ptr));
                }
            }
            return Ok(PreparedManyBatch::Repeated {
                ptr_addr,
                len,
                count,
                keepalive,
            });
        }

        let item = unsafe {
            ffi::Py_INCREF(first_ptr);
            Bound::<PyAny>::from_owned_ptr(py, first_ptr)
        };
        let rbuf = ReadBuffer::get(&item)?;
        let ptr_addr = rbuf.addr();
        let len = rbuf.len();
        validate_payload_size(len, slot_size, exact_fixed)?;
        keepalive.read_buffers.push(rbuf);
        keepalive.owned_objs.push(item.unbind());
        return Ok(PreparedManyBatch::Repeated {
            ptr_addr,
            len,
            count,
            keepalive,
        });
    }

    let mut slices = Vec::with_capacity(count);
    let mut total_bytes = 0usize;
    let mut all_exact_bytes = true;

    for idx in 0..count {
        let item_ptr = if all_exact_bytes {
            unsafe { *item_ptrs.add(idx) }
        } else if let Some(lptr) = mutable_list_ptr {
            // Re-read from `list->ob_item` once any custom `__buffer__` could have
            // mutated or reallocated `list`.
            let cur_len = unsafe { ffi::PyList_GET_SIZE(lptr) } as usize;
            if idx >= cur_len {
                break;
            }
            unsafe { *(*(lptr as *mut ffi::PyListObject)).ob_item.add(idx) }
        } else {
            unsafe { *item_ptrs.add(idx) }
        };

        if unsafe { ffi::PyBytes_CheckExact(item_ptr) } != 0 {
            let addr = unsafe { ffi::PyBytes_AS_STRING(item_ptr) } as usize;
            let len = unsafe { ffi::Py_SIZE(item_ptr) } as usize;
            validate_payload_size(len, slot_size, exact_fixed)?;
            total_bytes = total_bytes.saturating_add(len);
            slices.push((addr, len));
            if !all_exact_bytes && mutable_list_ptr.is_some() {
                unsafe {
                    ffi::Py_INCREF(item_ptr);
                    keepalive
                        .owned_objs
                        .push(Py::<PyAny>::from_owned_ptr(py, item_ptr));
                }
            }
        } else {
            if all_exact_bytes {
                all_exact_bytes = false;
                if let Some(lptr) = mutable_list_ptr {
                    if idx > 0 {
                        let live_ptrs = unsafe { (*(lptr as *mut ffi::PyListObject)).ob_item };
                        keepalive.owned_objs.reserve(count);
                        for prev in 0..idx {
                            let prev_ptr = unsafe { *live_ptrs.add(prev) };
                            unsafe {
                                ffi::Py_INCREF(prev_ptr);
                                keepalive
                                    .owned_objs
                                    .push(Py::<PyAny>::from_owned_ptr(py, prev_ptr));
                            }
                        }
                    }
                }
            }
            let item = unsafe {
                ffi::Py_INCREF(item_ptr);
                Bound::<PyAny>::from_owned_ptr(py, item_ptr)
            };
            let rbuf = ReadBuffer::get(&item)?;
            let addr = rbuf.addr();
            let len = rbuf.len();
            validate_payload_size(len, slot_size, exact_fixed)?;
            total_bytes = total_bytes.saturating_add(len);
            slices.push((addr, len));
            keepalive.read_buffers.push(rbuf);
            keepalive.owned_objs.push(item.unbind());
        }
    }

    if slices.is_empty() {
        return Ok(PreparedManyBatch::Empty);
    }

    if all_exact_bytes {
        if let Some(lptr) = mutable_list_ptr {
            keepalive.unpinned_list_ptrs = Some((lptr, count));
        }
    }

    Ok(PreparedManyBatch::Slices {
        slices,
        total_bytes,
        keepalive,
    })
}

#[inline(always)]
unsafe fn detect_repeated_ptr(
    item_ptrs: *const *mut ffi::PyObject,
    count: usize,
) -> Option<*mut ffi::PyObject> {
    debug_assert_ne!(count, 0);
    let first_ptr = unsafe { *item_ptrs };
    let first_addr = first_ptr as usize;
    if count > 1 {
        let last_ptr = unsafe { *item_ptrs.add(count - 1) };
        if last_ptr as usize != first_addr {
            return None;
        }
        let end = count - 1;
        let mut idx = 1usize;
        while end - idx >= 8 {
            let diff = unsafe {
                ((*item_ptrs.add(idx)) as usize ^ first_addr)
                    | ((*item_ptrs.add(idx + 1)) as usize ^ first_addr)
                    | ((*item_ptrs.add(idx + 2)) as usize ^ first_addr)
                    | ((*item_ptrs.add(idx + 3)) as usize ^ first_addr)
                    | ((*item_ptrs.add(idx + 4)) as usize ^ first_addr)
                    | ((*item_ptrs.add(idx + 5)) as usize ^ first_addr)
                    | ((*item_ptrs.add(idx + 6)) as usize ^ first_addr)
                    | ((*item_ptrs.add(idx + 7)) as usize ^ first_addr)
            };
            if diff != 0 {
                return None;
            }
            idx += 8;
        }
        while idx < end {
            if (unsafe { *item_ptrs.add(idx) } as usize) != first_addr {
                return None;
            }
            idx += 1;
        }
    }
    Some(first_ptr)
}

#[cold]
fn attach_sent(py: Python<'_>, err: PyErr, sent: usize) -> PyErr {
    let _ = err.value(py).setattr("sent", sent);
    err
}

#[inline]
pub fn send_empty_batch(py: Python<'_>, header_addr: usize) -> PyResult<usize> {
    let header = unsafe { &*(header_addr as *const Header) };
    if is_closed_acquire(header) {
        Err(attach_sent(py, closed_error(), 0))
    } else {
        Ok(0)
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
pub fn send_batch_loop<StepLimit, TryStep>(
    py: Python<'_>,
    header_addr: usize,
    total: usize,
    total_bytes: usize,
    block: bool,
    timeout_dur: Option<Duration>,
    mut keepalive: Option<&mut BatchKeepalive>,
    step_limit: StepLimit,
    mut try_step: TryStep,
) -> PyResult<usize>
where
    StepLimit: Fn(usize) -> usize + Send + Sync,
    TryStep: FnMut(usize, usize) -> TryPutMany + Send,
{
    if total == 0 {
        return send_empty_batch(py, header_addr);
    }

    if !block {
        return match try_step(0, total) {
            TryPutMany::Stored(0) | TryPutMany::Full => Err(attach_sent(py, queue_full(py), 0)),
            TryPutMany::Stored(n) => Ok(n),
            TryPutMany::Closed => Err(attach_sent(py, closed_error(), 0)),
        };
    }

    let mut sent = 0usize;
    if total_bytes <= OPTIMISTIC_INLINE_MAX_BYTES {
        while sent < total {
            let req = step_limit(total - sent);
            match try_step(sent, req) {
                TryPutMany::Stored(n) => {
                    debug_assert_ne!(n, 0);
                    sent += n;
                }
                TryPutMany::Closed => return Err(attach_sent(py, closed_error(), sent)),
                TryPutMany::Full => break,
            }
        }
        if sent == total {
            return Ok(total);
        }
    }

    if let Some(ka) = keepalive.as_mut() {
        ka.pin_for_detach(py, sent);
    }

    let result = wait_blocking(py, header_addr, false, timeout_dur, || {
        let prev = sent;
        while sent < total {
            let req = step_limit(total - sent);
            match try_step(sent, req) {
                TryPutMany::Stored(n) => {
                    debug_assert_ne!(n, 0);
                    sent += n;
                }
                TryPutMany::Closed => return ParkAttempt::Closed,
                TryPutMany::Full => {
                    return if sent > prev {
                        ParkAttempt::MadeProgress
                    } else {
                        ParkAttempt::Pending
                    };
                }
            }
        }
        ParkAttempt::Ready(total)
    });
    match result {
        Ok(n) => Ok(n),
        Err(err) => Err(attach_sent(py, err, sent)),
    }
}

#[inline]
pub fn recv_batch_loop<TryRecv>(
    py: Python<'_>,
    header_addr: usize,
    total_bytes: usize,
    target_stride: usize,
    block: bool,
    timeout_dur: Option<Duration>,
    mut try_recv: TryRecv,
) -> PyResult<usize>
where
    TryRecv: FnMut() -> TryGetMany + Send,
{
    if !block || total_bytes <= OPTIMISTIC_INLINE_MAX_BYTES {
        match try_recv() {
            TryGetMany::Loaded(n) => return Ok(n),
            TryGetMany::Closed => return Err(closed_error()),
            TryGetMany::PayloadTooLarge(len) => {
                return Err(value_error(format!(
                    "payload length {len} exceeds stride {target_stride}"
                )));
            }
            TryGetMany::Empty if !block => return Err(queue_empty(py)),
            TryGetMany::Empty => {}
        }
    }

    let outcome = wait_blocking(py, header_addr, true, timeout_dur, || match try_recv() {
        TryGetMany::Loaded(n) => ParkAttempt::Ready(Ok(n)),
        TryGetMany::PayloadTooLarge(len) => ParkAttempt::Ready(Err(len)),
        TryGetMany::Closed => ParkAttempt::Closed,
        TryGetMany::Empty => ParkAttempt::Pending,
    })?;

    outcome.map_err(|len| {
        value_error(format!(
            "payload length {len} exceeds stride {target_stride}"
        ))
    })
}
