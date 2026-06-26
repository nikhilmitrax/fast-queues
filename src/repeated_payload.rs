use crate::error::value_error;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PyList, PyTuple};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RepeatedPayload {
    ptr: usize,
    len: usize,
}

impl RepeatedPayload {
    #[inline(always)]
    pub(crate) fn new(ptr: usize, len: usize) -> Self {
        Self { ptr, len }
    }

    #[inline(always)]
    pub(crate) fn ptr(self) -> usize {
        self.ptr
    }

    #[inline(always)]
    pub(crate) fn len(self) -> usize {
        self.len
    }

    #[inline(always)]
    pub(crate) fn matches(self, other: Self) -> bool {
        ((self.ptr ^ other.ptr) | (self.len ^ other.len)) == 0
    }
}

pub(crate) struct RepeatedBytesBatch {
    pub(crate) owner: Option<Py<PyBytes>>,
    pub(crate) payload: RepeatedPayload,
    pub(crate) count: usize,
}

pub(crate) struct BorrowedBytesPayload {
    pub(crate) owner: Option<Py<PyBytes>>,
    pub(crate) payload: RepeatedPayload,
}

impl RepeatedBytesBatch {
    #[inline(always)]
    fn empty() -> Self {
        Self {
            owner: None,
            payload: RepeatedPayload::new(0, 0),
            count: 0,
        }
    }
}

#[inline(always)]
pub(crate) unsafe fn list_item_ptrs(list: &Bound<'_, PyList>) -> *const *mut ffi::PyObject {
    unsafe { (*(list.as_ptr() as *mut ffi::PyListObject)).ob_item as *const *mut ffi::PyObject }
}

#[inline(always)]
pub(crate) unsafe fn tuple_item_ptrs(tuple: &Bound<'_, PyTuple>) -> *const *mut ffi::PyObject {
    unsafe {
        (*(tuple.as_ptr() as *mut ffi::PyTupleObject))
            .ob_item
            .as_ptr()
    }
}

#[inline(always)]
unsafe fn repeated_item_ptr(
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
        let mut index = 1;
        while end - index >= 8 {
            let mismatch = unsafe {
                ((*item_ptrs.add(index)) as usize ^ first_addr)
                    | ((*item_ptrs.add(index + 1)) as usize ^ first_addr)
                    | ((*item_ptrs.add(index + 2)) as usize ^ first_addr)
                    | ((*item_ptrs.add(index + 3)) as usize ^ first_addr)
                    | ((*item_ptrs.add(index + 4)) as usize ^ first_addr)
                    | ((*item_ptrs.add(index + 5)) as usize ^ first_addr)
                    | ((*item_ptrs.add(index + 6)) as usize ^ first_addr)
                    | ((*item_ptrs.add(index + 7)) as usize ^ first_addr)
            };
            if mismatch != 0 {
                return None;
            }
            index += 8;
        }
        while index < end {
            let item_addr = unsafe { *item_ptrs.add(index) } as usize;
            if item_addr != first_addr {
                return None;
            }
            index += 1;
        }
    }
    Some(first_ptr)
}

#[inline(always)]
pub(crate) fn repeated_bytes_batch(
    list: Option<&Bound<'_, PyList>>,
    tuple: Option<&Bound<'_, PyTuple>>,
    slot_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    if let Some(list) = list {
        return repeated_list_bytes_batch(list, slot_size);
    }
    if let Some(tuple) = tuple {
        return repeated_tuple_bytes_batch(tuple, slot_size);
    }
    Ok(None)
}

#[inline(always)]
pub(crate) fn repeated_fixed_bytes_batch(
    list: Option<&Bound<'_, PyList>>,
    tuple: Option<&Bound<'_, PyTuple>>,
    record_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    if let Some(list) = list {
        return repeated_fixed_list_bytes_batch(list, record_size);
    }
    if let Some(tuple) = tuple {
        return repeated_fixed_tuple_bytes_batch(tuple, record_size);
    }
    Ok(None)
}

#[inline(always)]
pub(crate) unsafe fn checked_bytes_payload(
    py: Python<'_>,
    item_ptr: *mut ffi::PyObject,
) -> PyResult<BorrowedBytesPayload> {
    if unsafe { ffi::PyBytes_Check(item_ptr) } == 0 {
        let item = unsafe { Bound::<PyAny>::from_borrowed_ptr(py, item_ptr) };
        let _ = item.cast::<PyBytes>()?;
        unreachable!("PyBytes cast succeeded after PyBytes_Check failed");
    }

    let data_ptr = unsafe { ffi::PyBytes_AS_STRING(item_ptr) };
    let len = unsafe { ffi::Py_SIZE(item_ptr) };

    Ok(BorrowedBytesPayload {
        owner: None,
        payload: RepeatedPayload::new(data_ptr as usize, len as usize),
    })
}

#[inline(always)]
pub(crate) unsafe fn borrowed_bytes_payload(
    py: Python<'_>,
    item_ptr: *mut ffi::PyObject,
) -> PyResult<BorrowedBytesPayload> {
    let mut borrowed = unsafe { checked_bytes_payload(py, item_ptr)? };
    unsafe {
        ffi::Py_INCREF(item_ptr);
    }
    borrowed.owner = Some(unsafe { Py::<PyBytes>::from_owned_ptr(py, item_ptr) });
    Ok(borrowed)
}

#[inline(always)]
fn repeated_list_bytes_batch(
    list: &Bound<'_, PyList>,
    slot_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let count = list.len();
    if count == 0 {
        return Ok(Some(RepeatedBytesBatch::empty()));
    }

    let item_ptrs = unsafe { list_item_ptrs(list) };
    let Some(first_ptr) = (unsafe { repeated_item_ptr(item_ptrs, count) }) else {
        return Ok(None);
    };
    repeated_bytes_from_ptr(list.py(), first_ptr, slot_size, count, true)
}

#[inline(always)]
fn repeated_tuple_bytes_batch(
    tuple: &Bound<'_, PyTuple>,
    slot_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let count = tuple.len();
    if count == 0 {
        return Ok(Some(RepeatedBytesBatch::empty()));
    }

    let item_ptrs = unsafe { tuple_item_ptrs(tuple) };
    let Some(first_ptr) = (unsafe { repeated_item_ptr(item_ptrs, count) }) else {
        return Ok(None);
    };
    repeated_bytes_from_ptr(tuple.py(), first_ptr, slot_size, count, false)
}

#[inline(always)]
fn repeated_fixed_list_bytes_batch(
    list: &Bound<'_, PyList>,
    record_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let count = list.len();
    if count == 0 {
        return Ok(Some(RepeatedBytesBatch::empty()));
    }

    let item_ptrs = unsafe { list_item_ptrs(list) };
    let Some(first_ptr) = (unsafe { repeated_item_ptr(item_ptrs, count) }) else {
        return Ok(None);
    };
    repeated_fixed_bytes_from_ptr(list.py(), first_ptr, record_size, count, true)
}

#[inline(always)]
fn repeated_fixed_tuple_bytes_batch(
    tuple: &Bound<'_, PyTuple>,
    record_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let count = tuple.len();
    if count == 0 {
        return Ok(Some(RepeatedBytesBatch::empty()));
    }

    let item_ptrs = unsafe { tuple_item_ptrs(tuple) };
    let Some(first_ptr) = (unsafe { repeated_item_ptr(item_ptrs, count) }) else {
        return Ok(None);
    };
    repeated_fixed_bytes_from_ptr(tuple.py(), first_ptr, record_size, count, false)
}

#[inline(always)]
fn repeated_bytes_from_ptr(
    py: Python<'_>,
    item_ptr: *mut ffi::PyObject,
    slot_size: usize,
    count: usize,
    own_payload: bool,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let borrowed = if own_payload {
        unsafe { borrowed_bytes_payload(py, item_ptr)? }
    } else {
        unsafe { checked_bytes_payload(py, item_ptr)? }
    };
    if borrowed.payload.len() > slot_size {
        return Err(value_error(format!(
            "payload length {} exceeds slot_size {}",
            borrowed.payload.len(),
            slot_size
        )));
    }

    Ok(Some(RepeatedBytesBatch {
        owner: borrowed.owner,
        payload: borrowed.payload,
        count,
    }))
}

#[inline(always)]
fn repeated_fixed_bytes_from_ptr(
    py: Python<'_>,
    item_ptr: *mut ffi::PyObject,
    record_size: usize,
    count: usize,
    own_payload: bool,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let borrowed = if own_payload {
        unsafe { borrowed_bytes_payload(py, item_ptr)? }
    } else {
        unsafe { checked_bytes_payload(py, item_ptr)? }
    };
    if borrowed.payload.len() != record_size {
        return Err(value_error(format!(
            "payload length {} must equal record_size {}",
            borrowed.payload.len(),
            record_size
        )));
    }

    Ok(Some(RepeatedBytesBatch {
        owner: borrowed.owner,
        payload: borrowed.payload,
        count,
    }))
}

#[cfg(test)]
mod tests {
    use super::RepeatedPayload;

    #[test]
    fn repeated_payload_matches_pointer_and_length() {
        let payload = RepeatedPayload::new(0x1000, 64);

        assert!(payload.matches(RepeatedPayload::new(0x1000, 64)));
        assert!(!payload.matches(RepeatedPayload::new(0x1008, 64)));
        assert!(!payload.matches(RepeatedPayload::new(0x1000, 32)));
    }
}
