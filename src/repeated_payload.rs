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
    pub(crate) fn new(ptr: usize, len: usize) -> Self {
        Self { ptr, len }
    }

    pub(crate) fn ptr(self) -> usize {
        self.ptr
    }

    pub(crate) fn len(self) -> usize {
        self.len
    }

    pub(crate) fn matches(self, ptr: usize, len: usize) -> bool {
        self.ptr == ptr && self.len == len
    }
}

pub(crate) struct RepeatedBytesBatch {
    pub(crate) owner: Option<Py<PyBytes>>,
    pub(crate) payload: RepeatedPayload,
    pub(crate) count: usize,
}

impl RepeatedBytesBatch {
    fn empty() -> Self {
        Self {
            owner: None,
            payload: RepeatedPayload::new(0, 0),
            count: 0,
        }
    }
}

pub(crate) fn repeated_bytes_batch(
    messages: &Bound<'_, PyAny>,
    slot_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    if let Ok(list) = messages.cast::<PyList>() {
        return repeated_list_bytes_batch(list, slot_size);
    }
    if let Ok(tuple) = messages.cast::<PyTuple>() {
        return repeated_tuple_bytes_batch(tuple, slot_size);
    }
    Ok(None)
}

fn repeated_list_bytes_batch(
    list: &Bound<'_, PyList>,
    slot_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let count = list.len();
    if count == 0 {
        return Ok(Some(RepeatedBytesBatch::empty()));
    }

    // SAFETY: count > 0, all indexes are in bounds, and this scan holds the GIL
    // without calling back into Python, so list contents cannot change here.
    let first_ptr = unsafe { ffi::PyList_GET_ITEM(list.as_ptr(), 0) };
    for index in 1..count {
        // SAFETY: index is in 1..count and the list is not mutated during this scan.
        let item_ptr = unsafe { ffi::PyList_GET_ITEM(list.as_ptr(), index as ffi::Py_ssize_t) };
        if item_ptr != first_ptr {
            return Ok(None);
        }
    }
    repeated_bytes_from_ptr(list.py(), first_ptr, slot_size, count)
}

fn repeated_tuple_bytes_batch(
    tuple: &Bound<'_, PyTuple>,
    slot_size: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    let count = tuple.len();
    if count == 0 {
        return Ok(Some(RepeatedBytesBatch::empty()));
    }

    // SAFETY: count > 0, all indexes are in bounds, and tuples are immutable.
    let first_ptr = unsafe { ffi::PyTuple_GET_ITEM(tuple.as_ptr(), 0) };
    for index in 1..count {
        // SAFETY: index is in 1..count and tuples are immutable.
        let item_ptr = unsafe { ffi::PyTuple_GET_ITEM(tuple.as_ptr(), index as ffi::Py_ssize_t) };
        if item_ptr != first_ptr {
            return Ok(None);
        }
    }
    repeated_bytes_from_ptr(tuple.py(), first_ptr, slot_size, count)
}

fn repeated_bytes_from_ptr(
    py: Python<'_>,
    item_ptr: *mut ffi::PyObject,
    slot_size: usize,
    count: usize,
) -> PyResult<Option<RepeatedBytesBatch>> {
    // SAFETY: callers pass a non-null borrowed element pointer from a live list or
    // tuple while the GIL is held. Bound::from_borrowed_ptr increments the refcount.
    let item = unsafe { Bound::<PyAny>::from_borrowed_ptr(py, item_ptr) };
    let bytes = item.cast::<PyBytes>()?;
    let data = bytes.as_bytes();
    if data.len() > slot_size {
        return Err(value_error(format!(
            "payload length {} exceeds slot_size {}",
            data.len(),
            slot_size
        )));
    }

    Ok(Some(RepeatedBytesBatch {
        owner: Some(bytes.clone().unbind()),
        payload: RepeatedPayload::new(data.as_ptr() as usize, data.len()),
        count,
    }))
}

#[cfg(test)]
mod tests {
    use super::RepeatedPayload;

    #[test]
    fn repeated_payload_matches_pointer_and_length() {
        let payload = RepeatedPayload::new(0x1000, 64);

        assert!(payload.matches(0x1000, 64));
        assert!(!payload.matches(0x1008, 64));
        assert!(!payload.matches(0x1000, 32));
    }
}
