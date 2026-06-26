use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use crate::length_buffer::{fill_repeated_u64_lengths, WritableLengthBuffer};
use crate::repeated_payload::{
    borrowed_bytes_payload, checked_bytes_payload, list_item_ptrs, repeated_fixed_bytes_batch,
    tuple_item_ptrs,
};
use crate::ring::{
    deadline, wait_once, FixedClaimedMessage, FixedClaimedMessages, SharedRing, TryGetFixedClaim,
    TryGetFixedInto, TryGetManyFixedClaim, TryGetManyFixedInto, TryPut, TryPutMany,
};
use pyo3::buffer::PyBuffer;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple, PyType};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct FixedQueue {
    ring: Arc<SharedRing>,
    producer_claim_limit: usize,
    producer_claim_limit_auto: bool,
}

const DEFAULT_PRODUCER_CLAIM_LIMIT: usize = 32;

fn normalize_producer_claim_limit_value(
    producer_claim_limit: Option<usize>,
) -> Result<(usize, bool), &'static str> {
    match producer_claim_limit {
        Some(0) => Err("producer_claim_limit must be greater than 0"),
        Some(limit) => Ok((limit, false)),
        None => Ok((DEFAULT_PRODUCER_CLAIM_LIMIT, true)),
    }
}

fn normalize_producer_claim_limit(producer_claim_limit: Option<usize>) -> PyResult<(usize, bool)> {
    normalize_producer_claim_limit_value(producer_claim_limit).map_err(value_error)
}

fn optional_producer_claim_limit(
    producer_claim_limit: usize,
    producer_claim_limit_auto: bool,
) -> Option<usize> {
    if producer_claim_limit_auto {
        None
    } else {
        Some(producer_claim_limit)
    }
}

#[inline(always)]
fn producer_request_size(remaining: usize, producer_request_limit: usize) -> usize {
    remaining.min(producer_request_limit)
}

fn validate_record_size_value(len: usize, record_size: usize) -> PyResult<()> {
    if len != record_size {
        return Err(value_error(format!(
            "payload length {} must equal record_size {}",
            len, record_size
        )));
    }
    Ok(())
}

fn required_len_from_record_size(record_size: usize, max_messages: usize) -> PyResult<usize> {
    record_size
        .checked_mul(max_messages)
        .ok_or_else(|| value_error("required buffer length overflow"))
}

#[cfg(test)]
mod tests {
    use super::{
        normalize_producer_claim_limit_value, optional_producer_claim_limit, producer_request_size,
        FixedQueue, QueueState, DEFAULT_PRODUCER_CLAIM_LIMIT,
    };
    use std::time::Instant;

    #[test]
    fn producer_request_size_preserves_default_blocking_batches() {
        assert_eq!(producer_request_size(128, usize::MAX), 128);
        assert_eq!(producer_request_size(4096, usize::MAX), 4096);
    }

    #[test]
    fn producer_request_size_caps_blocking_batches_with_limit() {
        assert_eq!(producer_request_size(1, 64), 1);
        assert_eq!(producer_request_size(64, 64), 64);
        assert_eq!(producer_request_size(128, 64), 64);
        assert_eq!(producer_request_size(4096, 64), 64);
    }

    #[test]
    fn producer_request_size_preserves_nonblocking_batches() {
        assert_eq!(producer_request_size(128, usize::MAX), 128);
        assert_eq!(producer_request_size(4096, usize::MAX), 4096);
    }

    #[test]
    fn default_producer_claim_limit_uses_auto_cap() {
        let (limit, is_auto) = normalize_producer_claim_limit_value(None).unwrap();

        assert_eq!(limit, DEFAULT_PRODUCER_CLAIM_LIMIT);
        assert!(is_auto);
        assert_eq!(
            producer_request_size(128, limit),
            DEFAULT_PRODUCER_CLAIM_LIMIT
        );
    }

    #[test]
    fn explicit_producer_claim_limit_is_preserved() {
        let (limit, is_auto) = normalize_producer_claim_limit_value(Some(32)).unwrap();

        assert_eq!(limit, 32);
        assert!(!is_auto);
        assert_eq!(optional_producer_claim_limit(limit, is_auto), Some(32));
    }

    #[test]
    fn auto_producer_claim_limit_stays_hidden_from_public_api() {
        assert_eq!(
            optional_producer_claim_limit(DEFAULT_PRODUCER_CLAIM_LIMIT, true),
            None,
        );
    }

    #[test]
    fn zero_producer_claim_limit_is_rejected() {
        assert_eq!(
            normalize_producer_claim_limit_value(Some(0)),
            Err("producer_claim_limit must be greater than 0"),
        );
    }

    #[test]
    fn fixed_queue_exposes_u64_length_buffer_receive_api() {
        let _loop_method: fn(
            &FixedQueue,
            usize,
            usize,
            usize,
            usize,
            bool,
            Option<Instant>,
        ) -> Result<usize, QueueState> = FixedQueue::get_many_into_u64_lengths_loop;
    }

    #[test]
    fn fixed_queue_exposes_unchecked_fixed_u64_length_buffer_receive_api() {
        let _loop_method: fn(
            &FixedQueue,
            usize,
            usize,
            usize,
            usize,
            usize,
            bool,
            Option<Instant>,
        ) -> Result<usize, QueueState> = FixedQueue::get_many_fixed_into_lengths_unchecked_loop;
    }
}

#[pymethods]
impl FixedQueue {
    #[new]
    #[pyo3(signature = (capacity = 4096, record_size = 64, producer_claim_limit = None))]
    pub fn new(
        capacity: usize,
        record_size: usize,
        producer_claim_limit: Option<usize>,
    ) -> PyResult<Self> {
        let ring = SharedRing::create(capacity, record_size).map_err(runtime_error)?;
        let (producer_claim_limit, producer_claim_limit_auto) =
            normalize_producer_claim_limit(producer_claim_limit)?;
        Ok(Self {
            ring: Arc::new(ring),
            producer_claim_limit,
            producer_claim_limit_auto,
        })
    }

    #[classmethod]
    #[pyo3(signature = (name, capacity, record_size, producer_claim_limit = None))]
    fn _from_descriptor(
        _cls: &Bound<'_, PyType>,
        name: String,
        capacity: usize,
        record_size: usize,
        producer_claim_limit: Option<usize>,
    ) -> PyResult<Self> {
        let ring = SharedRing::open(&name, capacity, record_size).map_err(runtime_error)?;
        let (producer_claim_limit, producer_claim_limit_auto) =
            normalize_producer_claim_limit(producer_claim_limit)?;
        Ok(Self {
            ring: Arc::new(ring),
            producer_claim_limit,
            producer_claim_limit_auto,
        })
    }

    fn __reduce__(
        &self,
        py: Python<'_>,
    ) -> PyResult<(Py<PyAny>, (String, usize, usize, Option<usize>))> {
        let module = py.import("fast_multiprocessing._rust")?;
        let queue_type = module.getattr("FixedQueue")?;
        let rebuild = queue_type.getattr("_from_descriptor")?.unbind();
        let (name, capacity, record_size) = self.ring.descriptor();
        Ok((
            rebuild,
            (
                name.to_string(),
                capacity,
                record_size,
                optional_producer_claim_limit(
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
    pub fn record_size(&self) -> usize {
        self.ring.slot_size()
    }

    #[getter]
    pub fn slot_size(&self) -> usize {
        self.ring.slot_size()
    }

    #[getter]
    pub fn producer_claim_limit(&self) -> Option<usize> {
        optional_producer_claim_limit(self.producer_claim_limit, self.producer_claim_limit_auto)
    }

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put(
        &self,
        py: Python<'_>,
        data: &[u8],
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let record_size = self.ring.slot_size();
        validate_record_size_value(data.len(), record_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        let source_addr = data.as_ptr() as usize;
        py.detach(|| self.put_fixed_loop(source_addr, block, deadline))
            .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (messages, block = true, timeout = None))]
    pub fn put_many(
        &self,
        py: Python<'_>,
        messages: &Bound<'_, PyAny>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let record_size = self.ring.slot_size();
        let list = messages.cast::<PyList>().ok();
        let tuple = if list.is_none() {
            messages.cast::<PyTuple>().ok()
        } else {
            None
        };
        if let Some(batch) = repeated_fixed_bytes_batch(list, tuple, record_size)? {
            let source_addr = batch.payload.ptr();
            let count = batch.count;
            let deadline = deadline(timeout);
            let result = if count == 1 {
                py.detach(|| self.put_fixed_loop(source_addr, block, deadline))
                    .map(|_| 1)
            } else {
                py.detach(|| self.put_many_repeated_loop(source_addr, count, block, deadline))
            };
            drop(batch.owner);
            return result.map_err(|state: QueueState| state.into_pyerr(py));
        }
        let capacity_hint = list.as_ref().map_or_else(
            || tuple.as_ref().map_or(0, |tuple| tuple.len()),
            |list| list.len(),
        );
        let mut first_owner: Option<Py<PyBytes>> = None;
        let mut owners: Vec<Py<PyBytes>> = Vec::new();
        let mut payload_ptrs: Vec<usize> = Vec::new();
        let mut repeated_payload_ptr: Option<usize> = None;
        let mut repeated_item_ptr: Option<*mut ffi::PyObject> = None;
        let mut repeated_count = 0;
        let mut all_payloads_same = true;
        let mut push_item_ptr = |item_ptr: *mut ffi::PyObject, own_payload: bool| -> PyResult<()> {
            if all_payloads_same && repeated_item_ptr == Some(item_ptr) {
                repeated_count += 1;
                return Ok(());
            }
            let borrowed = if own_payload {
                unsafe { borrowed_bytes_payload(py, item_ptr)? }
            } else {
                unsafe { checked_bytes_payload(py, item_ptr)? }
            };
            let payload = borrowed.payload;
            validate_record_size_value(payload.len(), record_size)?;
            let payload_ptr = payload.ptr();
            if all_payloads_same {
                if let Some(first_payload_ptr) = repeated_payload_ptr {
                    if payload_ptr == first_payload_ptr {
                        repeated_count += 1;
                        return Ok(());
                    }
                    all_payloads_same = false;
                    payload_ptrs.reserve(capacity_hint.max(repeated_count + 1));
                    if first_owner.is_some() || borrowed.owner.is_some() {
                        owners.reserve(capacity_hint.max(repeated_count + 1));
                    }
                    payload_ptrs.resize(repeated_count, first_payload_ptr);
                    if let Some(owner) = first_owner.take() {
                        owners.push(owner);
                    }
                } else {
                    repeated_payload_ptr = Some(payload_ptr);
                    repeated_item_ptr = Some(item_ptr);
                    repeated_count = 1;
                    first_owner = borrowed.owner;
                    return Ok(());
                }
            }
            payload_ptrs.push(payload_ptr);
            if let Some(owner) = borrowed.owner {
                owners.push(owner);
            }
            Ok(())
        };
        if let Some(list) = list {
            let item_ptrs = unsafe { list_item_ptrs(list) };
            for index in 0..list.len() {
                let item_ptr = unsafe { *item_ptrs.add(index) };
                push_item_ptr(item_ptr, true)?;
            }
        } else if let Some(tuple) = tuple {
            let item_ptrs = unsafe { tuple_item_ptrs(tuple) };
            for index in 0..tuple.len() {
                let item_ptr = unsafe { *item_ptrs.add(index) };
                push_item_ptr(item_ptr, false)?;
            }
        } else {
            for item in messages.try_iter()? {
                let item = item?;
                let item_ptr = item.as_ptr();
                push_item_ptr(item_ptr, true)?;
            }
        }
        let count = if all_payloads_same {
            repeated_count
        } else {
            payload_ptrs.len()
        };
        let deadline = deadline(timeout);
        let result = if all_payloads_same {
            let source_addr = repeated_payload_ptr.unwrap_or(0);
            if count == 1 {
                py.detach(|| self.put_fixed_loop(source_addr, block, deadline))
                    .map(|_| 1)
            } else {
                py.detach(|| self.put_many_repeated_loop(source_addr, count, block, deadline))
            }
        } else {
            let source_ptrs_addr = payload_ptrs.as_ptr() as usize;
            py.detach(|| self.put_many_ptr_array_loop(source_ptrs_addr, count, block, deadline))
        };
        drop(first_owner);
        drop(owners);
        result.map_err(|state: QueueState| state.into_pyerr(py))
    }

    #[pyo3(signature = (data, count, block = true, timeout = None))]
    pub fn put_many_repeated(
        &self,
        py: Python<'_>,
        data: &[u8],
        count: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if count == 0 {
            return Err(value_error("count must be greater than 0"));
        }
        let record_size = self.ring.slot_size();
        validate_record_size_value(data.len(), record_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }

        let source_addr = data.as_ptr() as usize;
        let deadline = deadline(timeout);
        if count == 1 {
            return py
                .detach(|| self.put_fixed_loop(source_addr, block, deadline))
                .map(|_| 1)
                .map_err(|state| state.into_pyerr(py));
        }
        py.detach(|| self.put_many_repeated_loop(source_addr, count, block, deadline))
            .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put_from(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let buffer = PyBuffer::<u8>::get(data)?;
        let record_size = self.ring.slot_size();
        validate_record_size_value(buffer.len_bytes(), record_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        if buffer.is_c_contiguous() {
            let source_addr = buffer.buf_ptr() as usize;
            py.detach(|| self.put_fixed_loop(source_addr, block, deadline))
                .map_err(|state| state.into_pyerr(py))
        } else {
            let data = buffer.to_vec(py)?;
            let source_addr = data.as_ptr() as usize;
            py.detach(|| self.put_fixed_loop(source_addr, block, deadline))
                .map_err(|state| state.into_pyerr(py))
        }
    }

    #[pyo3(signature = (buffer, payload_size, max_messages, block = true, timeout = None))]
    pub fn put_many_from(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        payload_size: usize,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let record_size = self.ring.slot_size();
        validate_record_size_value(payload_size, record_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        if max_messages == 1 {
            if buffer_len < record_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, record_size
                )));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let source_addr = buffer.buf_ptr() as usize;
            let deadline = deadline(timeout);
            return py
                .detach(|| self.put_fixed_loop(source_addr, block, deadline))
                .map(|_| 1)
                .map_err(|state| state.into_pyerr(py));
        }
        let required_len = required_len_from_record_size(record_size, max_messages)?;
        if buffer_len < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer_len, required_len
            )));
        }
        if !buffer.is_c_contiguous() {
            return Err(value_error("buffer must be C-contiguous"));
        }

        let source_addr = buffer.buf_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| {
            self.put_many_from_loop(source_addr, record_size, max_messages, block, deadline)
        })
        .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (data, max_messages, block = true, timeout = None))]
    pub fn put_many_from_bytes(
        &self,
        py: Python<'_>,
        data: &[u8],
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let record_size = self.ring.slot_size();
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let data_len = data.len();
        if max_messages == 1 {
            if data_len < record_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    data_len, record_size
                )));
            }

            let source_addr = data.as_ptr() as usize;
            let deadline = deadline(timeout);
            return py
                .detach(|| self.put_fixed_loop(source_addr, block, deadline))
                .map(|_| 1)
                .map_err(|state| state.into_pyerr(py));
        }
        let required_len = required_len_from_record_size(record_size, max_messages)?;
        if data_len < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                data_len, required_len
            )));
        }

        let source_addr = data.as_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| {
            self.put_many_from_loop(source_addr, record_size, max_messages, block, deadline)
        })
        .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn get(&self, py: Python<'_>, block: bool, timeout: Option<f64>) -> PyResult<Py<PyBytes>> {
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        let claim = py
            .detach(|| self.get_fixed_claim_loop(block, deadline))
            .map_err(|state| state.into_pyerr(py))?;
        let data = PyBytes::new(py, claim.as_slice()).unbind();
        drop(claim);
        Ok(data)
    }

    #[pyo3(signature = (max_messages, block = true, timeout = None))]
    pub fn get_many(
        &self,
        py: Python<'_>,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<Vec<Py<PyBytes>>> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        if max_messages == 1 {
            let claim = py
                .detach(|| self.get_fixed_claim_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            let data = PyBytes::new(py, claim.as_slice()).unbind();
            drop(claim);
            return Ok(vec![data]);
        }
        let claim = py
            .detach(|| self.get_many_claim_loop(max_messages, block, deadline))
            .map_err(|state| state.into_pyerr(py))?;
        let count = claim.len();
        let mut out = Vec::with_capacity(count);
        for index in 0..count {
            out.push(PyBytes::new(py, claim.as_slice(index)).unbind());
        }
        drop(claim);
        Ok(out)
    }

    #[pyo3(signature = (buffer, max_messages, block = true, timeout = None))]
    pub fn get_many_into(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<Vec<usize>> {
        let record_size = self.ring.slot_size();
        let count = self.get_many_fixed_into_count_unchecked_with_record_size(
            py,
            buffer,
            record_size,
            record_size,
            max_messages,
            block,
            timeout,
        )?;
        Ok(vec![record_size; count])
    }

    #[pyo3(signature = (buffer, lengths, max_messages, block = true, timeout = None))]
    pub fn get_many_into_lengths(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        lengths: &Bound<'_, PyAny>,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        let record_size = self.ring.slot_size();
        if max_messages == 1 {
            if buffer_len < record_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, record_size
                )));
            }
            if buffer.readonly() {
                return Err(value_error("buffer must be writable"));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let length_record_size = size_of::<u64>();
            let lengths = WritableLengthBuffer::get(lengths, length_record_size)?;

            let target_addr = buffer.buf_ptr() as usize;
            let lengths_addr = lengths.buf_addr();
            let deadline = deadline(timeout);
            let length = py
                .detach(|| self.get_fixed_into_ptr_loop(target_addr, block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            unsafe {
                std::ptr::write_unaligned(lengths_addr as *mut u64, length as u64);
            }
            return Ok(1);
        }
        let required_len = required_len_from_record_size(record_size, max_messages)?;
        if buffer_len < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer_len, required_len
            )));
        }
        if buffer.readonly() {
            return Err(value_error("buffer must be writable"));
        }
        if !buffer.is_c_contiguous() {
            return Err(value_error("buffer must be C-contiguous"));
        }

        let required_lengths_len = size_of::<u64>()
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required lengths buffer length overflow"))?;
        let lengths = WritableLengthBuffer::get(lengths, required_lengths_len)?;

        let target_addr = buffer.buf_ptr() as usize;
        let lengths_addr = lengths.buf_addr();
        let deadline = deadline(timeout);
        py.detach(|| {
            self.get_many_into_u64_lengths_loop(
                target_addr,
                lengths_addr,
                record_size,
                max_messages,
                block,
                deadline,
            )
        })
        .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (buffer, max_messages, block = true, timeout = None))]
    pub fn get_many_into_count(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let record_size = self.ring.slot_size();
        self.get_many_fixed_into_count_unchecked_with_record_size(
            py,
            buffer,
            record_size,
            record_size,
            max_messages,
            block,
            timeout,
        )
    }

    #[pyo3(signature = (buffer, payload_size, max_messages, block = true, timeout = None))]
    pub fn get_many_into_packed_count(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        payload_size: usize,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let record_size = self.ring.slot_size();
        self.get_many_fixed_into_count_unchecked_with_record_size(
            py,
            buffer,
            payload_size,
            record_size,
            max_messages,
            block,
            timeout,
        )
    }

    #[pyo3(signature = (buffer, payload_size, max_messages, block = true, timeout = None))]
    pub fn get_many_fixed_into_count_unchecked(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        payload_size: usize,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let record_size = self.ring.slot_size();
        self.get_many_fixed_into_count_unchecked_with_record_size(
            py,
            buffer,
            payload_size,
            record_size,
            max_messages,
            block,
            timeout,
        )
    }

    #[pyo3(signature = (buffer, lengths, payload_size, max_messages, block = true, timeout = None))]
    pub fn get_many_fixed_into_lengths_unchecked(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        lengths: &Bound<'_, PyAny>,
        payload_size: usize,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let record_size = self.ring.slot_size();
        validate_record_size_value(payload_size, record_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        if max_messages == 1 {
            if buffer_len < record_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, record_size
                )));
            }
            if buffer.readonly() {
                return Err(value_error("buffer must be writable"));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let length_record_size = size_of::<u64>();
            let lengths = WritableLengthBuffer::get(lengths, length_record_size)?;

            let target_addr = buffer.buf_ptr() as usize;
            let lengths_addr = lengths.buf_addr();
            let deadline = deadline(timeout);
            let length = py
                .detach(|| self.get_fixed_into_ptr_loop(target_addr, block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            unsafe {
                std::ptr::write_unaligned(lengths_addr as *mut u64, length as u64);
            }
            return Ok(1);
        }
        let required_len = required_len_from_record_size(record_size, max_messages)?;
        if buffer_len < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer_len, required_len
            )));
        }
        if buffer.readonly() {
            return Err(value_error("buffer must be writable"));
        }
        if !buffer.is_c_contiguous() {
            return Err(value_error("buffer must be C-contiguous"));
        }

        let required_lengths_len = size_of::<u64>()
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required lengths buffer length overflow"))?;
        let lengths = WritableLengthBuffer::get(lengths, required_lengths_len)?;

        let target_addr = buffer.buf_ptr() as usize;
        let lengths_addr = lengths.buf_addr();
        let deadline = deadline(timeout);
        py.detach(|| {
            self.get_many_fixed_into_lengths_unchecked_loop(
                target_addr,
                lengths_addr,
                payload_size,
                record_size,
                max_messages,
                block,
                deadline,
            )
        })
        .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (buffer, block = true, timeout = None))]
    pub fn get_into(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        let record_size = self.ring.slot_size();
        if buffer_len < record_size {
            return Err(value_error(format!(
                "buffer length {} is smaller than record_size {}",
                buffer_len, record_size
            )));
        }
        if buffer.readonly() {
            return Err(value_error("buffer must be writable"));
        }
        if !buffer.is_c_contiguous() {
            return Err(value_error("buffer must be C-contiguous"));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let target_addr = buffer.buf_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| self.get_fixed_into_ptr_loop(target_addr, block, deadline))
            .map_err(|state| state.into_pyerr(py))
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
}

impl FixedQueue {
    fn get_many_fixed_into_count_unchecked_with_record_size(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        payload_size: usize,
        record_size: usize,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        validate_record_size_value(payload_size, record_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        if max_messages == 1 {
            if buffer_len < record_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, record_size
                )));
            }
            if buffer.readonly() {
                return Err(value_error("buffer must be writable"));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let target_addr = buffer.buf_ptr() as usize;
            let deadline = deadline(timeout);
            return py
                .detach(|| self.get_fixed_into_ptr_loop(target_addr, block, deadline))
                .map(|_| 1)
                .map_err(|state| state.into_pyerr(py));
        }
        let required_len = required_len_from_record_size(record_size, max_messages)?;
        if buffer_len < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer_len, required_len
            )));
        }
        if buffer.readonly() {
            return Err(value_error("buffer must be writable"));
        }
        if !buffer.is_c_contiguous() {
            return Err(value_error("buffer must be C-contiguous"));
        }

        let target_addr = buffer.buf_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| {
            self.get_many_into_count_loop(target_addr, record_size, max_messages, block, deadline)
        })
        .map_err(|state| state.into_pyerr(py))
    }

    fn get_fixed_into_ptr_loop(
        &self,
        target_addr: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut iteration: u32 = 0;
        let target = target_addr as *mut u8;
        loop {
            match unsafe { self.ring.try_get_fixed_into_ptr(target) } {
                TryGetFixedInto::Loaded(len) => return Ok(len),
                TryGetFixedInto::Closed => return Err(QueueState::Closed),
                TryGetFixedInto::Empty if !block => return Err(QueueState::Empty),
                TryGetFixedInto::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }

    fn put_fixed_loop(
        &self,
        source_addr: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<(), QueueState> {
        let mut iteration: u32 = 0;
        let source = source_addr as *const u8;
        loop {
            match unsafe { self.ring.try_put_fixed_from_ptr(source) } {
                TryPut::Stored => return Ok(()),
                TryPut::Closed => return Err(QueueState::Closed),
                TryPut::Full if !block => return Err(QueueState::Full),
                TryPut::Full => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Full);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }

    fn put_many_from_loop(
        &self,
        source_addr: usize,
        record_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut source = source_addr as *const u8;
        let mut iteration: u32 = 0;
        let producer_claim_limit = self.producer_claim_limit;
        let producer_request_limit = if block {
            producer_claim_limit
        } else {
            usize::MAX
        };
        let mut remaining = max_messages;
        while remaining > 0 {
            let request = producer_request_size(remaining, producer_request_limit);
            match unsafe {
                self.ring
                    .try_put_many_fixed_from_ptr_nonempty(source, request)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    source = unsafe { source.add(count * record_size) };
                    iteration = 0;
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Full);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
        Ok(max_messages)
    }

    fn put_many_ptr_array_loop(
        &self,
        source_ptrs_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut source_ptrs = source_ptrs_addr as *const usize;
        let mut iteration: u32 = 0;
        let producer_claim_limit = self.producer_claim_limit;
        let producer_request_limit = if block {
            producer_claim_limit
        } else {
            usize::MAX
        };
        let mut remaining = max_messages;
        while remaining > 0 {
            let request = producer_request_size(remaining, producer_request_limit);
            match unsafe {
                self.ring
                    .try_put_many_fixed_from_ptr_array_nonempty(source_ptrs, request)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    source_ptrs = unsafe { source_ptrs.add(count) };
                    iteration = 0;
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Full);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
        Ok(max_messages)
    }

    fn put_many_repeated_loop(
        &self,
        source_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut iteration: u32 = 0;
        let source = source_addr as *const u8;
        let producer_claim_limit = self.producer_claim_limit;
        let producer_request_limit = if block {
            producer_claim_limit
        } else {
            usize::MAX
        };
        let mut remaining = max_messages;
        while remaining > 0 {
            let request = producer_request_size(remaining, producer_request_limit);
            match unsafe {
                self.ring
                    .try_put_many_fixed_repeated_from_ptr_nonempty(source, request)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    iteration = 0;
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Full);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
        Ok(max_messages)
    }

    fn get_many_into_count_loop(
        &self,
        target_addr: usize,
        record_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut target = target_addr as *mut u8;
        let mut iteration: u32 = 0;
        let mut remaining = max_messages;
        while remaining > 0 {
            match unsafe {
                self.ring
                    .try_get_many_full_slots_into_ptr_nonempty(target, remaining)
            } {
                TryGetManyFixedInto::Loaded(loaded) => {
                    debug_assert_ne!(loaded, 0);
                    remaining -= loaded;
                    target = unsafe { target.add(loaded * record_size) };
                    iteration = 0;
                }
                TryGetManyFixedInto::Closed if remaining < max_messages => {
                    return Ok(max_messages - remaining);
                }
                TryGetManyFixedInto::Closed => return Err(QueueState::Closed),
                TryGetManyFixedInto::Empty if remaining < max_messages => {
                    return Ok(max_messages - remaining);
                }
                TryGetManyFixedInto::Empty if !block => return Err(QueueState::Empty),
                TryGetManyFixedInto::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
        Ok(max_messages)
    }

    fn get_many_into_u64_lengths_loop(
        &self,
        target_addr: usize,
        lengths_addr: usize,
        record_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let copied =
            self.get_many_into_count_loop(target_addr, record_size, max_messages, block, deadline)?;
        unsafe {
            fill_repeated_u64_lengths(lengths_addr, record_size, copied);
        }
        Ok(copied)
    }

    fn get_many_fixed_into_lengths_unchecked_loop(
        &self,
        target_addr: usize,
        lengths_addr: usize,
        payload_size: usize,
        record_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let copied =
            self.get_many_into_count_loop(target_addr, record_size, max_messages, block, deadline)?;
        unsafe {
            fill_repeated_u64_lengths(lengths_addr, payload_size, copied);
        }
        Ok(copied)
    }

    fn get_fixed_claim_loop(
        &self,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<FixedClaimedMessage<'_>, QueueState> {
        let mut iteration: u32 = 0;
        loop {
            match self.ring.try_get_fixed_claim() {
                TryGetFixedClaim::Loaded(claim) => return Ok(claim),
                TryGetFixedClaim::Closed => return Err(QueueState::Closed),
                TryGetFixedClaim::Empty if !block => return Err(QueueState::Empty),
                TryGetFixedClaim::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }

    fn get_many_claim_loop(
        &self,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<FixedClaimedMessages<'_>, QueueState> {
        let mut iteration: u32 = 0;
        loop {
            match self.ring.try_get_many_fixed_claim_nonempty(max_messages) {
                TryGetManyFixedClaim::Loaded(claim) => return Ok(claim),
                TryGetManyFixedClaim::Closed => return Err(QueueState::Closed),
                TryGetManyFixedClaim::Empty if !block => return Err(QueueState::Empty),
                TryGetManyFixedClaim::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }
}

enum QueueState {
    Empty,
    Full,
    Closed,
}

impl QueueState {
    fn into_pyerr(self, py: Python<'_>) -> PyErr {
        match self {
            QueueState::Empty => queue_empty(py),
            QueueState::Full => queue_full(py),
            QueueState::Closed => runtime_error("queue is closed"),
        }
    }
}
