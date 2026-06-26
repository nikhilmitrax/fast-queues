use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use crate::length_buffer::{fill_repeated_u64_lengths, WritableLengthBuffer};
use crate::repeated_payload::{
    borrowed_bytes_payload, checked_bytes_payload, list_item_ptrs, repeated_bytes_batch,
    tuple_item_ptrs, RepeatedPayload,
};
use crate::ring::{
    deadline, wait_once, TryGetFixedInto, TryGetInto, TryGetMany, TryGetManyFixedInto, TryPut,
    TryPutMany,
};
use crate::spsc_ring::{
    SpscBatchPayload, SpscClaimedMessage, SpscClaimedMessages, SpscRing, SpscTryGetClaim,
    SpscTryGetManyClaim,
};
use pyo3::buffer::PyBuffer;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple, PyType};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

#[inline(always)]
fn use_full_slot_copy_path(payload_size: usize, slot_size: usize) -> bool {
    payload_size == slot_size
}

#[inline(always)]
fn producer_request_size(remaining: usize, capacity: usize, split_claim_size: usize) -> usize {
    if split_claim_size != 0 && remaining >= capacity {
        return split_claim_size;
    }
    remaining
}

#[cfg(test)]
mod tests {
    use super::{producer_request_size, use_full_slot_copy_path};

    #[test]
    fn full_slot_copy_path_covers_default_batch_sized_transfers() {
        assert!(use_full_slot_copy_path(64, 64));
        assert!(!use_full_slot_copy_path(32, 64));
    }

    #[test]
    fn producer_request_size_preserves_nonblocking_full_capacity_batches() {
        assert_eq!(producer_request_size(8, 8, 0), 8);
        assert_eq!(producer_request_size(16, 8, 0), 16);
    }

    #[test]
    fn producer_request_size_preserves_partial_blocking_batches() {
        assert_eq!(producer_request_size(4, 8, 4), 4);
        assert_eq!(producer_request_size(7, 8, 4), 7);
    }

    #[test]
    fn producer_request_size_halves_full_blocking_batches() {
        assert_eq!(producer_request_size(8, 8, 4), 4);
        assert_eq!(producer_request_size(16, 8, 4), 4);
    }

    #[test]
    fn producer_request_size_keeps_capacity_one_at_one() {
        assert_eq!(producer_request_size(1, 1, 1), 1);
        assert_eq!(producer_request_size(4, 1, 1), 1);
    }
}

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct SpscQueue {
    ring: Arc<SpscRing>,
}

#[pymethods]
impl SpscQueue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096))]
    pub fn new(capacity: usize, slot_size: usize) -> PyResult<Self> {
        let ring = SpscRing::create(capacity, slot_size).map_err(runtime_error)?;
        Ok(Self {
            ring: Arc::new(ring),
        })
    }

    #[classmethod]
    fn _from_descriptor(
        _cls: &Bound<'_, PyType>,
        name: String,
        capacity: usize,
        slot_size: usize,
    ) -> PyResult<Self> {
        let ring = SpscRing::open(&name, capacity, slot_size).map_err(runtime_error)?;
        Ok(Self {
            ring: Arc::new(ring),
        })
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, (String, usize, usize))> {
        let module = py.import("fast_multiprocessing._rust")?;
        let queue_type = module.getattr("SpscQueue")?;
        let rebuild = queue_type.getattr("_from_descriptor")?.unbind();
        let (name, capacity, slot_size) = self.ring.descriptor();
        Ok((rebuild, (name.to_string(), capacity, slot_size)))
    }

    #[getter]
    pub fn capacity(&self) -> usize {
        self.ring.capacity()
    }

    #[getter]
    pub fn slot_size(&self) -> usize {
        self.ring.slot_size()
    }

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put(
        &self,
        py: Python<'_>,
        data: &[u8],
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let slot_size = self.ring.slot_size();
        let payload_size = data.len();
        if payload_size > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size, slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        let source_addr = data.as_ptr() as usize;
        if payload_size == slot_size {
            py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
                .map_err(|state| state.into_pyerr(py))
        } else {
            py.detach(|| {
                self.put_from_ptr_loop(source_addr, payload_size, slot_size, block, deadline)
            })
            .map_err(|state| state.into_pyerr(py))
        }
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
        let slot_size = self.ring.slot_size();
        let list = messages.cast::<PyList>().ok();
        let tuple = if list.is_none() {
            messages.cast::<PyTuple>().ok()
        } else {
            None
        };
        if let Some(batch) = repeated_bytes_batch(list, tuple, slot_size)? {
            let source_addr = batch.payload.ptr();
            let payload_size = batch.payload.len();
            let count = batch.count;
            let deadline = deadline(timeout);
            let result = if count == 1 {
                let result = if payload_size == slot_size {
                    py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
                } else {
                    py.detach(|| {
                        self.put_from_ptr_loop(
                            source_addr,
                            payload_size,
                            slot_size,
                            block,
                            deadline,
                        )
                    })
                };
                result.map(|_| 1)
            } else {
                py.detach(|| {
                    self.put_many_repeated_loop(
                        source_addr,
                        payload_size,
                        slot_size,
                        count,
                        block,
                        deadline,
                    )
                })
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
        let mut payloads: Vec<SpscBatchPayload> = Vec::new();
        let mut payload_ptrs: Vec<usize> = Vec::new();
        let mut repeated_payload: Option<RepeatedPayload> = None;
        let mut repeated_item_ptr: Option<*mut ffi::PyObject> = None;
        let mut repeated_count = 0;
        let mut all_payloads_same = true;
        let mut all_payloads_full_slot = true;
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
            if payload.len() > slot_size {
                return Err(value_error(format!(
                    "payload length {} exceeds slot_size {}",
                    payload.len(),
                    slot_size
                )));
            }
            let payload_full_slot = payload.len() == slot_size;
            if all_payloads_same {
                if let Some(first_payload) = repeated_payload {
                    if first_payload.matches(payload) {
                        repeated_count += 1;
                        return Ok(());
                    }
                    all_payloads_same = false;
                    if first_payload.len() == slot_size && payload_full_slot {
                        payload_ptrs.reserve(capacity_hint.max(repeated_count + 1));
                        payload_ptrs.resize(repeated_count, first_payload.ptr());
                    } else {
                        all_payloads_full_slot = false;
                        payloads.reserve(capacity_hint.max(repeated_count + 1));
                        payloads.resize(
                            repeated_count,
                            SpscBatchPayload {
                                ptr: first_payload.ptr(),
                                len: first_payload.len(),
                            },
                        );
                    }
                    if first_owner.is_some() || borrowed.owner.is_some() {
                        owners.reserve(capacity_hint.max(repeated_count + 1));
                    }
                    if let Some(owner) = first_owner.take() {
                        owners.push(owner);
                    }
                } else {
                    repeated_payload = Some(payload);
                    repeated_item_ptr = Some(item_ptr);
                    repeated_count = 1;
                    first_owner = borrowed.owner;
                    return Ok(());
                }
            }
            if all_payloads_full_slot && payload_full_slot {
                payload_ptrs.push(payload.ptr());
            } else {
                if all_payloads_full_slot {
                    all_payloads_full_slot = false;
                    payloads.reserve(capacity_hint.max(payload_ptrs.len() + 1));
                    payloads.extend(payload_ptrs.drain(..).map(|ptr| SpscBatchPayload {
                        ptr,
                        len: slot_size,
                    }));
                }
                payloads.push(SpscBatchPayload {
                    ptr: payload.ptr(),
                    len: payload.len(),
                });
            }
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
        } else if all_payloads_full_slot {
            payload_ptrs.len()
        } else {
            payloads.len()
        };
        let deadline = deadline(timeout);
        let result = if all_payloads_same {
            let payload = repeated_payload.unwrap_or(RepeatedPayload::new(0, 0));
            let source_addr = payload.ptr();
            let payload_size = payload.len();
            if count == 1 {
                let result = if payload_size == slot_size {
                    py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
                } else {
                    py.detach(|| {
                        self.put_from_ptr_loop(
                            source_addr,
                            payload_size,
                            slot_size,
                            block,
                            deadline,
                        )
                    })
                };
                result.map(|_| 1)
            } else {
                py.detach(|| {
                    self.put_many_repeated_loop(
                        source_addr,
                        payload_size,
                        slot_size,
                        count,
                        block,
                        deadline,
                    )
                })
            }
        } else if all_payloads_full_slot {
            let payload_ptrs_addr = payload_ptrs.as_ptr() as usize;
            py.detach(|| {
                self.put_many_full_slot_ptrs_loop(payload_ptrs_addr, count, block, deadline)
            })
        } else {
            let payloads_addr = payloads.as_ptr() as usize;
            py.detach(|| self.put_many_payloads_loop(payloads_addr, count, block, deadline))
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
        let slot_size = self.ring.slot_size();
        let payload_size = data.len();
        if payload_size > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size, slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }

        let source_addr = data.as_ptr() as usize;
        let deadline = deadline(timeout);
        if count == 1 {
            let result = if payload_size == slot_size {
                py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
            } else {
                py.detach(|| {
                    self.put_from_ptr_loop(source_addr, payload_size, slot_size, block, deadline)
                })
            };
            return result.map(|_| 1).map_err(|state| state.into_pyerr(py));
        }
        py.detach(|| {
            self.put_many_repeated_loop(
                source_addr,
                payload_size,
                slot_size,
                count,
                block,
                deadline,
            )
        })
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
        let payload_len = buffer.len_bytes();
        let slot_size = self.ring.slot_size();
        if payload_len > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_len, slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        if buffer.is_c_contiguous() {
            let source_addr = buffer.buf_ptr() as usize;
            if payload_len == slot_size {
                py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
                    .map_err(|state| state.into_pyerr(py))
            } else {
                py.detach(|| {
                    self.put_from_ptr_loop(source_addr, payload_len, slot_size, block, deadline)
                })
                .map_err(|state| state.into_pyerr(py))
            }
        } else {
            let data = buffer.to_vec(py)?;
            let source_addr = data.as_ptr() as usize;
            if payload_len == slot_size {
                py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
                    .map_err(|state| state.into_pyerr(py))
            } else {
                py.detach(|| {
                    self.put_from_ptr_loop(source_addr, payload_len, slot_size, block, deadline)
                })
                .map_err(|state| state.into_pyerr(py))
            }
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
        let slot_size = self.ring.slot_size();
        if payload_size > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size, slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        if max_messages == 1 {
            if buffer_len < payload_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, payload_size
                )));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let source_addr = buffer.buf_ptr() as usize;
            let deadline = deadline(timeout);
            let result = if payload_size == slot_size {
                py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
            } else {
                py.detach(|| {
                    self.put_from_ptr_loop(source_addr, payload_size, slot_size, block, deadline)
                })
            };
            return result.map(|_| 1).map_err(|state| state.into_pyerr(py));
        }
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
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
            self.put_many_from_loop(
                source_addr,
                payload_size,
                slot_size,
                max_messages,
                block,
                deadline,
            )
        })
        .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (data, payload_size, max_messages, block = true, timeout = None))]
    pub fn put_many_from_bytes(
        &self,
        py: Python<'_>,
        data: &[u8],
        payload_size: usize,
        max_messages: usize,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<usize> {
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let slot_size = self.ring.slot_size();
        if payload_size > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size, slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let data_len = data.len();
        if max_messages == 1 {
            if data_len < payload_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    data_len, payload_size
                )));
            }

            let source_addr = data.as_ptr() as usize;
            let deadline = deadline(timeout);
            let result = if payload_size == slot_size {
                py.detach(|| self.put_full_slot_from_ptr_loop(source_addr, block, deadline))
            } else {
                py.detach(|| {
                    self.put_from_ptr_loop(source_addr, payload_size, slot_size, block, deadline)
                })
            };
            return result.map(|_| 1).map_err(|state| state.into_pyerr(py));
        }
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
        if data_len < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                data_len, required_len
            )));
        }

        let source_addr = data.as_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| {
            self.put_many_from_loop(
                source_addr,
                payload_size,
                slot_size,
                max_messages,
                block,
                deadline,
            )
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
            .detach(|| self.get_claim_loop(block, deadline))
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
                .detach(|| self.get_claim_loop(block, deadline))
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
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        let target_stride = self.ring.slot_size();
        if max_messages == 1 {
            if buffer_len < target_stride {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, target_stride
                )));
            }
            if buffer.readonly() {
                return Err(value_error("buffer must be writable"));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let deadline = deadline(timeout);
            let target_addr = buffer.buf_ptr() as usize;
            let length = py
                .detach(|| self.get_into_ptr_loop(target_addr, target_stride, block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            return Ok(vec![length]);
        }
        let required_len = target_stride
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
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

        let deadline = deadline(timeout);
        let target_addr = buffer.buf_ptr() as usize;
        let mut lengths = Vec::with_capacity(max_messages);
        let lengths_addr = lengths.as_mut_ptr() as usize;
        let copied = py
            .detach(|| {
                self.get_many_into_lengths_loop(
                    target_addr,
                    lengths_addr,
                    target_stride,
                    max_messages,
                    block,
                    deadline,
                )
            })
            .map_err(|state| state.into_pyerr(py))?;
        unsafe {
            lengths.set_len(copied);
        }
        Ok(lengths)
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
        let target_stride = self.ring.slot_size();
        if max_messages == 1 {
            if buffer_len < target_stride {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, target_stride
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

            let deadline = deadline(timeout);
            let target_addr = buffer.buf_ptr() as usize;
            let lengths_addr = lengths.buf_addr();
            let length = py
                .detach(|| self.get_into_ptr_loop(target_addr, target_stride, block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            unsafe {
                std::ptr::write_unaligned(lengths_addr as *mut u64, length as u64);
            }
            return Ok(1);
        }
        let required_len = target_stride
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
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

        let deadline = deadline(timeout);
        let target_addr = buffer.buf_ptr() as usize;
        let lengths_addr = lengths.buf_addr();
        py.detach(|| {
            self.get_many_into_u64_lengths_loop(
                target_addr,
                lengths_addr,
                target_stride,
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
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        let target_stride = self.ring.slot_size();
        if max_messages == 1 {
            if buffer_len < target_stride {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, target_stride
                )));
            }
            if buffer.readonly() {
                return Err(value_error("buffer must be writable"));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let deadline = deadline(timeout);
            let target_addr = buffer.buf_ptr() as usize;
            return py
                .detach(|| self.get_into_ptr_loop(target_addr, target_stride, block, deadline))
                .map(|_| 1)
                .map_err(|state| state.into_pyerr(py));
        }
        let required_len = target_stride
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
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

        let deadline = deadline(timeout);
        let target_addr = buffer.buf_ptr() as usize;
        py.detach(|| {
            self.get_many_full_stride_into_count_loop(
                target_addr,
                target_stride,
                max_messages,
                block,
                deadline,
            )
        })
        .map_err(|state| state.into_pyerr(py))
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
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let slot_size = self.ring.slot_size();
        if payload_size > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size, slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        if max_messages == 1 {
            if buffer_len < payload_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, payload_size
                )));
            }
            if buffer.readonly() {
                return Err(value_error("buffer must be writable"));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let deadline = deadline(timeout);
            let target_addr = buffer.buf_ptr() as usize;
            if use_full_slot_copy_path(payload_size, slot_size) {
                return py
                    .detach(|| {
                        self.get_fixed_into_ptr_unchecked_loop(
                            target_addr,
                            payload_size,
                            slot_size,
                            block,
                            deadline,
                        )
                    })
                    .map(|_| 1)
                    .map_err(|state| state.into_pyerr(py));
            }
            return py
                .detach(|| self.get_into_ptr_loop(target_addr, payload_size, block, deadline))
                .map(|_| 1)
                .map_err(|state| state.into_pyerr(py));
        }
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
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

        let deadline = deadline(timeout);
        let target_addr = buffer.buf_ptr() as usize;
        if use_full_slot_copy_path(payload_size, slot_size) {
            return py
                .detach(|| {
                    self.get_many_full_stride_into_count_loop(
                        target_addr,
                        slot_size,
                        max_messages,
                        block,
                        deadline,
                    )
                })
                .map_err(|state| state.into_pyerr(py));
        }
        py.detach(|| {
            self.get_many_into_count_loop(target_addr, payload_size, max_messages, block, deadline)
        })
        .map_err(|state| state.into_pyerr(py))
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
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        let slot_size = self.ring.slot_size();
        if payload_size > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size, slot_size
            )));
        }
        let full_slot_records = use_full_slot_copy_path(payload_size, slot_size);
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        if max_messages == 1 {
            if buffer_len < payload_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, payload_size
                )));
            }
            if buffer.readonly() {
                return Err(value_error("buffer must be writable"));
            }
            if !buffer.is_c_contiguous() {
                return Err(value_error("buffer must be C-contiguous"));
            }

            let deadline = deadline(timeout);
            let target_addr = buffer.buf_ptr() as usize;
            return py
                .detach(|| {
                    self.get_fixed_into_ptr_unchecked_loop(
                        target_addr,
                        payload_size,
                        slot_size,
                        block,
                        deadline,
                    )
                })
                .map(|_| 1)
                .map_err(|state| state.into_pyerr(py));
        }
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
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

        let deadline = deadline(timeout);
        let target_addr = buffer.buf_ptr() as usize;
        if full_slot_records {
            return py
                .detach(|| {
                    self.get_many_fixed_full_slots_into_count_unchecked_loop(
                        target_addr,
                        slot_size,
                        max_messages,
                        block,
                        deadline,
                    )
                })
                .map_err(|state| state.into_pyerr(py));
        }
        py.detach(|| {
            self.get_many_fixed_into_count_unchecked_loop(
                target_addr,
                payload_size,
                slot_size,
                max_messages,
                block,
                deadline,
            )
        })
        .map_err(|state| state.into_pyerr(py))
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
        let slot_size = self.ring.slot_size();
        if payload_size > slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size, slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let buffer_len = buffer.len_bytes();
        if max_messages == 1 {
            if buffer_len < payload_size {
                return Err(value_error(format!(
                    "buffer length {} is smaller than required {}",
                    buffer_len, payload_size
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
                .detach(|| {
                    self.get_fixed_into_ptr_unchecked_loop(
                        target_addr,
                        payload_size,
                        slot_size,
                        block,
                        deadline,
                    )
                })
                .map_err(|state| state.into_pyerr(py))?;
            unsafe {
                std::ptr::write_unaligned(lengths_addr as *mut u64, length as u64);
            }
            return Ok(1);
        }
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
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
                slot_size,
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
        let target_stride = self.ring.slot_size();
        if buffer_len < target_stride {
            return Err(value_error(format!(
                "buffer length {} is smaller than slot_size {}",
                buffer_len, target_stride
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
        let deadline = deadline(timeout);
        let target_addr = buffer.buf_ptr() as usize;
        py.detach(|| self.get_into_ptr_loop(target_addr, target_stride, block, deadline))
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

impl SpscQueue {
    fn get_into_ptr_loop(
        &self,
        target_addr: usize,
        target_stride: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut iteration: u32 = 0;
        let target = target_addr as *mut u8;
        loop {
            match unsafe { self.ring.try_get_into_ptr(target, target_stride) } {
                TryGetInto::Loaded(len) => return Ok(len),
                TryGetInto::PayloadTooLarge(len) => {
                    return Err(QueueState::PayloadTooLarge {
                        len,
                        payload_size: target_stride,
                    });
                }
                TryGetInto::Closed => return Err(QueueState::Closed),
                TryGetInto::Empty if !block => return Err(QueueState::Empty),
                TryGetInto::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }

    fn get_fixed_into_ptr_unchecked_loop(
        &self,
        target_addr: usize,
        payload_size: usize,
        slot_size: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut iteration: u32 = 0;
        let target = target_addr as *mut u8;
        if payload_size == slot_size {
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
        loop {
            match unsafe {
                self.ring
                    .try_get_fixed_into_ptr_unchecked(target, payload_size)
            } {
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

    fn put_from_ptr_loop(
        &self,
        source_addr: usize,
        payload_size: usize,
        slot_size: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<(), QueueState> {
        let mut iteration = 0;
        if payload_size == slot_size {
            return self.put_full_slot_from_ptr_loop(source_addr, block, deadline);
        }
        let source = source_addr as *const u8;
        loop {
            match unsafe { self.ring.try_put_from_ptr(source, payload_size) } {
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

    fn put_full_slot_from_ptr_loop(
        &self,
        source_addr: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<(), QueueState> {
        let mut iteration = 0;
        let source = source_addr as *const u8;
        loop {
            match unsafe { self.ring.try_put_full_slot_from_ptr(source) } {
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
        payload_size: usize,
        slot_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let full_slot_records = use_full_slot_copy_path(payload_size, slot_size);
        if full_slot_records {
            return self.put_many_full_slots_from_loop(
                source_addr,
                slot_size,
                max_messages,
                block,
                deadline,
            );
        }

        let mut source = source_addr as *const u8;
        let mut iteration: u32 = 0;
        let capacity = self.ring.capacity();
        let mut remaining = max_messages;
        if !block || max_messages < capacity {
            let result = unsafe {
                self.ring
                    .try_put_many_from_ptr_nonempty(source, payload_size, max_messages)
            };
            match result {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    source = unsafe { source.add(count * payload_size) };
                    if remaining == 0 {
                        return Ok(max_messages);
                    }
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {}
            }
        }
        let split_full_capacity_claims = block && max_messages >= capacity;
        let split_claim_size = if split_full_capacity_claims {
            (capacity / 2).max(1)
        } else {
            0
        };
        while remaining > 0 {
            let request = producer_request_size(remaining, capacity, split_claim_size);
            let result = unsafe {
                self.ring
                    .try_put_many_from_ptr_nonempty(source, payload_size, request)
            };
            match result {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    source = unsafe { source.add(count * payload_size) };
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

    fn put_many_full_slots_from_loop(
        &self,
        source_addr: usize,
        slot_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut source = source_addr as *const u8;
        let mut iteration: u32 = 0;
        let capacity = self.ring.capacity();
        let mut remaining = max_messages;
        if !block || max_messages < capacity {
            match unsafe {
                self.ring
                    .try_put_many_full_slots_from_ptr_nonempty(source, max_messages)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    source = unsafe { source.add(count * slot_size) };
                    if remaining == 0 {
                        return Ok(max_messages);
                    }
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {}
            }
        }
        let split_full_capacity_claims = block && max_messages >= capacity;
        let split_claim_size = if split_full_capacity_claims {
            (capacity / 2).max(1)
        } else {
            0
        };
        while remaining > 0 {
            let request = producer_request_size(remaining, capacity, split_claim_size);
            match unsafe {
                self.ring
                    .try_put_many_full_slots_from_ptr_nonempty(source, request)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    source = unsafe { source.add(count * slot_size) };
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

    fn put_many_payloads_loop(
        &self,
        payloads_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut payloads = payloads_addr as *const SpscBatchPayload;
        let mut iteration: u32 = 0;
        let capacity = self.ring.capacity();
        let mut remaining = max_messages;
        if !block || max_messages < capacity {
            match unsafe {
                self.ring
                    .try_put_many_from_payloads_nonempty(payloads, max_messages)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    payloads = unsafe { payloads.add(count) };
                    if remaining == 0 {
                        return Ok(max_messages);
                    }
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {}
            }
        }
        let split_full_capacity_claims = block && max_messages >= capacity;
        let split_claim_size = if split_full_capacity_claims {
            (capacity / 2).max(1)
        } else {
            0
        };
        while remaining > 0 {
            let request = producer_request_size(remaining, capacity, split_claim_size);
            match unsafe {
                self.ring
                    .try_put_many_from_payloads_nonempty(payloads, request)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    payloads = unsafe { payloads.add(count) };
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

    fn put_many_full_slot_ptrs_loop(
        &self,
        source_ptrs_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut source_ptrs = source_ptrs_addr as *const usize;
        let mut iteration: u32 = 0;
        let capacity = self.ring.capacity();
        let mut remaining = max_messages;
        if !block || max_messages < capacity {
            match unsafe {
                self.ring
                    .try_put_many_full_slots_from_ptr_array_nonempty(source_ptrs, max_messages)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    source_ptrs = unsafe { source_ptrs.add(count) };
                    if remaining == 0 {
                        return Ok(max_messages);
                    }
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {}
            }
        }
        let split_full_capacity_claims = block && max_messages >= capacity;
        let split_claim_size = if split_full_capacity_claims {
            (capacity / 2).max(1)
        } else {
            0
        };
        while remaining > 0 {
            let request = producer_request_size(remaining, capacity, split_claim_size);
            match unsafe {
                self.ring
                    .try_put_many_full_slots_from_ptr_array_nonempty(source_ptrs, request)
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
        payload_size: usize,
        slot_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let full_slot_records = use_full_slot_copy_path(payload_size, slot_size);
        if full_slot_records {
            return self.put_many_repeated_full_slots_loop(
                source_addr,
                max_messages,
                block,
                deadline,
            );
        }

        let mut iteration: u32 = 0;
        let source = source_addr as *const u8;
        let capacity = self.ring.capacity();
        let mut remaining = max_messages;
        if !block || max_messages < capacity {
            match unsafe {
                self.ring.try_put_many_repeated_from_ptr_nonempty(
                    source,
                    payload_size,
                    max_messages,
                )
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    if remaining == 0 {
                        return Ok(max_messages);
                    }
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {}
            }
        }
        let split_full_capacity_claims = block && max_messages >= capacity;
        let split_claim_size = if split_full_capacity_claims {
            (capacity / 2).max(1)
        } else {
            0
        };
        while remaining > 0 {
            let request = producer_request_size(remaining, capacity, split_claim_size);
            match unsafe {
                self.ring
                    .try_put_many_repeated_from_ptr_nonempty(source, payload_size, request)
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

    fn put_many_repeated_full_slots_loop(
        &self,
        source_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut iteration: u32 = 0;
        let source = source_addr as *const u8;
        let capacity = self.ring.capacity();
        let mut remaining = max_messages;
        if !block || max_messages < capacity {
            match unsafe {
                self.ring
                    .try_put_many_repeated_full_slots_from_ptr_nonempty(source, max_messages)
            } {
                TryPutMany::Stored(count) => {
                    debug_assert_ne!(count, 0);
                    remaining -= count;
                    if remaining == 0 {
                        return Ok(max_messages);
                    }
                }
                TryPutMany::Closed => return Err(QueueState::Closed),
                TryPutMany::Full if !block => return Err(QueueState::Full),
                TryPutMany::Full => {}
            }
        }
        let split_full_capacity_claims = block && max_messages >= capacity;
        let split_claim_size = if split_full_capacity_claims {
            (capacity / 2).max(1)
        } else {
            0
        };
        while remaining > 0 {
            let request = producer_request_size(remaining, capacity, split_claim_size);
            match unsafe {
                self.ring
                    .try_put_many_repeated_full_slots_from_ptr_nonempty(source, request)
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

    fn get_claim_loop(
        &self,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<SpscClaimedMessage<'_>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_get_claim() {
                SpscTryGetClaim::Loaded(data) => return Ok(data),
                SpscTryGetClaim::Closed => return Err(QueueState::Closed),
                SpscTryGetClaim::Empty if !block => return Err(QueueState::Empty),
                SpscTryGetClaim::Empty => {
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
    ) -> Result<SpscClaimedMessages<'_>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_get_many_claim_nonempty(max_messages) {
                SpscTryGetManyClaim::Loaded(data) => return Ok(data),
                SpscTryGetManyClaim::Closed => return Err(QueueState::Closed),
                SpscTryGetManyClaim::Empty if !block => return Err(QueueState::Empty),
                SpscTryGetManyClaim::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }

    fn get_many_into_count_loop(
        &self,
        target_addr: usize,
        target_stride: usize,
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
                    .try_get_many_into_ptr_nonempty(target, target_stride, remaining)
            } {
                TryGetMany::Loaded(loaded) => {
                    debug_assert_ne!(loaded, 0);
                    remaining -= loaded;
                    target = unsafe { target.add(loaded * target_stride) };
                    iteration = 0;
                }
                TryGetMany::PayloadTooLarge(_) if remaining < max_messages => {
                    return Ok(max_messages - remaining);
                }
                TryGetMany::PayloadTooLarge(len) => {
                    return Err(QueueState::PayloadTooLarge {
                        len,
                        payload_size: target_stride,
                    });
                }
                TryGetMany::Closed if remaining < max_messages => {
                    return Ok(max_messages - remaining);
                }
                TryGetMany::Closed => return Err(QueueState::Closed),
                TryGetMany::Empty if remaining < max_messages => {
                    return Ok(max_messages - remaining);
                }
                TryGetMany::Empty if !block => return Err(QueueState::Empty),
                TryGetMany::Empty => {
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

    fn get_many_into_lengths_loop(
        &self,
        target_addr: usize,
        lengths_addr: usize,
        target_stride: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut target = target_addr as *mut u8;
        let mut lengths = lengths_addr as *mut usize;
        let mut iteration: u32 = 0;
        let mut remaining = max_messages;
        while remaining > 0 {
            match unsafe {
                self.ring
                    .try_get_many_full_stride_into_ptr_with_lengths_nonempty(
                        target, lengths, remaining,
                    )
            } {
                TryGetManyFixedInto::Loaded(loaded) => {
                    debug_assert_ne!(loaded, 0);
                    remaining -= loaded;
                    target = unsafe { target.add(loaded * target_stride) };
                    lengths = unsafe { lengths.add(loaded) };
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
        target_stride: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut target = target_addr as *mut u8;
        let mut lengths = lengths_addr as *mut u64;
        let mut iteration: u32 = 0;
        let mut remaining = max_messages;
        while remaining > 0 {
            match unsafe {
                self.ring
                    .try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty(
                        target, lengths, remaining,
                    )
            } {
                TryGetManyFixedInto::Loaded(loaded) => {
                    debug_assert_ne!(loaded, 0);
                    remaining -= loaded;
                    target = unsafe { target.add(loaded * target_stride) };
                    lengths = unsafe { lengths.add(loaded) };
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

    fn get_many_full_stride_into_count_loop(
        &self,
        target_addr: usize,
        target_stride: usize,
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
                    .try_get_many_full_stride_into_ptr_nonempty(target, remaining)
            } {
                TryGetManyFixedInto::Loaded(loaded) => {
                    debug_assert_ne!(loaded, 0);
                    remaining -= loaded;
                    target = unsafe { target.add(loaded * target_stride) };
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

    fn get_many_fixed_into_count_unchecked_loop(
        &self,
        target_addr: usize,
        payload_size: usize,
        slot_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let full_slot_records = use_full_slot_copy_path(payload_size, slot_size);
        if full_slot_records {
            return self.get_many_fixed_full_slots_into_count_unchecked_loop(
                target_addr,
                slot_size,
                max_messages,
                block,
                deadline,
            );
        }

        let mut target = target_addr as *mut u8;
        let mut iteration: u32 = 0;
        let mut remaining = max_messages;
        while remaining > 0 {
            match unsafe {
                self.ring.try_get_many_fixed_into_ptr_unchecked_nonempty(
                    target,
                    payload_size,
                    remaining,
                )
            } {
                TryGetManyFixedInto::Loaded(loaded) => {
                    debug_assert_ne!(loaded, 0);
                    remaining -= loaded;
                    target = unsafe { target.add(loaded * payload_size) };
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

    fn get_many_fixed_full_slots_into_count_unchecked_loop(
        &self,
        target_addr: usize,
        slot_size: usize,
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
                    target = unsafe { target.add(loaded * slot_size) };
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

    fn get_many_fixed_into_lengths_unchecked_loop(
        &self,
        target_addr: usize,
        lengths_addr: usize,
        payload_size: usize,
        slot_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let copied = self.get_many_fixed_into_count_unchecked_loop(
            target_addr,
            payload_size,
            slot_size,
            max_messages,
            block,
            deadline,
        )?;
        unsafe {
            fill_repeated_u64_lengths(lengths_addr, payload_size, copied);
        }
        Ok(copied)
    }
}

enum QueueState {
    Empty,
    Full,
    Closed,
    PayloadTooLarge { len: usize, payload_size: usize },
}

impl QueueState {
    fn into_pyerr(self, py: Python<'_>) -> PyErr {
        match self {
            QueueState::Empty => queue_empty(py),
            QueueState::Full => queue_full(py),
            QueueState::Closed => runtime_error("queue is closed"),
            QueueState::PayloadTooLarge { len, payload_size } => value_error(format!(
                "payload length {} exceeds packed payload_size {}",
                len, payload_size
            )),
        }
    }
}
