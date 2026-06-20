use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use crate::repeated_payload::{repeated_bytes_batch, RepeatedPayload};
use crate::ring::{
    deadline, wait_once, ClaimedMessage, ClaimedMessages, ClaimedSlot, SharedBatchPayload,
    SharedRing, TryGet, TryGetClaim, TryGetMany, TryGetManyClaim, TryPut, TryPutClaim, TryPutMany,
};
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple, PyType};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct Queue {
    ring: Arc<SharedRing>,
    producer_claim_limit: usize,
    producer_claim_limit_auto: bool,
}

const DEFAULT_PRODUCER_CLAIM_LIMIT: usize = 64;

fn sequence_capacity_hint(messages: &Bound<'_, PyAny>) -> usize {
    if let Ok(list) = messages.cast::<PyList>() {
        return list.len();
    }
    if let Ok(tuple) = messages.cast::<PyTuple>() {
        return tuple.len();
    }
    0
}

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

fn producer_request_size(remaining: usize, block: bool, producer_claim_limit: usize) -> usize {
    if block {
        remaining.min(producer_claim_limit)
    } else {
        remaining
    }
}

#[cfg(test)]
mod tests {
    use super::{
        normalize_producer_claim_limit_value, optional_producer_claim_limit, producer_request_size,
        DEFAULT_PRODUCER_CLAIM_LIMIT,
    };

    #[test]
    fn producer_request_size_preserves_default_blocking_batches() {
        assert_eq!(producer_request_size(128, true, usize::MAX), 128);
        assert_eq!(producer_request_size(4096, true, usize::MAX), 4096);
    }

    #[test]
    fn producer_request_size_caps_blocking_batches_with_limit() {
        assert_eq!(producer_request_size(1, true, 48), 1);
        assert_eq!(producer_request_size(48, true, 48), 48);
        assert_eq!(producer_request_size(128, true, 48), 48);
        assert_eq!(producer_request_size(4096, true, 48), 48);
    }

    #[test]
    fn producer_request_size_preserves_nonblocking_batches() {
        assert_eq!(producer_request_size(128, false, 48), 128);
        assert_eq!(producer_request_size(4096, false, 48), 4096);
    }

    #[test]
    fn default_producer_claim_limit_uses_auto_cap() {
        let (limit, is_auto) = normalize_producer_claim_limit_value(None).unwrap();

        assert_eq!(limit, DEFAULT_PRODUCER_CLAIM_LIMIT);
        assert!(is_auto);
        assert_eq!(
            producer_request_size(128, true, limit),
            DEFAULT_PRODUCER_CLAIM_LIMIT
        );
    }

    #[test]
    fn explicit_producer_claim_limit_is_preserved() {
        let (limit, is_auto) = normalize_producer_claim_limit_value(Some(48)).unwrap();

        assert_eq!(limit, 48);
        assert!(!is_auto);
        assert_eq!(optional_producer_claim_limit(limit, is_auto), Some(48));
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
}

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096, producer_claim_limit = None))]
    pub fn new(
        capacity: usize,
        slot_size: usize,
        producer_claim_limit: Option<usize>,
    ) -> PyResult<Self> {
        let ring = SharedRing::create(capacity, slot_size).map_err(runtime_error)?;
        let (producer_claim_limit, producer_claim_limit_auto) =
            normalize_producer_claim_limit(producer_claim_limit)?;
        Ok(Self {
            ring: Arc::new(ring),
            producer_claim_limit,
            producer_claim_limit_auto,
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
        let ring = SharedRing::open(&name, capacity, slot_size).map_err(runtime_error)?;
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
        let queue_type = module.getattr("Queue")?;
        let rebuild = queue_type.getattr("_from_descriptor")?.unbind();
        let (name, capacity, slot_size) = self.ring.descriptor();
        Ok((
            rebuild,
            (
                name.to_string(),
                capacity,
                slot_size,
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
        if data.len() > self.ring.slot_size() {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                data.len(),
                self.ring.slot_size()
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        py.detach(|| self.put_loop(data, block, deadline))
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
        if let Some(batch) = repeated_bytes_batch(messages, self.ring.slot_size())? {
            let deadline = deadline(timeout);
            let result = py.detach(|| {
                self.put_many_repeated_loop(
                    batch.payload.ptr(),
                    batch.payload.len(),
                    batch.count,
                    block,
                    deadline,
                )
            });
            drop(batch.owner);
            return result.map_err(|state: QueueState| state.into_pyerr(py));
        }
        let capacity_hint = sequence_capacity_hint(messages);
        let mut first_owner: Option<Py<PyBytes>> = None;
        let mut owners: Vec<Py<PyBytes>> = Vec::new();
        let mut payloads: Vec<SharedBatchPayload> = Vec::new();
        let mut repeated_payload: Option<RepeatedPayload> = None;
        let mut repeated_count = 0;
        let mut all_payloads_same = true;
        for item in messages.try_iter()? {
            let item = item?;
            let bytes = item.cast::<PyBytes>()?;
            let data = bytes.as_bytes();
            if data.len() > self.ring.slot_size() {
                return Err(value_error(format!(
                    "payload length {} exceeds slot_size {}",
                    data.len(),
                    self.ring.slot_size()
                )));
            }
            let payload = RepeatedPayload::new(data.as_ptr() as usize, data.len());
            if all_payloads_same {
                if let Some(first_payload) = repeated_payload {
                    if first_payload.matches(payload.ptr(), payload.len()) {
                        repeated_count += 1;
                        continue;
                    }
                    all_payloads_same = false;
                    payloads.reserve(capacity_hint.max(repeated_count + 1));
                    owners.reserve(capacity_hint.max(repeated_count + 1));
                    payloads.resize(
                        repeated_count,
                        SharedBatchPayload {
                            ptr: first_payload.ptr(),
                            len: first_payload.len(),
                        },
                    );
                    if let Some(owner) = first_owner.take() {
                        owners.push(owner);
                    }
                } else {
                    repeated_payload = Some(payload);
                    repeated_count = 1;
                    first_owner = Some(bytes.clone().unbind());
                    continue;
                }
            }
            payloads.push(SharedBatchPayload {
                ptr: payload.ptr(),
                len: payload.len(),
            });
            owners.push(bytes.clone().unbind());
        }
        let count = if all_payloads_same {
            repeated_count
        } else {
            payloads.len()
        };
        let deadline = deadline(timeout);
        let result = if all_payloads_same {
            let payload = repeated_payload.unwrap_or(RepeatedPayload::new(0, 0));
            py.detach(|| {
                self.put_many_repeated_loop(payload.ptr(), payload.len(), count, block, deadline)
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
        if data.len() > self.ring.slot_size() {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                data.len(),
                self.ring.slot_size()
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }

        let source_addr = data.as_ptr() as usize;
        let payload_size = data.len();
        let deadline = deadline(timeout);
        py.detach(|| self.put_many_repeated_loop(source_addr, payload_size, count, block, deadline))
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
        if payload_len > self.ring.slot_size() {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_len,
                self.ring.slot_size()
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        if buffer.is_c_contiguous() {
            let source = buffer.buf_ptr() as *const u8;
            let mut claim = py
                .detach(|| self.put_claim_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            if payload_len > 0 {
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        source,
                        claim.as_mut_slice().as_mut_ptr(),
                        payload_len,
                    );
                }
            }
            claim.publish(payload_len);
            return Ok(());
        }

        let data = buffer.to_vec(py)?;
        py.detach(|| self.put_loop(&data, block, deadline))
            .map_err(|state| state.into_pyerr(py))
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
        if payload_size > self.ring.slot_size() {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size,
                self.ring.slot_size()
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
        if buffer.len_bytes() < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer.len_bytes(),
                required_len
            )));
        }
        if !buffer.is_c_contiguous() {
            return Err(value_error("buffer must be C-contiguous"));
        }

        let source_addr = buffer.buf_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| {
            self.put_many_from_loop(source_addr, payload_size, max_messages, block, deadline)
        })
        .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn get(&self, py: Python<'_>, block: bool, timeout: Option<f64>) -> PyResult<Py<PyBytes>> {
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        if self.ring.capacity() == 1 {
            let data = py
                .detach(|| self.get_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            return Ok(PyBytes::new(py, &data).unbind());
        }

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
        let mut out = Vec::with_capacity(max_messages);
        if self.ring.capacity() == 1 {
            let data = py
                .detach(|| self.get_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            out.push(PyBytes::new(py, &data).unbind());
            return Ok(out);
        }

        let claim = py
            .detach(|| self.get_many_claim_loop(max_messages, block, deadline))
            .map_err(|state| state.into_pyerr(py))?;
        out.reserve(claim.len().saturating_sub(out.len()));
        for index in 0..claim.len() {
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
        let required_len = self
            .ring
            .slot_size()
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
        if buffer.len_bytes() < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer.len_bytes(),
                required_len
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
        if self.ring.capacity() == 1 {
            let data = py
                .detach(|| self.get_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            if !data.is_empty() {
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        data.as_ptr(),
                        target_addr as *mut u8,
                        data.len(),
                    );
                }
            }
            return Ok(vec![data.len()]);
        }

        let mut lengths = Vec::with_capacity(max_messages);
        let lengths_addr = lengths.as_mut_ptr() as usize;
        let copied = py
            .detach(|| {
                self.get_many_into_lengths_loop(
                    target_addr,
                    lengths_addr,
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
        let required_len = self
            .ring
            .slot_size()
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
        if buffer.len_bytes() < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer.len_bytes(),
                required_len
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
            self.get_many_into_count_loop(
                target_addr,
                self.ring.slot_size(),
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
        if payload_size > self.ring.slot_size() {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size,
                self.ring.slot_size()
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
        if buffer.len_bytes() < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer.len_bytes(),
                required_len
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
        if payload_size > self.ring.slot_size() {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                payload_size,
                self.ring.slot_size()
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let required_len = payload_size
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))?;
        if buffer.len_bytes() < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                buffer.len_bytes(),
                required_len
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
            self.get_many_fixed_into_count_unchecked_loop(
                target_addr,
                payload_size,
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
        if buffer.len_bytes() < self.ring.slot_size() {
            return Err(value_error(format!(
                "buffer length {} is smaller than slot_size {}",
                buffer.len_bytes(),
                self.ring.slot_size()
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
        if self.ring.capacity() == 1 {
            let data = py
                .detach(|| self.get_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            if !data.is_empty() {
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        data.as_ptr(),
                        buffer.buf_ptr() as *mut u8,
                        data.len(),
                    );
                }
            }
            return Ok(data.len());
        }

        let claim = py
            .detach(|| self.get_claim_loop(block, deadline))
            .map_err(|state| state.into_pyerr(py))?;
        let data = claim.as_slice();
        let len = data.len();
        if len > 0 {
            unsafe {
                std::ptr::copy_nonoverlapping(data.as_ptr(), buffer.buf_ptr() as *mut u8, len);
            }
        }
        drop(claim);
        Ok(len)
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

impl Queue {
    fn put_loop(
        &self,
        data: &[u8],
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<(), QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_put(data) {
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

    fn put_claim_loop(
        &self,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<ClaimedSlot<'_>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_claim_put() {
                TryPutClaim::Claimed(claim) => return Ok(claim),
                TryPutClaim::Closed => return Err(QueueState::Closed),
                TryPutClaim::Full if !block => return Err(QueueState::Full),
                TryPutClaim::Full => {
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
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, block, self.producer_claim_limit);
            let source = (source_addr + written * payload_size) as *const u8;
            match unsafe {
                self.ring
                    .try_put_many_from_ptr(source, payload_size, request)
            } {
                TryPutMany::Stored(0) => return Ok(written),
                TryPutMany::Stored(count) => {
                    written += count;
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
        Ok(written)
    }

    fn put_many_payloads_loop(
        &self,
        payloads_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, block, self.producer_claim_limit);
            let payloads = (payloads_addr + written * size_of::<SharedBatchPayload>())
                as *const SharedBatchPayload;
            match unsafe { self.ring.try_put_many_from_payloads(payloads, request) } {
                TryPutMany::Stored(0) => return Ok(written),
                TryPutMany::Stored(count) => {
                    written += count;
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
        Ok(written)
    }

    fn put_many_repeated_loop(
        &self,
        source_addr: usize,
        payload_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        let source = source_addr as *const u8;
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, block, self.producer_claim_limit);
            match unsafe {
                self.ring
                    .try_put_many_repeated_from_ptr(source, payload_size, request)
            } {
                TryPutMany::Stored(0) => return Ok(written),
                TryPutMany::Stored(count) => {
                    written += count;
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
        Ok(written)
    }

    fn get_loop(&self, block: bool, deadline: Option<Instant>) -> Result<Vec<u8>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_get() {
                TryGet::Loaded(data) => return Ok(data),
                TryGet::Closed => return Err(QueueState::Closed),
                TryGet::Empty if !block => return Err(QueueState::Empty),
                TryGet::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }

    fn get_many_into_lengths_loop(
        &self,
        target_addr: usize,
        lengths_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut count = 0;
        let mut iteration: u32 = 0;
        let target_stride = self.ring.slot_size();
        while count < max_messages {
            let target = (target_addr + count * target_stride) as *mut u8;
            let lengths = (lengths_addr + count * size_of::<usize>()) as *mut usize;
            match unsafe {
                self.ring.try_get_many_into_ptr_with_lengths(
                    target,
                    target_stride,
                    lengths,
                    max_messages - count,
                )
            } {
                TryGetMany::Loaded(0) => return Ok(count),
                TryGetMany::Loaded(loaded) => {
                    count += loaded;
                    iteration = 0;
                }
                TryGetMany::PayloadTooLarge(_) if count > 0 => return Ok(count),
                TryGetMany::PayloadTooLarge(len) => {
                    return Err(QueueState::PayloadTooLarge {
                        len,
                        payload_size: target_stride,
                    });
                }
                TryGetMany::Closed if count > 0 => return Ok(count),
                TryGetMany::Closed => return Err(QueueState::Closed),
                TryGetMany::Empty if count > 0 => return Ok(count),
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
        Ok(count)
    }

    fn get_many_into_count_loop(
        &self,
        target_addr: usize,
        target_stride: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut count = 0;
        let mut iteration: u32 = 0;
        while count < max_messages {
            let target = (target_addr + count * target_stride) as *mut u8;
            match unsafe {
                self.ring
                    .try_get_many_into_ptr(target, target_stride, max_messages - count)
            } {
                TryGetMany::Loaded(0) => return Ok(count),
                TryGetMany::Loaded(loaded) => {
                    count += loaded;
                    iteration = 0;
                }
                TryGetMany::PayloadTooLarge(_) if count > 0 => return Ok(count),
                TryGetMany::PayloadTooLarge(len) => {
                    return Err(QueueState::PayloadTooLarge {
                        len,
                        payload_size: target_stride,
                    });
                }
                TryGetMany::Closed if count > 0 => return Ok(count),
                TryGetMany::Closed => return Err(QueueState::Closed),
                TryGetMany::Empty if count > 0 => return Ok(count),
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
        Ok(count)
    }

    fn get_many_fixed_into_count_unchecked_loop(
        &self,
        target_addr: usize,
        payload_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut count = 0;
        let mut iteration: u32 = 0;
        while count < max_messages {
            let target = (target_addr + count * payload_size) as *mut u8;
            match unsafe {
                self.ring.try_get_many_fixed_into_ptr_unchecked(
                    target,
                    payload_size,
                    max_messages - count,
                )
            } {
                TryGetMany::Loaded(0) => return Ok(count),
                TryGetMany::Loaded(loaded) => {
                    count += loaded;
                    iteration = 0;
                }
                TryGetMany::PayloadTooLarge(_) if count > 0 => return Ok(count),
                TryGetMany::PayloadTooLarge(len) => {
                    return Err(QueueState::PayloadTooLarge { len, payload_size });
                }
                TryGetMany::Closed if count > 0 => return Ok(count),
                TryGetMany::Closed => return Err(QueueState::Closed),
                TryGetMany::Empty if count > 0 => return Ok(count),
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
        Ok(count)
    }

    fn get_claim_loop(
        &self,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<ClaimedMessage<'_>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_get_claim() {
                TryGetClaim::Loaded(data) => return Ok(data),
                TryGetClaim::Closed => return Err(QueueState::Closed),
                TryGetClaim::Empty if !block => return Err(QueueState::Empty),
                TryGetClaim::Empty => {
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
    ) -> Result<ClaimedMessages<'_>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_get_many_claim(max_messages) {
                TryGetManyClaim::Loaded(data) => return Ok(data),
                TryGetManyClaim::Closed => return Err(QueueState::Closed),
                TryGetManyClaim::Empty if !block => return Err(QueueState::Empty),
                TryGetManyClaim::Empty => {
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
