use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use crate::fixed_spsc_ring::{
    FixedSpscClaimedRecord, FixedSpscClaimedRecords, FixedSpscRing, FixedSpscTryGetClaim,
    FixedSpscTryGetManyClaim,
};
use crate::ring::{deadline, wait_once, TryGetMany, TryPut, TryPutMany};
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple, PyType};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct FixedSpscQueue {
    ring: Arc<FixedSpscRing>,
}

fn sequence_capacity_hint(messages: &Bound<'_, PyAny>) -> usize {
    if let Ok(list) = messages.cast::<PyList>() {
        return list.len();
    }
    if let Ok(tuple) = messages.cast::<PyTuple>() {
        return tuple.len();
    }
    0
}

fn producer_request_size(
    remaining: usize,
    capacity: usize,
    split_full_capacity_claims: bool,
) -> usize {
    if split_full_capacity_claims && remaining >= capacity {
        (capacity / 2).max(1).min(remaining)
    } else {
        remaining
    }
}

#[cfg(test)]
mod tests {
    use super::producer_request_size;

    #[test]
    fn producer_request_size_preserves_nonblocking_full_capacity_batches() {
        assert_eq!(producer_request_size(8, 8, false), 8);
        assert_eq!(producer_request_size(16, 8, false), 16);
    }

    #[test]
    fn producer_request_size_preserves_partial_blocking_batches() {
        assert_eq!(producer_request_size(4, 8, true), 4);
        assert_eq!(producer_request_size(7, 8, true), 7);
    }

    #[test]
    fn producer_request_size_halves_full_blocking_batches() {
        assert_eq!(producer_request_size(8, 8, true), 4);
        assert_eq!(producer_request_size(16, 8, true), 4);
    }

    #[test]
    fn producer_request_size_keeps_capacity_one_at_one() {
        assert_eq!(producer_request_size(1, 1, true), 1);
    }
}

#[pymethods]
impl FixedSpscQueue {
    #[new]
    #[pyo3(signature = (capacity = 4096, record_size = 64))]
    pub fn new(capacity: usize, record_size: usize) -> PyResult<Self> {
        let ring = FixedSpscRing::create(capacity, record_size).map_err(runtime_error)?;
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
        let queue_type = module.getattr("FixedSpscQueue")?;
        let rebuild = queue_type.getattr("_from_descriptor")?.unbind();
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

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put(
        &self,
        py: Python<'_>,
        data: &[u8],
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        self.validate_record_size(data.len())?;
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
        let capacity_hint = sequence_capacity_hint(messages);
        let mut first_owner: Option<Py<PyBytes>> = None;
        let mut owners: Vec<Py<PyBytes>> = Vec::new();
        let mut payload_ptrs: Vec<usize> = Vec::new();
        let mut repeated_payload_ptr: Option<usize> = None;
        let mut repeated_count = 0;
        let mut all_payloads_same = true;
        for item in messages.try_iter()? {
            let item = item?;
            let bytes = item.cast::<PyBytes>()?;
            let data = bytes.as_bytes();
            self.validate_record_size(data.len())?;
            let payload_ptr = data.as_ptr() as usize;
            if all_payloads_same {
                if let Some(first_payload_ptr) = repeated_payload_ptr {
                    if payload_ptr == first_payload_ptr {
                        repeated_count += 1;
                        continue;
                    }
                    all_payloads_same = false;
                    payload_ptrs.reserve(capacity_hint.max(repeated_count + 1));
                    owners.reserve(capacity_hint.max(repeated_count + 1));
                    payload_ptrs.resize(repeated_count, first_payload_ptr);
                    if let Some(owner) = first_owner.take() {
                        owners.push(owner);
                    }
                } else {
                    repeated_payload_ptr = Some(payload_ptr);
                    repeated_count = 1;
                    first_owner = Some(bytes.clone().unbind());
                    continue;
                }
            }
            payload_ptrs.push(payload_ptr);
            owners.push(bytes.clone().unbind());
        }
        let count = if all_payloads_same {
            repeated_count
        } else {
            payload_ptrs.len()
        };
        let deadline = deadline(timeout);
        let result = if all_payloads_same {
            let source_addr = repeated_payload_ptr.unwrap_or(0);
            py.detach(|| self.put_many_repeated_loop(source_addr, count, block, deadline))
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
        self.validate_record_size(data.len())?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }

        let source_addr = data.as_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| self.put_many_repeated_loop(source_addr, count, block, deadline))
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
        self.validate_record_size(payload_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let required_len = self.required_len(max_messages)?;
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
        py.detach(|| self.put_many_from_loop(source_addr, max_messages, block, deadline))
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
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let required_len = self.required_len(max_messages)?;
        if data.len() < required_len {
            return Err(value_error(format!(
                "buffer length {} is smaller than required {}",
                data.len(),
                required_len
            )));
        }

        let source_addr = data.as_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| self.put_many_from_loop(source_addr, max_messages, block, deadline))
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
        let claim = py
            .detach(|| self.get_many_claim_loop(max_messages, block, deadline))
            .map_err(|state| state.into_pyerr(py))?;
        let mut out = Vec::with_capacity(claim.len());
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
        let count = self.get_many_into_count(py, buffer, max_messages, block, timeout)?;
        Ok(vec![self.ring.record_size(); count])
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
        self.get_many_fixed_into_count_unchecked(
            py,
            buffer,
            self.ring.record_size(),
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
        self.get_many_fixed_into_count_unchecked(
            py,
            buffer,
            payload_size,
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
        if max_messages == 0 {
            return Err(value_error("max_messages must be greater than 0"));
        }
        self.validate_record_size(payload_size)?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let buffer = PyBuffer::<u8>::get(buffer)?;
        let required_len = self.required_len(max_messages)?;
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

        let target_addr = buffer.buf_ptr() as usize;
        let deadline = deadline(timeout);
        py.detach(|| self.get_many_into_count_loop(target_addr, max_messages, block, deadline))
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

impl FixedSpscQueue {
    fn validate_record_size(&self, len: usize) -> PyResult<()> {
        let record_size = self.ring.record_size();
        if len != record_size {
            return Err(value_error(format!(
                "payload length {} must equal record_size {}",
                len, record_size
            )));
        }
        Ok(())
    }

    fn required_len(&self, max_messages: usize) -> PyResult<usize> {
        self.ring
            .record_size()
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))
    }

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

    fn put_many_from_loop(
        &self,
        source_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        let record_size = self.ring.record_size();
        let capacity = self.ring.capacity();
        let split_full_capacity_claims = block && capacity > 0 && max_messages >= capacity;
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, capacity, split_full_capacity_claims);
            let source = (source_addr + written * record_size) as *const u8;
            match unsafe { self.ring.try_put_many_from_ptr(source, request) } {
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

    fn put_many_ptr_array_loop(
        &self,
        source_ptrs_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        let capacity = self.ring.capacity();
        let split_full_capacity_claims = block && capacity > 0 && max_messages >= capacity;
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, capacity, split_full_capacity_claims);
            let source_ptrs = (source_ptrs_addr + written * size_of::<usize>()) as *const usize;
            match unsafe { self.ring.try_put_many_from_ptr_array(source_ptrs, request) } {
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
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        let source = source_addr as *const u8;
        let capacity = self.ring.capacity();
        let split_full_capacity_claims = block && capacity > 0 && max_messages >= capacity;
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, capacity, split_full_capacity_claims);
            match unsafe { self.ring.try_put_many_repeated_from_ptr(source, request) } {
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

    fn get_claim_loop(
        &self,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<FixedSpscClaimedRecord<'_>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_claim_get() {
                FixedSpscTryGetClaim::Loaded(claim) => return Ok(claim),
                FixedSpscTryGetClaim::Closed => return Err(QueueState::Closed),
                FixedSpscTryGetClaim::Empty if !block => return Err(QueueState::Empty),
                FixedSpscTryGetClaim::Empty => {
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
    ) -> Result<FixedSpscClaimedRecords<'_>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_claim_get_many(max_messages) {
                FixedSpscTryGetManyClaim::Loaded(claim) => return Ok(claim),
                FixedSpscTryGetManyClaim::Closed => return Err(QueueState::Closed),
                FixedSpscTryGetManyClaim::Empty if !block => return Err(QueueState::Empty),
                FixedSpscTryGetManyClaim::Empty => {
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
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut count = 0;
        let mut iteration: u32 = 0;
        let record_size = self.ring.record_size();
        while count < max_messages {
            let target = (target_addr + count * record_size) as *mut u8;
            match unsafe {
                self.ring
                    .try_get_many_into_ptr(target, max_messages - count)
            } {
                TryGetMany::Loaded(0) => return Ok(count),
                TryGetMany::Loaded(loaded) => {
                    count += loaded;
                    iteration = 0;
                }
                TryGetMany::PayloadTooLarge(_) if count > 0 => return Ok(count),
                TryGetMany::PayloadTooLarge(_) => unreachable!("fixed record size is validated"),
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
