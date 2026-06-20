use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use crate::ring::{
    deadline, wait_once, FixedClaimedMessage, FixedClaimedMessages, SharedRing, TryGetFixedClaim,
    TryGetMany, TryGetManyFixedClaim, TryPut, TryPutMany,
};
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple, PyType};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct FixedQueue {
    ring: Arc<SharedRing>,
    producer_claim_limit: usize,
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

fn normalize_producer_claim_limit(producer_claim_limit: Option<usize>) -> PyResult<usize> {
    match producer_claim_limit {
        Some(0) => Err(value_error("producer_claim_limit must be greater than 0")),
        Some(limit) => Ok(limit),
        None => Ok(usize::MAX),
    }
}

fn optional_producer_claim_limit(producer_claim_limit: usize) -> Option<usize> {
    if producer_claim_limit == usize::MAX {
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
    use super::producer_request_size;

    #[test]
    fn producer_request_size_preserves_default_blocking_batches() {
        assert_eq!(producer_request_size(128, true, usize::MAX), 128);
        assert_eq!(producer_request_size(4096, true, usize::MAX), 4096);
    }

    #[test]
    fn producer_request_size_caps_blocking_batches_with_limit() {
        assert_eq!(producer_request_size(1, true, 64), 1);
        assert_eq!(producer_request_size(64, true, 64), 64);
        assert_eq!(producer_request_size(128, true, 64), 64);
        assert_eq!(producer_request_size(4096, true, 64), 64);
    }

    #[test]
    fn producer_request_size_preserves_nonblocking_batches() {
        assert_eq!(producer_request_size(128, false, 64), 128);
        assert_eq!(producer_request_size(4096, false, 64), 4096);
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
        let producer_claim_limit = normalize_producer_claim_limit(producer_claim_limit)?;
        Ok(Self {
            ring: Arc::new(ring),
            producer_claim_limit,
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
        let producer_claim_limit = normalize_producer_claim_limit(producer_claim_limit)?;
        Ok(Self {
            ring: Arc::new(ring),
            producer_claim_limit,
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
                optional_producer_claim_limit(self.producer_claim_limit),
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
        optional_producer_claim_limit(self.producer_claim_limit)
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
        if self.ring.capacity() == 1 {
            let data = py
                .detach(|| self.get_fixed_vec_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            return Ok(PyBytes::new(py, &data).unbind());
        }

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
        if self.ring.capacity() == 1 {
            let data = py
                .detach(|| self.get_fixed_vec_loop(block, deadline))
                .map_err(|state| state.into_pyerr(py))?;
            return Ok(vec![PyBytes::new(py, &data).unbind()]);
        }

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
        Ok(vec![self.ring.slot_size(); count])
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
            self.ring.slot_size(),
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

impl FixedQueue {
    fn validate_record_size(&self, len: usize) -> PyResult<()> {
        let record_size = self.ring.slot_size();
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
            .slot_size()
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required buffer length overflow"))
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
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        let record_size = self.ring.slot_size();
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, block, self.producer_claim_limit);
            let source = (source_addr + written * record_size) as *const u8;
            match unsafe { self.ring.try_put_many_fixed_from_ptr(source, request) } {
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
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, block, self.producer_claim_limit);
            let source_ptrs = (source_ptrs_addr + written * size_of::<usize>()) as *const usize;
            match unsafe {
                self.ring
                    .try_put_many_fixed_from_ptr_array(source_ptrs, request)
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
        while written < max_messages {
            let remaining = max_messages - written;
            let request = producer_request_size(remaining, block, self.producer_claim_limit);
            match unsafe {
                self.ring
                    .try_put_many_fixed_repeated_from_ptr(source, request)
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

    fn get_many_into_count_loop(
        &self,
        target_addr: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut count = 0;
        let mut iteration: u32 = 0;
        let record_size = self.ring.slot_size();
        while count < max_messages {
            let target = (target_addr + count * record_size) as *mut u8;
            match unsafe {
                self.ring.try_get_many_fixed_into_ptr_unchecked(
                    target,
                    record_size,
                    max_messages - count,
                )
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

    fn get_fixed_vec_loop(
        &self,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<Vec<u8>, QueueState> {
        let mut iteration: u32 = 0;
        let mut out = vec![0_u8; self.ring.slot_size()];
        loop {
            match unsafe {
                self.ring.try_get_many_fixed_into_ptr_unchecked(
                    out.as_mut_ptr(),
                    self.ring.slot_size(),
                    1,
                )
            } {
                TryGetMany::Loaded(1) => return Ok(out),
                TryGetMany::Loaded(_) => return Err(QueueState::Empty),
                TryGetMany::Closed => return Err(QueueState::Closed),
                TryGetMany::PayloadTooLarge(_) => unreachable!("fixed record size matches slot"),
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
    }

    fn get_many_claim_loop(
        &self,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<FixedClaimedMessages<'_>, QueueState> {
        let mut iteration: u32 = 0;
        loop {
            match self.ring.try_get_many_fixed_claim(max_messages) {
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
