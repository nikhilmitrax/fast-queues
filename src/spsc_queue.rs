use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use crate::repeated_payload::{repeated_bytes_batch, RepeatedPayload};
use crate::ring::{deadline, wait_once, TryGetMany, TryPut, TryPutMany};
use crate::spsc_ring::{
    SpscBatchPayload, SpscClaimedMessage, SpscClaimedMessages, SpscRing, SpscTryGetClaim,
    SpscTryGetManyClaim,
};
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple, PyType};
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

const PACKED_COPY_MIN_RECORDS: usize = 512;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct SpscQueue {
    ring: Arc<SpscRing>,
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
        let mut payloads: Vec<SpscBatchPayload> = Vec::new();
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
                        SpscBatchPayload {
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
            payloads.push(SpscBatchPayload {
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
        let mut lengths = Vec::with_capacity(max_messages);
        let target_addr = buffer.buf_ptr() as usize;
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
        payload_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        while written < max_messages {
            let source = (source_addr + written * payload_size) as *const u8;
            let remaining = max_messages - written;
            let result = unsafe {
                if payload_size == self.ring.slot_size() && remaining >= PACKED_COPY_MIN_RECORDS {
                    self.ring
                        .try_put_many_full_slots_from_ptr(source, remaining)
                } else {
                    self.ring
                        .try_put_many_from_ptr(source, payload_size, remaining)
                }
            };
            match result {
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
            let payloads = (payloads_addr + written * size_of::<SpscBatchPayload>())
                as *const SpscBatchPayload;
            match unsafe {
                self.ring
                    .try_put_many_from_payloads(payloads, max_messages - written)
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
        payload_size: usize,
        max_messages: usize,
        block: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, QueueState> {
        let mut written = 0;
        let mut iteration: u32 = 0;
        let source = source_addr as *const u8;
        while written < max_messages {
            match unsafe {
                self.ring.try_put_many_repeated_from_ptr(
                    source,
                    payload_size,
                    max_messages - written,
                )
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
            match self.ring.try_get_many_claim(max_messages) {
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
            let remaining = max_messages - count;
            let result = unsafe {
                if payload_size == self.ring.slot_size() && remaining >= PACKED_COPY_MIN_RECORDS {
                    self.ring
                        .try_get_many_full_slots_into_ptr(target, remaining)
                } else {
                    self.ring
                        .try_get_many_fixed_into_ptr_unchecked(target, payload_size, remaining)
                }
            };
            match result {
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
