use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use pyo3::prelude::*;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct Queue {
    capacity: usize,
    slot_size: usize,
    closed: AtomicBool,
    items: Mutex<VecDeque<Vec<u8>>>,
}

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096))]
    pub fn new(capacity: usize, slot_size: usize) -> PyResult<Self> {
        if capacity == 0 {
            return Err(value_error("capacity must be greater than 0"));
        }
        if slot_size == 0 {
            return Err(value_error("slot_size must be greater than 0"));
        }
        Ok(Self {
            capacity,
            slot_size,
            closed: AtomicBool::new(false),
            items: Mutex::new(VecDeque::with_capacity(capacity)),
        })
    }

    #[getter]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[getter]
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put(
        &self,
        py: Python<'_>,
        data: &[u8],
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        self.ensure_open()?;
        if data.len() > self.slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                data.len(),
                self.slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let mut items = self
            .items
            .lock()
            .map_err(|_| runtime_error("queue lock poisoned"))?;
        if items.len() == self.capacity {
            return Err(queue_full(py));
        }
        items.push_back(data.to_vec());
        Ok(())
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn get(
        &self,
        py: Python<'_>,
        block: bool,
        timeout: Option<f64>,
    ) -> PyResult<Vec<u8>> {
        self.ensure_open()?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let mut items = self
            .items
            .lock()
            .map_err(|_| runtime_error("queue lock poisoned"))?;
        match items.pop_front() {
            Some(data) => Ok(data),
            None => Err(queue_empty(py)),
        }
    }

    pub fn qsize(&self) -> PyResult<usize> {
        self.ensure_open()?;
        let items = self
            .items
            .lock()
            .map_err(|_| runtime_error("queue lock poisoned"))?;
        Ok(items.len())
    }

    pub fn empty(&self) -> PyResult<bool> {
        Ok(self.qsize()? == 0)
    }

    pub fn full(&self) -> PyResult<bool> {
        Ok(self.qsize()? == self.capacity)
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

impl Queue {
    fn ensure_open(&self) -> PyResult<()> {
        if self.closed.load(Ordering::Acquire) {
            Err(runtime_error("queue is closed"))
        } else {
            Ok(())
        }
    }
}
