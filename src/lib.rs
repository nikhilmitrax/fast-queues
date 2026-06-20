use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct Queue {
    capacity: usize,
    slot_size: usize,
    closed: AtomicBool,
}

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096))]
    fn new(capacity: usize, slot_size: usize) -> PyResult<Self> {
        if capacity == 0 {
            return Err(PyValueError::new_err("capacity must be greater than 0"));
        }
        if slot_size == 0 {
            return Err(PyValueError::new_err("slot_size must be greater than 0"));
        }
        Ok(Self {
            capacity,
            slot_size,
            closed: AtomicBool::new(false),
        })
    }

    #[getter]
    fn capacity(&self) -> usize {
        self.capacity
    }

    #[getter]
    fn slot_size(&self) -> usize {
        self.slot_size
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

#[pymodule]
#[pyo3(name = "_rust")]
mod rust_module {
    #[pymodule_export]
    use super::Queue;
}
