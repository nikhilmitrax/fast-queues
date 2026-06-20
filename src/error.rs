use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyType;

pub fn value_error(message: impl Into<String>) -> PyErr {
    PyValueError::new_err(message.into())
}

pub fn runtime_error(message: impl Into<String>) -> PyErr {
    PyRuntimeError::new_err(message.into())
}

pub fn queue_empty(py: Python<'_>) -> PyErr {
    queue_exception(py, "Empty", "queue is empty")
}

pub fn queue_full(py: Python<'_>) -> PyErr {
    queue_exception(py, "Full", "queue is full")
}

fn queue_exception(py: Python<'_>, name: &str, message: &str) -> PyErr {
    match py
        .import("queue")
        .and_then(|module| module.getattr(name))
        .and_then(|obj| Ok(obj.cast_into::<PyType>()?))
    {
        Ok(exc_type) => PyErr::from_type(exc_type, message.to_string()),
        Err(_) => PyRuntimeError::new_err(message.to_string()),
    }
}
