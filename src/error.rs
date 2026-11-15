#[cfg(feature = "python")]
mod imp {
    use pyo3::exceptions::{PyRuntimeError, PyValueError};
    use pyo3::prelude::*;
    use pyo3::sync::PyOnceLock;
    use pyo3::types::PyType;

    static QUEUE_EMPTY_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static QUEUE_FULL_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();

    #[inline]
    pub fn value_error(message: impl Into<String>) -> PyErr {
        PyValueError::new_err(message.into())
    }

    #[inline]
    pub fn runtime_error(message: impl Into<String>) -> PyErr {
        PyRuntimeError::new_err(message.into())
    }

    #[inline]
    pub fn closed_error() -> PyErr {
        PyRuntimeError::new_err("queue is closed")
    }

    #[inline]
    pub fn queue_empty(py: Python<'_>) -> PyErr {
        match QUEUE_EMPTY_TYPE.get_or_try_init(py, || {
            let module = py.import("queue")?;
            let obj = module.getattr("Empty")?;
            Ok::<Py<PyType>, PyErr>(obj.cast_into::<PyType>()?.unbind())
        }) {
            Ok(exc_type) => PyErr::from_type(exc_type.bind(py).clone(), "queue is empty"),
            Err(_) => PyRuntimeError::new_err("queue is empty"),
        }
    }

    #[inline]
    pub fn queue_full(py: Python<'_>) -> PyErr {
        match QUEUE_FULL_TYPE.get_or_try_init(py, || {
            let module = py.import("queue")?;
            let obj = module.getattr("Full")?;
            Ok::<Py<PyType>, PyErr>(obj.cast_into::<PyType>()?.unbind())
        }) {
            Ok(exc_type) => PyErr::from_type(exc_type.bind(py).clone(), "queue is full"),
            Err(_) => PyRuntimeError::new_err("queue is full"),
        }
    }
}

#[cfg(feature = "python")]
pub use imp::*;
