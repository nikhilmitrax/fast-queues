mod error;
mod layout;
mod queue;
mod ring;
mod shared_memory;
mod spsc_queue;
mod spsc_ring;

use crate::queue::Queue;
use crate::spsc_queue::SpscQueue;
use pyo3::prelude::*;

#[pyfunction]
fn build_profile() -> &'static str {
    if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    }
}

#[pymodule]
#[pyo3(name = "_rust")]
fn rust_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Queue>()?;
    m.add_class::<SpscQueue>()?;
    m.add_function(wrap_pyfunction!(build_profile, m)?)?;
    Ok(())
}
