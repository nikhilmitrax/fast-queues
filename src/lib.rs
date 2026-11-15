#![cfg_attr(not(feature = "python"), allow(dead_code))]

#[cfg(feature = "python")]
mod buffer;
#[cfg(feature = "python")]
mod claims;
mod error;
#[cfg(feature = "python")]
mod fixed_queue;
#[cfg(feature = "python")]
mod fixed_spsc_queue;
mod fixed_spsc_ring;
mod layout;
#[cfg(feature = "python")]
mod py_common;
#[cfg(feature = "python")]
mod queue;
mod ring;
mod shared_memory;
#[cfg(feature = "python")]
mod spsc_queue;
mod spsc_ring;
mod sync;
#[cfg(test)]
pub(crate) mod test_hooks;
#[cfg(all(test, loom))]
mod tests_loom;
#[cfg(all(test, not(loom)))]
mod tests_miri;
#[cfg(all(test, not(loom)))]
mod tests_proptest;
mod wait;

#[cfg(feature = "python")]
use crate::claims::{SlotReadView, SlotWriteView};
#[cfg(feature = "python")]
use crate::fixed_queue::FixedQueue;
#[cfg(feature = "python")]
use crate::fixed_spsc_queue::FixedSpscQueue;
#[cfg(feature = "python")]
use crate::queue::Queue;
#[cfg(feature = "python")]
use crate::spsc_queue::SpscQueue;
#[cfg(feature = "python")]
use pyo3::prelude::*;

#[cfg(feature = "python")]
#[pyfunction]
fn build_profile() -> &'static str {
    if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    }
}

#[cfg(feature = "python")]
#[pymodule]
#[pyo3(name = "_rust")]
fn rust_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_class::<Queue>()?;
    m.add_class::<SpscQueue>()?;
    m.add_class::<FixedQueue>()?;
    m.add_class::<FixedSpscQueue>()?;
    m.add_class::<SlotReadView>()?;
    m.add_class::<SlotWriteView>()?;
    m.add_function(wrap_pyfunction!(build_profile, m)?)?;
    Ok(())
}
