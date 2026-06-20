mod error;
mod layout;
mod queue;
mod ring;
mod shared_memory;

use pyo3::prelude::*;

#[pymodule]
#[pyo3(name = "_rust")]
mod rust_module {
    #[pymodule_export]
    use crate::queue::Queue;
}
