mod error;
mod queue;

use pyo3::prelude::*;

#[pymodule]
#[pyo3(name = "_rust")]
mod rust_module {
    #[pymodule_export]
    use crate::queue::Queue;
}
