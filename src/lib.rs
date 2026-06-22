pub mod runtime;
pub mod io;
pub mod task;
pub mod python;

use pyo3::prelude::*;

#[pymodule]
fn _rusium(_py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    python::register(m)
}
