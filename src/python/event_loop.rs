use pyo3::prelude::*;

#[pyclass]
pub struct PyEventLoop;

#[pymethods]
impl PyEventLoop {
    #[new]
    fn new() -> Self {
        Self
    }

    fn run(&self, py: Python<'_>, coro: Py<PyAny>) -> PyResult<Py<PyAny>> {
        super::run::run(py, coro)
    }
}
