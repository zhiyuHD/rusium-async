mod run;
mod sleep;
mod defer;
mod tcp;
mod event_loop;

use pyo3::prelude::*;

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(run::run, m)?)?;
    m.add_function(wrap_pyfunction!(sleep::sleep, m)?)?;
    m.add_function(wrap_pyfunction!(defer::defer, m)?)?;
    m.add_function(wrap_pyfunction!(tcp::open_connection, m)?)?;
    m.add_function(wrap_pyfunction!(tcp::start_server, m)?)?;
    m.add_class::<event_loop::PyEventLoop>()?;
    m.add_class::<defer::PyTaskHandle>()?;
    m.add_class::<defer::PyTaskIter>()?;
    m.add_class::<tcp::PyTcpStream>()?;
    m.add_class::<tcp::PyTcpListener>()?;
    Ok(())
}
