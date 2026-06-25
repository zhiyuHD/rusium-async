mod run;
mod sleep;
mod defer;
mod spawn;
mod tcp;
mod loop_full;
mod sync;

use pyo3::prelude::*;

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(run::run, m)?)?;
    m.add_function(wrap_pyfunction!(sleep::sleep, m)?)?;
    m.add_function(wrap_pyfunction!(defer::defer, m)?)?;
    m.add_function(wrap_pyfunction!(spawn::_spawn, m)?)?;
    m.add_function(wrap_pyfunction!(tcp::open_connection, m)?)?;
    m.add_function(wrap_pyfunction!(tcp::start_server, m)?)?;
    m.add_class::<loop_full::PyEventLoop>()?;
    m.add_class::<defer::PyTaskHandle>()?;
    m.add_class::<defer::PyTaskIter>()?;
    m.add_class::<spawn::PySpawnedTask>()?;
    m.add_class::<spawn::PySpawnedTaskIter>()?;
    m.add_class::<tcp::PyTcpStream>()?;
    m.add_class::<tcp::PyTcpListener>()?;
    m.add_class::<spawn::TaskWakerCallback>()?;
    m.add_class::<sync::PyWakerQueue>()?;
    Ok(())
}
