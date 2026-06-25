use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;

use crate::runtime::loop_::EventLoop;
use crate::runtime::{self, RuntimeContext};
use super::spawn::maybe_register_future_waker;

/// Wraps a Python coroutine as a Rust Future, polled by our event loop.
struct PyCoroWrapper {
    coro: Py<PyAny>,
    result: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
}

impl PyCoroWrapper {
    fn new(coro: Py<PyAny>) -> (Self, Arc<Mutex<Option<PyResult<Py<PyAny>>>>>) {
        let result = Arc::new(Mutex::new(None));
        (Self { coro, result: Arc::clone(&result) }, result)
    }
}

impl Future for PyCoroWrapper {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();

        runtime::with_runtime(|rt| {
            rt.current_waker = Some(cx.waker().clone());
        });

        let task_id = runtime::with_runtime(|rt| rt.current_task_id);
        let poll_result = Python::attach(|py| {
            let bound = this.coro.bind(py);
            match bound.call_method1("send", (py.None(),)) {
                Ok(val) => {
                    if !val.is_none() {
                        maybe_register_future_waker(py, &val);
                    } else {
                    }
                    Poll::Pending
                }
                Err(err) => {
                    if err.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) {
                        let value = err
                            .value(py)
                            .getattr("value")
                            .ok()
                            .and_then(|v| {
                                if v.is_none() { None } else { Some(v.into()) }
                            })
                            .unwrap_or_else(|| py.None().into());
                        *this.result.lock().unwrap() = Some(Ok(value));
                        Poll::Ready(())
                    } else {
                        let err_str: String = Python::try_attach(|py2| {
                            err.value(py2).repr().ok().and_then(|r| r.extract().ok())
                        }).flatten().unwrap_or_default();
                        *this.result.lock().unwrap() = Some(Err(err));
                        Poll::Ready(())
                    }
                }
            }
        });

        runtime::with_runtime(|rt| {
            rt.current_waker = None;
        });

        poll_result
    }
}

/// rusium.run(coro) — run a Python coroutine to completion on our event loop.
#[pyfunction]
pub fn run(py: Python<'_>, coro: Py<PyAny>) -> PyResult<Py<PyAny>> {
    let check_coro = coro.bind(py);
    if check_coro.getattr("send").is_err() && check_coro.call_method0("__await__").is_err() {
        return Err(PyTypeError::new_err(
            "rusium.run() requires a coroutine object (use async def and call it)",
        ));
    }

    let (wrapper, result) = PyCoroWrapper::new(coro.into());
    let result_clone = Arc::clone(&result);

    py.detach(move || {
        let mut el = match EventLoop::new() {
            Ok(el) => el,
            Err(e) => {
                *result_clone.lock().unwrap() = Some(Err(
                    pyo3::exceptions::PyRuntimeError::new_err(e.to_string()),
                ));
                return;
            }
        };

        let shared = el.shared();
        let pool = crate::runtime::GLOBAL_POOL.clone();

        runtime::set_runtime(RuntimeContext {
            shared,
            pool,
            current_waker: None,
            current_task_id: None,
        });

        el.spawn(wrapper);
        el.run();

        runtime::clear_runtime();
    });

    result.lock().unwrap().take()
        .unwrap_or_else(|| Ok(py.None()))
}
