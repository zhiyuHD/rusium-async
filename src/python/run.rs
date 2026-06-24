use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;

use crate::runtime::loop_::EventLoop;
use crate::runtime::{self, RuntimeContext};
use crate::task::scheduler::TaskScheduler;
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
        eprintln!("[rusium] PyCoroWrapper::poll: task_id={:?}", task_id);
        let poll_result = Python::attach(|py| {
            let bound = this.coro.bind(py);
            eprintln!("[rusium] PyCoroWrapper::poll: calling coro.send(None)");
            match bound.call_method1("send", (py.None(),)) {
                Ok(val) => {
                    if !val.is_none() {
                        eprintln!("[rusium] PyCoroWrapper::poll: yielded value (not None)");
                        maybe_register_future_waker(py, &val);
                    } else {
                        eprintln!("[rusium] PyCoroWrapper::poll: yielded None (Pending)");
                    }
                    Poll::Pending
                }
                Err(err) => {
                    if err.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) {
                        eprintln!("[rusium] PyCoroWrapper::poll: StopIteration → Ready");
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
                        eprintln!("[rusium] PyCoroWrapper::poll: error: {}", err_str);
                        *this.result.lock().unwrap() = Some(Err(err));
                        Poll::Ready(())
                    }
                }
            }
        });

        runtime::with_runtime(|rt| {
            rt.current_waker = None;
        });

        match &poll_result {
            Poll::Ready(()) => eprintln!("[rusium] PyCoroWrapper::poll: returning Ready"),
            Poll::Pending => eprintln!("[rusium] PyCoroWrapper::poll: returning Pending"),
        }
        poll_result
    }
}

/// rusium.run(coro) — run a Python coroutine to completion on our event loop.
#[pyfunction]
pub fn run(py: Python<'_>, coro: Py<PyAny>) -> PyResult<Py<PyAny>> {
    eprintln!("[rusium] run() called");
    let check_coro = coro.bind(py);
    if check_coro.getattr("send").is_err() && check_coro.call_method0("__await__").is_err() {
        return Err(PyTypeError::new_err(
            "rusium.run() requires a coroutine object (use async def and call it)",
        ));
    }

    let (wrapper, result) = PyCoroWrapper::new(coro.into());
    let result_clone = Arc::clone(&result);

    py.detach(move || {
        eprintln!("[rusium] run: inside py.detach, creating EventLoop");
        let mut el = match EventLoop::new() {
            Ok(el) => el,
            Err(e) => {
                eprintln!("[rusium] run: failed to create EventLoop: {}", e);
                *result_clone.lock().unwrap() = Some(Err(
                    pyo3::exceptions::PyRuntimeError::new_err(e.to_string()),
                ));
                return;
            }
        };

        let shared = el.shared();
        let pool = Arc::new(TaskScheduler::new(4));

        runtime::set_runtime(RuntimeContext {
            shared,
            pool,
            current_waker: None,
            current_task_id: None,
        });

        eprintln!("[rusium] run: spawning wrapper task");
        el.spawn(wrapper);
        eprintln!("[rusium] run: starting event loop");
        el.run();
        eprintln!("[rusium] run: event loop finished");

        runtime::clear_runtime();
    });

    let res = result.lock().unwrap().take()
        .unwrap_or_else(|| Ok(py.None()));
    eprintln!("[rusium] run() returning");
    res
}
