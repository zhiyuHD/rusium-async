use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Waker;

use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;
use pyo3::types::PyTuple;

use crate::runtime;

#[pyclass]
pub struct PyTaskHandle {
    cancelled: Arc<AtomicBool>,
    result_slot: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
    waker_slot: Arc<Mutex<Option<Waker>>>,
}

#[pymethods]
impl PyTaskHandle {
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyResult<Py<PyTaskIter>> {
        Py::new(slf.py(), PyTaskIter {
            done: false,
            result_slot: Arc::clone(&slf.result_slot),
            waker_slot: Arc::clone(&slf.waker_slot),
        })
    }
}

#[pyclass]
pub struct PyTaskIter {
    done: bool,
    result_slot: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
    waker_slot: Arc<Mutex<Option<Waker>>>,
}

#[pymethods]
impl PyTaskIter {
    fn __next__(mut slf: PyRefMut<'_, Self>) -> PyResult<Option<()>> {
        if slf.done {
            return Err(PyStopIteration::new_err(()));
        }

        let result = slf.result_slot.lock().unwrap().take();
        if let Some(res) = result {
            slf.done = true;
            match res {
                Ok(val) => {
                    return Err(PyStopIteration::new_err((val,)));
                }
                Err(e) => return Err(e),
            }
        }

        if slf.waker_slot.lock().unwrap().is_none() {
            runtime::with_runtime(|rt| {
                if let Some(waker) = rt.current_waker.take() {
                    *slf.waker_slot.lock().unwrap() = Some(waker);
                }
                rt.current_waker = None;
            });
        }

        Ok(Some(()))
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn send(slf: PyRefMut<'_, Self>, _val: Option<Py<PyAny>>) -> PyResult<Option<()>> {
        PyTaskIter::__next__(slf)
    }
}

/// rusium.defer(func, *args, callback=None) — schedule a function to run
/// on the background thread pool. When done, `callback(result)` is called
/// on the event loop thread. Returns an awaitable handle.
#[pyfunction]
#[pyo3(signature = (func, *args, callback=None))]
pub fn defer(
    func: Py<PyAny>,
    args: &Bound<'_, PyTuple>,
    callback: Option<Py<PyAny>>,
) -> PyResult<PyTaskHandle> {
    let args_any: Py<PyAny> = args.clone().unbind().into_any();

    runtime::with_runtime(|rt| {
        let (handle, result_slot, waker_slot) = rt.pool.defer(func, args_any, callback);
        Ok(PyTaskHandle {
            cancelled: handle.cancelled,
            result_slot,
            waker_slot,
        })
    })
}
