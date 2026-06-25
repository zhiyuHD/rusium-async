use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;

use crate::runtime;
use crate::runtime::loop_::SharedCore;
use crate::runtime::task::Task;

/// A future that wraps a Python coroutine, stores its result,
/// and wakes the parent task when complete.
struct SpawnedFuture {
    coro: Py<PyAny>,
    /// The Python Task object (from rusium._compat.Task), used
    /// to set _current_task / loop._running_task before each poll.
    task_handle: Option<Py<PyAny>>,
    /// Cached reference to rusium._compat._current_task list.
    current_task_list: Option<Py<PyAny>>,
    result: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
    parent_waker: Arc<Mutex<Option<Waker>>>,
    done: bool,
}

/// Set _current_task[0] to the given bound Python object (or None).
fn set_current_task(ct_list: &Bound<'_, PyAny>, val: &Bound<'_, PyAny>) {
    let _ = ct_list.set_item(0, val);
}

/// Get the value of _current_task[0] as a Py (or py.None() if missing).
fn get_current_task(ct_list: &Bound<'_, PyAny>, py: Python<'_>) -> Py<PyAny> {
    ct_list.get_item(0).ok()
        .and_then(|v| if v.is_none() { None } else { Some(v.unbind()) })
        .unwrap_or_else(|| py.None().into())
}

/// Clear the C-level current task via _asyncio._leave_task.
fn leave_current_task(py: Python<'_>, task_handle: &Option<Py<PyAny>>) {
    let Some(th) = task_handle else { return };
    let Ok(loop_) = th.bind(py).getattr("_loop") else { return };
    if loop_.is_none() { return; }
    let Ok(_asyncio) = py.import("_asyncio") else { return };
    let _ = _asyncio.call_method1("_leave_task", (loop_, th.bind(py)));
}

/// Restore running-task bookkeeping after a coroutine poll.
/// This includes: _leave_task, _current_task[0], and _running_task.
fn restore_task_bookkeeping(
    py: Python<'_>,
    task_handle: &Option<Py<PyAny>>,
    current_task_list: &Option<Py<PyAny>>,
    old_current_task: &Py<PyAny>,
    old_loop_task: &Py<PyAny>,
) {
    // Restore _current_task[0]
    if !old_current_task.is_none(py) {
        if let Some(ct) = current_task_list {
            set_current_task(ct.bind(py), old_current_task.bind(py));
        }
    } else {
        if let Some(ct) = current_task_list {
            let _ = ct.bind(py).set_item(0, py.None());
        }
    }
    // Restore _running_task
    if !old_loop_task.is_none(py) {
        if let Some(th) = task_handle {
            let thb = th.bind(py);
            if let Ok(loop_) = thb.getattr("_loop") {
                if !loop_.is_none() {
                    let _ = loop_.setattr("_running_task", old_loop_task.bind(py));
                }
            }
        }
    } else {
        if let Some(th) = task_handle {
            let thb = th.bind(py);
            if let Ok(loop_) = thb.getattr("_loop") {
                if !loop_.is_none() {
                    let _ = loop_.setattr("_running_task", py.None());
                }
            }
        }
    }
}

impl Future for SpawnedFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(());
        }

        runtime::with_runtime(|rt| {
            rt.current_waker = Some(cx.waker().clone());
        });

        // Store a wake callback on the Python Task so Task.cancel() can wake us.
        if let Some(ref th) = this.task_handle {
            let tid = runtime::with_runtime(|rt| rt.current_task_id);
            if let Some(id) = tid {
                Python::try_attach(|py| {
                    let shared = runtime::with_runtime(|rt| Arc::clone(&rt.shared));
                    if let Ok(cb) = Py::new(py, TaskWakerCallback { shared, task_id: id }) {
                        let _ = th.bind(py).setattr("_cancel_waker", cb);
                    }
                });
            }
        }

        let poll_result = Python::attach(|py| {
            // ── Save old running-task bookkeeping ──
            let old_current_task: Py<PyAny> = this.current_task_list.as_ref()
                .and_then(|ct| Some(get_current_task(ct.bind(py), py)))
                .unwrap_or_else(|| py.None().into());

            let old_loop_task: Py<PyAny> = this.task_handle.as_ref().and_then(|th| {
                let thb = th.bind(py);
                thb.getattr("_loop").ok().and_then(|loop_| {
                    if loop_.is_none() { return None; }
                    loop_.getattr("_running_task").ok()
                        .and_then(|v| if v.is_none() { None } else { Some(v.unbind()) })
                })
            }).unwrap_or_else(|| py.None().into());

            // ── Set current task for rusium's compat layer ──
            if let Some(ref th) = this.task_handle {
                let thb = th.bind(py);
                if let Some(ref ct) = this.current_task_list {
                    set_current_task(ct.bind(py), thb);
                }
                if let Ok(loop_) = thb.getattr("_loop") {
                    if !loop_.is_none() {
                        let _ = loop_.setattr("_running_task", thb);
                    }
                }
            }

            // ── Set C-level current task via _asyncio._enter_task ──
            if let Some(ref th) = this.task_handle {
                let thb = th.bind(py);
                if let Ok(loop_) = thb.getattr("_loop") {
                    if !loop_.is_none() {
                        if let Ok(_asyncio) = py.import("_asyncio") {
                            let _ = _asyncio.call_method1("_enter_task", (loop_, thb));
                        }
                    }
                }
            }

            let bound = this.coro.bind(py);

            // ── Check task cancellation before polling ──
            let was_cancelled: bool = this.task_handle.as_ref()
                .and_then(|th| {
                    let obj = th.bind(py);
                    obj.getattr("_must_cancel").ok()
                        .and_then(|v| v.extract::<bool>().ok())
                })
                .unwrap_or(false);

            if was_cancelled {
                let th = this.task_handle.as_ref().unwrap().bind(py);
                let _ = th.setattr("_must_cancel", false);
            }

            let poll_outcome = if was_cancelled {
                let ce_cls = py.import("rusium._compat")
                    .and_then(|m| m.getattr("CancelledError"))
                    .expect("CancelledError not found");
                bound.call_method1("throw", (ce_cls,))
            } else {
                loop {
                    match bound.call_method1("send", (py.None(),)) {
                        Ok(val) => if !val.is_none() { break Ok(val); },
                        Err(err) => break Err(err),
                    }
                }
            };

            match poll_outcome {
                Ok(val) => {
                    maybe_register_future_waker(py, &val);

                    // ── Restore running-task bookkeeping after yield ──
                    restore_task_bookkeeping(py, &this.task_handle, &this.current_task_list, &old_current_task, &old_loop_task);

                    // ── Clear C-level current task via _asyncio._leave_task ──
                    leave_current_task(py, &this.task_handle);

                    Poll::Pending
                }
                Err(err) => {
                    // Restore running-task bookkeeping on error too
                    restore_task_bookkeeping(py, &this.task_handle, &this.current_task_list, &old_current_task, &old_loop_task);

                    // ── Clear C-level current task via _asyncio._leave_task ──
                    leave_current_task(py, &this.task_handle);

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
                        *this.result.lock().unwrap() = Some(Err(err));
                        Poll::Ready(())
                    }
                }
            }
        });

        runtime::with_runtime(|rt| {
            rt.current_waker = None;
        });

        match poll_result {
            Poll::Ready(()) => {
                this.done = true;
                if let Some(w) = this.parent_waker.lock().unwrap().take() {
                    w.wake();
                }
                Poll::Ready(())
            }
            Poll::Pending => {
                Poll::Pending
            }
        }
    }
}

#[pyclass]
pub struct PySpawnedTask {
    result: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
    parent_waker: Arc<Mutex<Option<Waker>>>,
}

#[pymethods]
impl PySpawnedTask {
    fn __await__(slf: PyRef<'_, Self>) -> PyResult<Py<PySpawnedTaskIter>> {
        Py::new(slf.py(), PySpawnedTaskIter {
            done: false,
            result: Arc::clone(&slf.result),
            parent_waker: Arc::clone(&slf.parent_waker),
        })
    }
}

#[pyclass]
pub struct PySpawnedTaskIter {
    done: bool,
    result: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
    parent_waker: Arc<Mutex<Option<Waker>>>,
}

#[pymethods]
impl PySpawnedTaskIter {
    fn __next__(mut slf: PyRefMut<'_, Self>) -> PyResult<Option<()>> {
        if slf.done {
            return Err(PyStopIteration::new_err(()));
        }
        let r = slf.result.lock().unwrap().take();
        if let Some(res) = r {
            slf.done = true;
            match res {
                Ok(val) => return Err(PyStopIteration::new_err((val,))),
                Err(e) => return Err(e),
            }
        }
        if slf.parent_waker.lock().unwrap().is_none() {
            runtime::with_runtime(|rt| {
                if let Some(waker) = rt.current_waker.take() {
                    *slf.parent_waker.lock().unwrap() = Some(waker);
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
        PySpawnedTaskIter::__next__(slf)
    }
}

/// A Python-callable object that wakes a task when called.
/// Used as a callback for Future.add_done_callback().
#[pyclass]
pub struct TaskWakerCallback {
    shared: Arc<SharedCore>,
    task_id: u64,
}

#[pymethods]
impl TaskWakerCallback {
    fn __call__(&self, _result: &Bound<'_, PyAny>) -> PyResult<()> {
        self.shared.wake_task(self.task_id);
        Ok(())
    }

    fn __repr__(&self) -> String {
        format!("<TaskWakerCallback task_id={}>", self.task_id)
    }
}

/// If `val` is a Future-like object (has add_done_callback), register
/// a callback that wakes the currently-polling task.
pub(crate) fn maybe_register_future_waker(
    py: Python<'_>,
    val: &Bound<'_, PyAny>,
) {
    if let Ok(add_cb) = val.getattr("add_done_callback") {
        let (shared, task_id) = runtime::with_runtime(|rt| {
            (Arc::clone(&rt.shared), rt.current_task_id)
        });
        if let Some(task_id) = task_id {
            let cb = TaskWakerCallback { shared, task_id };
            if let Ok(obj) = Py::new(py, cb) {
                let _ = add_cb.call1((obj,));
            }
        }
    }
}

/// rusium._spawn(coro, task=None) — spawn a coroutine as a task on the event loop.
/// Returns an awaitable handle that yields the coroutine's return value.
#[pyfunction]
#[pyo3(signature = (coro, task=None))]
pub fn _spawn(py: Python<'_>, coro: Py<PyAny>, task: Option<Py<PyAny>>) -> PySpawnedTask {
    let result: Arc<Mutex<Option<PyResult<Py<PyAny>>>>> = Arc::new(Mutex::new(None));
    let parent_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));

    // Cache reference to rusium._compat._current_task list
    let current_task_list: Option<Py<PyAny>> = py.import("rusium._compat").ok()
        .and_then(|m| m.getattr("_current_task").ok())
        .map(|obj| obj.unbind());

    let future = SpawnedFuture {
        coro,
        task_handle: task,
        current_task_list,
        result: Arc::clone(&result),
        parent_waker: Arc::clone(&parent_waker),
        done: false,
    };

    let _id = runtime::with_runtime(|rt| {
        let mut data = rt.shared.data.lock().unwrap();
        let id = data.next_id;
        data.next_id += 1;
        data.tasks.insert(id, Task::new(Box::pin(future)));
        data.ready_queue.push_back(id);
        let val: u64 = 1;
        unsafe {
            libc::write(rt.shared.wake_fd, &val as *const u64 as *const libc::c_void, 8);
        }
        id
    });

    PySpawnedTask { result, parent_waker }
}
