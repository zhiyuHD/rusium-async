use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::PyTuple;

use crate::runtime::loop_::{EventLoop, SharedCore, FdCb, SoonCb, EPOCH};
use crate::runtime::{self, RuntimeContext};
use crate::task::scheduler::TaskScheduler;

use super::spawn::maybe_register_future_waker;

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

fn wrap_fd_callback(callback: Py<PyAny>) -> FdCb {
    let cb = Arc::new(Mutex::new(callback));
    Arc::new(move || {
        if let Some(guard) = cb.lock().ok() {
            Python::try_attach(|py| { let _ = guard.bind(py).call0(); });
        }
    })
}

fn wrap_soon_callback(callback: Py<PyAny>, args: Py<PyAny>) -> SoonCb {
    Box::new(move || {
        Python::try_attach(|py| {
            let args_bound = args.bind(py);
            if let Ok(tuple) = args_bound.cast::<PyTuple>() {
                let _ = callback.bind(py).call1(tuple);
            }
        });
    })
}

struct RunCoroFuture {
    coro: Py<PyAny>,
    result: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
    done: Arc<AtomicBool>,
}

impl RunCoroFuture {
    fn new(coro: Py<PyAny>) -> (Self, Arc<Mutex<Option<PyResult<Py<PyAny>>>>>, Arc<AtomicBool>) {
        let result = Arc::new(Mutex::new(None));
        let done = Arc::new(AtomicBool::new(false));
        (Self { coro, result: Arc::clone(&result), done: Arc::clone(&done) }, result, done)
    }
}

impl Future for RunCoroFuture {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        runtime::with_runtime(|rt| rt.current_waker = Some(cx.waker().clone()));
        let poll_result = Python::try_attach(|py| {
            let bound = this.coro.bind(py);
            match bound.call_method1("send", (py.None(),)) {
                Ok(val) => {
                    if !val.is_none() { maybe_register_future_waker(py, &val); }
                    Poll::Pending
                }
                Err(err) => {
                    if err.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) {
                        let value = err.value(py).getattr("value").ok()
                            .and_then(|v| if v.is_none() { None } else { Some(v.into()) })
                            .unwrap_or_else(|| py.None().into());
                        *this.result.lock().unwrap() = Some(Ok(value));
                        Poll::Ready(())
                    } else {
                        *this.result.lock().unwrap() = Some(Err(err));
                        Poll::Ready(())
                    }
                }
            }
        }).unwrap_or(Poll::Pending);
        runtime::with_runtime(|rt| rt.current_waker = None);
        if poll_result.is_ready() { this.done.store(true, Ordering::SeqCst); }
        poll_result
    }
}

#[pyclass(name = "PyEventLoop")]
pub struct PyEventLoop {
    pub(crate) inner: Arc<Mutex<Option<EventLoop>>>,
    pub(crate) shared: Arc<Mutex<Option<Arc<SharedCore>>>>,
    running: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    thread_pool: Arc<Mutex<Option<Arc<TaskScheduler>>>>,
}

impl PyEventLoop {
    fn ensure_initialized(&self) -> PyResult<()> {
        let mut sh = self.shared.lock().unwrap();
        let mut inn = self.inner.lock().unwrap();
        if sh.is_none() || inn.is_none() {
            let el = EventLoop::new()
                .map_err(|e| pyo3::exceptions::PyOSError::new_err(e.to_string()))?;
            let s = el.shared();
            *sh = Some(s);
            *inn = Some(el);
        }
        Ok(())
    }
}

#[pymethods]
impl PyEventLoop {
    #[new]
    fn new() -> PyResult<Self> {
        let el = EventLoop::new()
            .map_err(|e| pyo3::exceptions::PyOSError::new_err(e.to_string()))?;
        let shared = el.shared();
        let pool = crate::runtime::GLOBAL_POOL.clone();

        // Set up runtime context eagerly so _rusium_spawn works immediately
        runtime::set_runtime(RuntimeContext {
            shared: Arc::clone(&shared),
            pool: pool.clone(),
            current_waker: None,
            current_task_id: None,
        });

        Ok(Self {
            inner: Arc::new(Mutex::new(Some(el))),
            shared: Arc::new(Mutex::new(Some(shared))),
            running: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
            thread_pool: Arc::new(Mutex::new(Some(pool))),
        })
    }

    fn is_running(&self) -> bool { self.running.load(Ordering::SeqCst) }
    fn is_closed(&self) -> bool { self.closed.load(Ordering::SeqCst) }

    fn time(&self, _py: Python<'_>) -> f64 {
        Instant::now().duration_since(*EPOCH).as_secs_f64()
    }

    fn add_reader(&self, fd: i32, callback: Py<PyAny>) -> PyResult<()> {
        if let Some(s) = self.shared.lock().unwrap().as_ref() {
            s.add_reader(fd, wrap_fd_callback(callback));
            Ok(())
        } else {
            Err(pyo3::exceptions::PyRuntimeError::new_err("event loop not initialized"))
        }
    }

    fn remove_reader(&self, fd: i32) -> PyResult<()> {
        if let Some(s) = self.shared.lock().unwrap().as_ref() { s.remove_reader(fd); }
        Ok(())
    }

    fn add_writer(&self, fd: i32, callback: Py<PyAny>) -> PyResult<()> {
        if let Some(s) = self.shared.lock().unwrap().as_ref() {
            s.add_writer(fd, wrap_fd_callback(callback));
            Ok(())
        } else {
            Err(pyo3::exceptions::PyRuntimeError::new_err("event loop not initialized"))
        }
    }

    fn remove_writer(&self, fd: i32) -> PyResult<()> {
        if let Some(s) = self.shared.lock().unwrap().as_ref() { s.remove_writer(fd); }
        Ok(())
    }

    fn call_soon(&self, callback: Py<PyAny>, args: &Bound<'_, PyTuple>) -> PyResult<()> {
        let args_any: Py<PyAny> = args.clone().unbind().into_any();
        if let Some(s) = self.shared.lock().unwrap().as_ref() {
            s.call_soon(wrap_soon_callback(callback, args_any));
            Ok(())
        } else {
            Err(pyo3::exceptions::PyRuntimeError::new_err("event loop not initialized"))
        }
    }

    fn call_later(&self, delay: f64, callback: Py<PyAny>, args: &Bound<'_, PyTuple>) -> PyResult<()> {
        let args_any: Py<PyAny> = args.clone().unbind().into_any();
        if let Some(s) = self.shared.lock().unwrap().as_ref() {
            s.call_later(delay, wrap_soon_callback(callback, args_any));
            Ok(())
        } else {
            Err(pyo3::exceptions::PyRuntimeError::new_err("event loop not initialized"))
        }
    }

    fn call_at(&self, when: f64, callback: Py<PyAny>, args: &Bound<'_, PyTuple>) -> PyResult<()> {
        let args_any: Py<PyAny> = args.clone().unbind().into_any();
        if let Some(s) = self.shared.lock().unwrap().as_ref() {
            s.call_at(when, wrap_soon_callback(callback, args_any));
            Ok(())
        } else {
            Err(pyo3::exceptions::PyRuntimeError::new_err("event loop not initialized"))
        }
    }

    fn stop(&self) {
        if let Some(s) = self.shared.lock().unwrap().as_ref() { s.stop(); }
    }

    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.stop();
        *self.inner.lock().unwrap() = None;
        *self.shared.lock().unwrap() = None;
        runtime::clear_runtime();
    }

    fn run_forever(&self, py: Python<'_>) -> PyResult<()> {
        if self.running.load(Ordering::SeqCst) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("event loop already running"));
        }
        if self.closed.load(Ordering::SeqCst) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("event loop closed"));
        }
        self.ensure_initialized()?;

        self.running.store(true, Ordering::SeqCst);

        // Use py.detach() so the GIL is released during epoll_wait, allowing thread
        // pool workers (e.g. DNS resolution) to acquire the GIL.  Without this,
        // Runnable workers block forever trying to set_result on a Future.
        //
        // The running loop (for asyncio.get_running_loop()) is set via Python's
        // _get_running_loop … patching at module init in _compat.py.
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            let mut guard = inner.lock().unwrap();
            if let Some(ref mut el) = *guard { el.run_forever(); }
        });

        self.running.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn run_until_complete(&self, py: Python<'_>, coro: Py<PyAny>) -> PyResult<Py<PyAny>> {
        if self.running.load(Ordering::SeqCst) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("event loop already running"));
        }
        if self.closed.load(Ordering::SeqCst) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("event loop closed"));
        }

        let check_coro = coro.bind(py);
        if check_coro.getattr("send").is_err() && check_coro.call_method0("__await__").is_err() {
            return Err(PyTypeError::new_err("run_until_complete() requires a coroutine object"));
        }

        self.ensure_initialized()?;

        let inner = Arc::clone(&self.inner);

        let (future, result_slot, _done_flag) = RunCoroFuture::new(coro);

        // Spawn the future into the event loop
        {
            let mut guard = inner.lock().unwrap();
            if let Some(ref el) = *guard { el.spawn(future); }
        }

        self.running.store(true, Ordering::SeqCst);

        py.detach(move || {
            let mut guard = inner.lock().unwrap();
            if let Some(ref mut el) = *guard { el.run(); }
        });

        self.running.store(false, Ordering::SeqCst);

        Ok(match result_slot.lock().unwrap().take() {
            Some(Ok(val)) => val,
            Some(Err(e)) => return Err(e),
            None => py.None(),
        })
    }

    fn __repr__(&self) -> String {
        format!("<PyEventLoop running={} closed={}>",
            self.running.load(Ordering::SeqCst),
            self.closed.load(Ordering::SeqCst))
    }
}
