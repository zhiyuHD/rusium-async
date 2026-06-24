use std::time::{Duration, Instant};

use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;

use crate::runtime;

#[pyclass]
pub(crate) struct SleepAwaitable {
    deadline: Instant,
}

#[pymethods]
impl SleepAwaitable {
    #[new]
    fn new(duration: f64) -> Self {
        Self {
            deadline: Instant::now() + Duration::from_secs_f64(duration),
        }
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyResult<Py<SleepIter>> {
        Py::new(slf.py(), SleepIter {
            deadline: slf.deadline,
            done: false,
        })
    }
}

#[pyclass]
pub(crate) struct SleepIter {
    deadline: Instant,
    done: bool,
}

impl SleepIter {
    fn inner_next(&mut self) -> PyResult<Option<()>> {
        if self.done {
            return Err(PyStopIteration::new_err(()));
        }
        let now = Instant::now();
        if now >= self.deadline {
            eprintln!("[rusium] sleep: deadline reached, completing");
            self.done = true;
            return Err(PyStopIteration::new_err(()));
        }

        let remaining = (self.deadline - now).as_secs_f64();
        eprintln!("[rusium] sleep: deadline not yet reached, remaining={:.4}s registering timer", remaining);
        runtime::with_runtime(|rt| {
            if let Some(waker) = rt.current_waker.take() {
                let task_id = rt.current_task_id;
                eprintln!("[rusium] sleep: registering timer for task_id={:?}", task_id);
                rt.shared.data.lock().unwrap().timers.add(self.deadline, waker);
                let val: u64 = 1;
                unsafe {
                    libc::write(rt.shared.wake_fd, &val as *const u64 as *const libc::c_void, 8);
                }
            } else {
                eprintln!("[rusium] sleep: no current_waker available");
            }
            rt.current_waker = None;
        });

        Ok(Some(()))
    }
}

#[pymethods]
impl SleepIter {
    fn __next__(mut slf: PyRefMut<'_, Self>) -> PyResult<Option<()>> {
        slf.inner_next()
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn send(mut slf: PyRefMut<'_, Self>, _val: Option<Py<PyAny>>) -> PyResult<Option<()>> {
        slf.inner_next()
    }
}

#[pyfunction]
pub fn sleep(duration: f64) -> SleepAwaitable {
    SleepAwaitable::new(duration)
}
