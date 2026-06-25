use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::task::Waker;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

use crate::runtime;

/// Minimal waker queue.  Python handles sync state (locked/value/set);
/// Rust only stores Wakers and parks the current task.
#[pyclass]
pub struct PyWakerQueue {
    inner: Arc<Mutex<VecDeque<Waker>>>,
}

#[pymethods]
impl PyWakerQueue {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(VecDeque::new())),
        }
    }

    /// Store the current task's waker so `wake_one` can unpark it later.
    fn store_waker(&self) -> PyResult<()> {
        let waker = runtime::with_runtime(|rt| rt.current_waker.take());
        match waker {
            Some(waker) => {
                self.inner.lock().unwrap().push_back(waker);
                runtime::with_runtime(|rt| rt.current_waker = None);
                Ok(())
            }
            None => Err(PyRuntimeError::new_err(
                "cannot park outside of a task",
            )),
        }
    }

    fn wake_one(&self) {
        if let Some(waker) = self.inner.lock().unwrap().pop_front() {
            waker.wake();
        }
    }

    fn wake_all(&self) {
        let mut inner = self.inner.lock().unwrap();
        let wakers: Vec<Waker> = inner.drain(..).collect();
        drop(inner);
        for w in wakers {
            w.wake();
        }
    }

    fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }
}
