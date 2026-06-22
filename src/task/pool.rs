use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::task::Waker;
use std::thread;

use pyo3::prelude::*;
use pyo3::types::PyTuple;

pub(crate) enum PoolJob {
    Call {
        func: Py<PyAny>,
        args: Py<PyAny>,
        callback: Option<Py<PyAny>>,
        result_slot: Arc<Mutex<Option<PyResult<Py<PyAny>>>>>,
        waker_slot: Arc<Mutex<Option<Waker>>>,
    },
    Shutdown,
}

pub(crate) struct ThreadPool {
    sender: Sender<PoolJob>,
    handles: Vec<thread::JoinHandle<()>>,
}

impl ThreadPool {
    pub fn new(size: usize) -> Self {
        let (tx, rx) = mpsc::channel::<PoolJob>();
        let rx = Arc::new(Mutex::new(rx));
        let mut handles = Vec::with_capacity(size);

        for _ in 0..size {
            let rx = Arc::clone(&rx);
            let handle = thread::spawn(move || {
                loop {
                    let job = {
                        let rx = rx.lock().unwrap();
                        rx.recv()
                    };
                    match job {
                        Ok(PoolJob::Call { func, args, callback, result_slot, waker_slot }) => {
                            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                Python::attach(|py| {
                                    let args_bound = args.bind(py);
                                    let result = if let Ok(tuple) = args_bound.cast::<PyTuple>() {
                                        func.bind(py).call1(tuple)
                                    } else {
                                        func.bind(py).call1((args_bound,))
                                    };
                                    match result {
                                        Ok(val) => {
                                            *result_slot.lock().unwrap() = Some(Ok(val.clone().unbind()));
                                            if let Some(cb) = callback {
                                                let _ = cb.bind(py).call1((val,));
                                            }
                                        }
                                        Err(e) => {
                                            *result_slot.lock().unwrap() = Some(Err(e.clone_ref(py)));
                                            if let Some(cb) = callback {
                                                let _ = cb.bind(py).call1((py.None(),));
                                            }
                                        }
                                    }
                                    if let Some(w) = waker_slot.lock().unwrap().take() {
                                        w.wake();
                                    }
                                });
                            }));
                        }
                        Ok(PoolJob::Shutdown) | Err(_) => break,
                    }
                }
            });
            handles.push(handle);
        }

        Self { sender: tx, handles }
    }

    pub fn submit(&self, job: PoolJob) {
        let _ = self.sender.send(job);
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        for _ in &self.handles {
            let _ = self.sender.send(PoolJob::Shutdown);
        }
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}
