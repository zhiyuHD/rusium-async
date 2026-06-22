use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::task::Waker;

use pyo3::prelude::*;

use super::handle::TaskHandle;
use super::pool::{PoolJob, ThreadPool};

pub(crate) struct TaskScheduler {
    pool: ThreadPool,
}

impl TaskScheduler {
    pub fn new(pool_size: usize) -> Self {
        Self { pool: ThreadPool::new(pool_size) }
    }

    pub fn defer(
        &self,
        func: Py<PyAny>,
        args: Py<PyAny>,
        callback: Option<Py<PyAny>>,
    ) -> (TaskHandle, Arc<Mutex<Option<PyResult<Py<PyAny>>>>>, Arc<Mutex<Option<Waker>>>) {
        let cancelled = Arc::new(AtomicBool::new(false));
        let result_slot: Arc<Mutex<Option<PyResult<Py<PyAny>>>>> = Arc::new(Mutex::new(None));
        let waker_slot: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let handle = TaskHandle { cancelled: Arc::clone(&cancelled) };

        self.pool.submit(PoolJob::Call {
            func,
            args,
            callback,
            result_slot: Arc::clone(&result_slot),
            waker_slot: Arc::clone(&waker_slot),
        });

        (handle, result_slot, waker_slot)
    }
}
