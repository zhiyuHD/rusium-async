pub mod timer;
pub mod waker;
pub mod task;
pub mod loop_;

use std::cell::RefCell;
use std::sync::{Arc, LazyLock};
use std::task::Waker;

use loop_::SharedCore;
use crate::task::scheduler::TaskScheduler;

pub(crate) static GLOBAL_POOL: LazyLock<Arc<TaskScheduler>> = LazyLock::new(|| {
    Arc::new(TaskScheduler::new(4))
});

pub(crate) struct RuntimeContext {
    pub shared: Arc<SharedCore>,
    pub pool: Arc<TaskScheduler>,
    pub current_waker: Option<Waker>,
    /// The task_id of the currently-being-polled task (set by EventLoop).
    pub current_task_id: Option<u64>,
}

thread_local! {
    pub(crate) static RUNTIME: RefCell<Option<RuntimeContext>> = const { RefCell::new(None) };
}

pub(crate) fn with_runtime<F, R>(f: F) -> R
where
    F: FnOnce(&mut RuntimeContext) -> R,
{
    RUNTIME.with(|rt| {
        let mut guard = rt.borrow_mut();
        let ctx = guard.as_mut().expect("rusium runtime not initialized. Call rusium.run() first");
        f(ctx)
    })
}

pub(crate) fn set_runtime(ctx: RuntimeContext) {
    RUNTIME.with(|rt| {
        *rt.borrow_mut() = Some(ctx);
    });
}

pub(crate) fn clear_runtime() {
    RUNTIME.with(|rt| {
        *rt.borrow_mut() = None;
    });
}
