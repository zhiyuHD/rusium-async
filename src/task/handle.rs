use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub struct TaskHandle {
    pub(crate) cancelled: Arc<AtomicBool>,
}

impl TaskHandle {
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}
