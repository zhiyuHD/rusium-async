use std::sync::Arc;
use std::task::{RawWaker, RawWakerVTable, Waker};

use super::loop_::SharedCore;

pub(crate) struct WakerData {
    pub task_id: u64,
    pub shared: Arc<SharedCore>,
}

fn vtable() -> &'static RawWakerVTable {
    &RawWakerVTable::new(clone_raw, wake_raw, wake_by_ref_raw, drop_raw)
}

unsafe fn clone_raw(data: *const ()) -> RawWaker {
    let arc = unsafe { Arc::from_raw(data as *const WakerData) };
    let cloned = Arc::clone(&arc);
    std::mem::forget(arc);
    RawWaker::new(Arc::into_raw(cloned) as *const (), vtable())
}

unsafe fn wake_raw(data: *const ()) {
    let arc = unsafe { Arc::from_raw(data as *const WakerData) };
    let task_id = arc.task_id;
    arc.shared.wake_task(task_id);
}

unsafe fn wake_by_ref_raw(data: *const ()) {
    let arc = unsafe { &*(data as *const WakerData) };
    arc.shared.wake_task(arc.task_id);
}

unsafe fn drop_raw(data: *const ()) {
    let _ = unsafe { Arc::from_raw(data as *const WakerData) };
}

pub(crate) fn task_waker(shared: &Arc<SharedCore>, task_id: u64) -> Waker {
    let data = Arc::new(WakerData {
        task_id,
        shared: Arc::clone(shared),
    });
    let raw = RawWaker::new(Arc::into_raw(data) as *const (), vtable());
    unsafe { Waker::from_raw(raw) }
}
