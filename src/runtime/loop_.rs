use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Context;
use std::time::{Duration, Instant};

use crate::runtime;
use super::task::Task;
use super::timer::TimerWheel;
use super::waker::task_waker;

const MAX_EVENTS: usize = 1024;

/// Type-erased callback for fd events (read/write).
pub(crate) type FdCb = Arc<dyn Fn() + Send + Sync + 'static>;

/// Type-erased callback for call_soon.
pub(crate) type SoonCb = Box<dyn FnOnce() + Send + 'static>;

pub(crate) struct FdCallbacks {
    pub read: Option<FdCb>,
    pub write: Option<FdCb>,
}

pub(crate) struct SoonEntry {
    pub cb: SoonCb,
}

pub(crate) struct LaterEntry {
    pub deadline: Instant,
    pub cb: Option<SoonCb>,
}

impl Ord for LaterEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other.deadline.cmp(&self.deadline)
    }
}
impl PartialOrd for LaterEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for LaterEntry {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline
    }
}
impl Eq for LaterEntry {}

pub(crate) struct CoreData {
    pub ready_queue: VecDeque<u64>,
    pub tasks: HashMap<u64, Task>,
    pub timers: TimerWheel,
    pub next_id: u64,
    pub running: bool,
    pub stopped: bool,
    pub fds: HashMap<RawFd, FdCallbacks>,
    pub soon_queue: VecDeque<SoonEntry>,
    pub later_queue: std::collections::BinaryHeap<LaterEntry>,
    pub registered_fds: HashSet<RawFd>,
}

pub(crate) struct SharedCore {
    pub data: Mutex<CoreData>,
    pub wake_fd: RawFd,
    pub epoll_fd: RawFd,
    pub running_flag: AtomicBool,
}

impl SharedCore {
    fn update_epoll_for_fd(&self, fd: RawFd, has_read: bool, has_write: bool, was_registered: bool) {
        if !has_read && !has_write {
            if was_registered {
                unsafe {
                    libc::epoll_ctl(self.epoll_fd, libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut());
                }
            }
            return;
        }

        let mut events: u32 = libc::EPOLLET as u32;
        if has_read { events |= libc::EPOLLIN as u32; }
        if has_write { events |= libc::EPOLLOUT as u32; }

        let mut ev = libc::epoll_event { events, u64: fd as u64 };
        let op = if was_registered { libc::EPOLL_CTL_MOD } else { libc::EPOLL_CTL_ADD };
        unsafe { libc::epoll_ctl(self.epoll_fd, op, fd, &mut ev); }
    }

    pub fn add_reader(&self, fd: RawFd, cb: FdCb) {
        let mut data = self.data.lock().unwrap();
        let was_registered = data.registered_fds.contains(&fd);
        data.registered_fds.insert(fd);
        let entry = data.fds.entry(fd).or_insert(FdCallbacks { read: None, write: None });
        let has_write = entry.write.is_some();
        entry.read = Some(cb);
        drop(data);
        self.update_epoll_for_fd(fd, true, has_write, was_registered);
    }

    pub fn remove_reader(&self, fd: RawFd) {
        let (has_write, was_in_map) = {
            let mut data = self.data.lock().unwrap();
            let mut has_write = false;
            let was_in_map = data.fds.contains_key(&fd);
            if let Some(entry) = data.fds.get_mut(&fd) {
                entry.read = None;
                has_write = entry.write.is_some();
            }
            if !has_write && was_in_map {
                data.fds.remove(&fd);
                data.registered_fds.remove(&fd);
            }
            (has_write, was_in_map)
        };
        if was_in_map { self.update_epoll_for_fd(fd, false, has_write, true); }
    }

    pub fn add_writer(&self, fd: RawFd, cb: FdCb) {
        let mut data = self.data.lock().unwrap();
        let was_registered = data.registered_fds.contains(&fd);
        data.registered_fds.insert(fd);
        let entry = data.fds.entry(fd).or_insert(FdCallbacks { read: None, write: None });
        let has_read = entry.read.is_some();
        entry.write = Some(cb);
        drop(data);
        self.update_epoll_for_fd(fd, has_read, true, was_registered);
    }

    pub fn remove_writer(&self, fd: RawFd) {
        let (has_read, was_in_map) = {
            let mut data = self.data.lock().unwrap();
            let mut has_read = false;
            let was_in_map = data.fds.contains_key(&fd);
            if let Some(entry) = data.fds.get_mut(&fd) {
                entry.write = None;
                has_read = entry.read.is_some();
            }
            if !has_read && was_in_map {
                data.fds.remove(&fd);
                data.registered_fds.remove(&fd);
            }
            (has_read, was_in_map)
        };
        if was_in_map { self.update_epoll_for_fd(fd, has_read, false, true); }
    }

    pub fn call_soon(&self, cb: SoonCb) {
        let mut data = self.data.lock().unwrap();
        data.soon_queue.push_back(SoonEntry { cb });
        let val: u64 = 1;
        unsafe { libc::write(self.wake_fd, &val as *const u64 as *const libc::c_void, 8); }
    }

    pub fn call_later(&self, delay: f64, cb: SoonCb) {
        let deadline = Instant::now() + Duration::from_secs_f64(delay);
        let mut data = self.data.lock().unwrap();
        data.later_queue.push(LaterEntry { deadline, cb: Some(cb) });
        let val: u64 = 1;
        unsafe { libc::write(self.wake_fd, &val as *const u64 as *const libc::c_void, 8); }
    }

    pub fn call_at(&self, when: f64, cb: SoonCb) {
        let now = Instant::now().duration_since(*EPOCH).as_secs_f64();
        let delay = (when - now).max(0.0);
        self.call_later(delay, cb);
    }

    pub fn loop_time(&self) -> f64 {
        Instant::now().duration_since(*EPOCH).as_secs_f64()
    }

    pub fn stop(&self) {
        let mut data = self.data.lock().unwrap();
        data.stopped = true;
        let val: u64 = 1;
        unsafe { libc::write(self.wake_fd, &val as *const u64 as *const libc::c_void, 8); }
    }

    pub fn wake_task(&self, task_id: u64) {
        let mut data = self.data.lock().unwrap();
        data.ready_queue.push_back(task_id);
        let val: u64 = 1;
        unsafe { libc::write(self.wake_fd, &val as *const u64 as *const libc::c_void, 8); }
    }
}

use once_cell::sync::Lazy;
pub(crate) static EPOCH: Lazy<Instant> = Lazy::new(Instant::now);

pub(crate) struct EventLoop {
    epoll_fd: RawFd,
    pub shared: Arc<SharedCore>,
}

impl Drop for EventLoop {
    fn drop(&mut self) {
        unsafe { libc::close(self.epoll_fd); libc::close(self.shared.wake_fd); }
    }
}

impl EventLoop {
    pub fn new() -> io::Result<Self> {
        let epoll_fd = unsafe { libc::epoll_create1(0) };
        if epoll_fd < 0 { return Err(io::Error::last_os_error()); }

        let wake_fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK) };
        if wake_fd < 0 { unsafe { libc::close(epoll_fd) }; return Err(io::Error::last_os_error()); }

        let shared = Arc::new(SharedCore {
            data: Mutex::new(CoreData {
                ready_queue: VecDeque::new(),
                tasks: HashMap::new(),
                timers: TimerWheel::new(),
                next_id: 1, running: false, stopped: false,
                fds: HashMap::new(), soon_queue: VecDeque::new(),
                later_queue: std::collections::BinaryHeap::new(),
                registered_fds: HashSet::new(),
            }),
            wake_fd, epoll_fd, running_flag: AtomicBool::new(false),
        });

        let mut ev = libc::epoll_event { events: libc::EPOLLIN as u32, u64: 0 };
        if unsafe { libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_ADD, wake_fd, &mut ev) } < 0 {
            unsafe { libc::close(epoll_fd); libc::close(wake_fd) };
            return Err(io::Error::last_os_error());
        }
        Ok(Self { epoll_fd, shared })
    }

    pub fn spawn<F: std::future::Future<Output = ()> + Send + 'static>(&self, future: F) -> u64 {
        let mut data = self.shared.data.lock().unwrap();
        let id = data.next_id;
        data.next_id += 1;
        data.tasks.insert(id, Task::new(Box::pin(future)));
        data.ready_queue.push_back(id);
        let val: u64 = 1;
        unsafe { libc::write(self.shared.wake_fd, &val as *const u64 as *const libc::c_void, 8); }
        eprintln!("[rusium] spawn task id={} total_tasks={}", id, data.tasks.len());
        id
    }

    fn clear_wake_fd(&self) {
        let mut buf: [u8; 8] = [0; 8];
        unsafe { libc::read(self.shared.wake_fd, buf.as_mut_ptr() as *mut libc::c_void, 8); }
    }

    fn process_soon_queue(&self) {
        let entries: Vec<SoonEntry> = {
            let mut data = self.shared.data.lock().unwrap();
            data.soon_queue.drain(..).collect()
        };
        for entry in entries { (entry.cb)(); }
    }

    fn process_later_queue(&self) {
        let now = Instant::now();
        loop {
            let entry = {
                let mut data = self.shared.data.lock().unwrap();
                let expired = data.later_queue.peek().map(|e| e.deadline <= now).unwrap_or(false);
                if expired { data.later_queue.pop() } else { None }
            };
            match entry {
                Some(mut e) => {
                    if let Some(cb) = e.cb.take() {
                        self.shared.data.lock().unwrap().soon_queue.push_back(SoonEntry { cb });
                    }
                }
                None => break,
            }
        }
    }

    fn process_fd_events(&self, events: &[libc::epoll_event]) {
        for ev in events {
            let fd = ev.u64 as RawFd;
            if fd == 0 { continue; }
            let ev_flags = ev.events;
            let should_read = ev_flags & ((libc::EPOLLIN | libc::EPOLLHUP | libc::EPOLLERR) as u32) != 0;
            let should_write = ev_flags & ((libc::EPOLLOUT | libc::EPOLLHUP | libc::EPOLLERR) as u32) != 0;
            if !should_read && !should_write { continue; }

            // Clone callbacks out of the lock to avoid deadlock
            let read_cb: Option<FdCb>;
            let write_cb: Option<FdCb>;
            {
                let data = self.shared.data.lock().unwrap();
                let entry = data.fds.get(&fd);
                read_cb = entry.and_then(|e| e.read.clone());
                write_cb = entry.and_then(|e| e.write.clone());
            }
            if should_read { if let Some(cb) = read_cb { cb(); } }
            if should_write { if let Some(cb) = write_cb { cb(); } }
        }
    }

    fn compute_timeout(&self) -> i32 {
        let data = self.shared.data.lock().unwrap();
        let tasks = data.tasks.len();
        let ready = data.ready_queue.len();
        let soon = data.soon_queue.len();
        let later = data.later_queue.len();
        if !data.soon_queue.is_empty() || !data.ready_queue.is_empty() { return 0; }
        let mut min_timeout: Option<Duration> = None;
        if let Some(d) = data.timers.next_timeout() { min_timeout = Some(d); }
        if let Some(entry) = data.later_queue.peek() {
            let d = if entry.deadline > Instant::now() { entry.deadline - Instant::now() } else { Duration::ZERO };
            min_timeout = match min_timeout { Some(cur) => Some(cur.min(d)), None => Some(d) };
        }
        let t = min_timeout.map(|d| d.as_millis().max(1).min(i32::MAX as u128) as i32).unwrap_or(100);
        if tasks > 0 {
            eprintln!("[rusium] timeout={}ms tasks={} ready={} soon={} later={}", t, tasks, ready, soon, later);
        }
        t
    }

    fn poll_ready_tasks(&self) {
        let tasks_to_poll: Vec<u64> = {
            let mut data = self.shared.data.lock().unwrap();
            data.ready_queue.drain(..).collect()
        };
        if !tasks_to_poll.is_empty() {
            eprintln!("[rusium] poll_ready: {} tasks to poll: {:?}", tasks_to_poll.len(), tasks_to_poll);
        }
        for task_id in tasks_to_poll {
            eprintln!("[rusium] poll_ready: polling task_id={}", task_id);
            let maybe_task = {
                let mut data = self.shared.data.lock().unwrap();
                data.tasks.remove(&task_id)
            };
            if let Some(mut task) = maybe_task {
                let waker = task_waker(&self.shared, task_id);
                let mut cx = Context::from_waker(&waker);
                runtime::with_runtime(|rt| rt.current_task_id = Some(task_id));
                match task.poll(&mut cx) {
                    std::task::Poll::Ready(()) => {
                        eprintln!("[rusium] poll_ready: task_id={} → Ready (completed)", task_id);
                    }
                    std::task::Poll::Pending => {
                        eprintln!("[rusium] poll_ready: task_id={} → Pending (re-inserted)", task_id);
                        let mut data = self.shared.data.lock().unwrap();
                        data.tasks.insert(task_id, task);
                    }
                }
                runtime::with_runtime(|rt| rt.current_task_id = None);
            } else {
                eprintln!("[rusium] poll_ready: task_id={} not found (already removed)", task_id);
            }
        }
    }

    fn loop_iteration(&mut self) -> bool {
        let timeout = self.compute_timeout();
        let mut events: Vec<libc::epoll_event> = vec![libc::epoll_event { events: 0, u64: 0 }; MAX_EVENTS];

        let nfds = unsafe {
            libc::epoll_wait(self.epoll_fd, events.as_mut_ptr(), MAX_EVENTS as i32, timeout)
        };
        if nfds < 0 {
            let err = io::Error::last_os_error();
            eprintln!("[rusium] epoll_wait error: {}", err);
            if err.kind() == io::ErrorKind::Interrupted { return true; }
            return false;
        }
        eprintln!("[rusium] epoll_wait returned {} events (timeout={}ms)", nfds, timeout);
        self.clear_wake_fd();
        self.process_fd_events(&events[..nfds as usize]);
        self.process_later_queue();
        self.process_soon_queue();
        let now = Instant::now();
        let expired_wakers = { let mut data = self.shared.data.lock().unwrap(); data.timers.expire(now) };
        if !expired_wakers.is_empty() {
            eprintln!("[rusium] loop_iteration: {} expired timer wakers, waking tasks", expired_wakers.len());
        }
        for w in expired_wakers { w.wake(); }
        self.poll_ready_tasks();
        true
    }

    /// Run the loop until no tasks remain (original behavior).
    pub fn run(&mut self) {
        self.shared.running_flag.store(true, Ordering::SeqCst);
        {
            let mut d = self.shared.data.lock().unwrap();
            d.stopped = false;
            d.running = true;
            eprintln!("[rusium] loop run: started with {} tasks", d.tasks.len());
        }
        let mut iteration = 0;
        loop {
            iteration += 1;
            let n_tasks = {
                let data = self.shared.data.lock().unwrap();
                data.tasks.len()
            };
            let exit = {
                let data = self.shared.data.lock().unwrap();
                !data.running || data.stopped || data.tasks.is_empty()
            };
            if exit {
                let reason = {
                    let data = self.shared.data.lock().unwrap();
                    if !data.running { "not running" }
                    else if data.stopped { "stopped" }
                    else { "no tasks" }
                };
                eprintln!("[rusium] loop run: exiting after {} iterations, reason={} tasks={}", iteration, reason, n_tasks);
                break;
            }
            if !self.loop_iteration() {
                eprintln!("[rusium] loop run: loop_iteration returned false, exiting");
                break;
            }
        }
    }

    /// Run the loop until stop() is called (asyncio-compatible).
    pub fn run_forever(&mut self) {
        self.shared.running_flag.store(true, Ordering::SeqCst);
        {
            let mut d = self.shared.data.lock().unwrap();
            d.stopped = false;
            d.running = true;
        }
        loop {
            if self.shared.data.lock().unwrap().stopped { break; }
            if !self.loop_iteration() { break; }
        }
        self.shared.running_flag.store(false, Ordering::SeqCst);
    }

    pub fn shared(&self) -> Arc<SharedCore> {
        Arc::clone(&self.shared)
    }
}
