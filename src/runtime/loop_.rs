use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Context;
use std::time::Instant;

use super::task::Task;
use super::timer::TimerWheel;
use super::waker::task_waker;

const MAX_EVENTS: usize = 1024;

pub(crate) struct CoreData {
    pub ready_queue: VecDeque<u64>,
    pub tasks: HashMap<u64, Task>,
    pub timers: TimerWheel,
    pub next_id: u64,
    pub running: bool,
}

pub(crate) struct SharedCore {
    pub data: Mutex<CoreData>,
    pub wake_fd: RawFd,
    pub running_flag: AtomicBool,
}

impl SharedCore {
    pub fn wake_task(&self, task_id: u64) {
        let mut data = self.data.lock().unwrap();
        data.ready_queue.push_back(task_id);
        let val: u64 = 1;
        unsafe {
            libc::write(self.wake_fd, &val as *const u64 as *const libc::c_void, 8);
        }
    }
}

pub(crate) struct EventLoop {
    epoll_fd: RawFd,
    shared: Arc<SharedCore>,
}

impl Drop for EventLoop {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.epoll_fd);
            libc::close(self.shared.wake_fd);
        }
    }
}

impl EventLoop {
    pub fn new() -> io::Result<Self> {
        let epoll_fd = unsafe { libc::epoll_create1(0) };
        if epoll_fd < 0 {
            return Err(io::Error::last_os_error());
        }

        let wake_fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK) };
        if wake_fd < 0 {
            unsafe { libc::close(epoll_fd) };
            return Err(io::Error::last_os_error());
        }

        let shared = Arc::new(SharedCore {
            data: Mutex::new(CoreData {
                ready_queue: VecDeque::new(),
                tasks: HashMap::new(),
                timers: TimerWheel::new(),
                next_id: 1,
                running: false,
            }),
            wake_fd,
            running_flag: AtomicBool::new(false),
        });

        let mut ev = libc::epoll_event {
            events: (libc::EPOLLIN | libc::EPOLLET) as u32,
            u64: 0,
        };
        if unsafe { libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_ADD, wake_fd, &mut ev) } < 0 {
            unsafe { libc::close(epoll_fd); libc::close(wake_fd) };
            return Err(io::Error::last_os_error());
        }

        Ok(Self { epoll_fd, shared })
    }

    pub fn spawn<F: std::future::Future<Output = ()> + 'static>(&self, future: F) -> u64 {
        let mut data = self.shared.data.lock().unwrap();
        let id = data.next_id;
        data.next_id += 1;
        data.tasks.insert(id, Task::new(Box::pin(future)));
        data.ready_queue.push_back(id);
        let _ = self.wake_epoll();
        id
    }

    fn wake_epoll(&self) -> io::Result<()> {
        let val: u64 = 1;
        let ret = unsafe {
            libc::write(self.shared.wake_fd, &val as *const u64 as *const libc::c_void, 8)
        };
        if ret < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn clear_wake_fd(&self) {
        let mut buf: [u8; 8] = [0; 8];
        unsafe {
            libc::read(self.shared.wake_fd, buf.as_mut_ptr() as *mut libc::c_void, 8);
        }
    }

    pub fn run(&mut self) {
        {
            let mut data = self.shared.data.lock().unwrap();
            data.running = true;
        }
        self.shared.running_flag.store(true, Ordering::SeqCst);

        let mut events: Vec<libc::epoll_event> = vec![
            libc::epoll_event { events: 0, u64: 0 };
            MAX_EVENTS
        ];

        loop {
            let timeout = {
                let data = self.shared.data.lock().unwrap();
                if !data.running { break; }
                if !data.ready_queue.is_empty() {
                    0i32
                } else if data.tasks.is_empty() {
                    -1
                } else {
                    data.timers.next_timeout()
                        .map(|d| d.as_millis().max(1).min(i32::MAX as u128) as i32)
                        .unwrap_or(-1)
                }
            };

            let nfds = unsafe {
                libc::epoll_wait(
                    self.epoll_fd,
                    events.as_mut_ptr(),
                    MAX_EVENTS as i32,
                    timeout,
                )
            };

            if nfds < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }

            if nfds > 0 {
                self.clear_wake_fd();
            }

            let now = Instant::now();
            let expired_wakers = {
                let mut data = self.shared.data.lock().unwrap();
                data.timers.expire(now)
            };
            for w in expired_wakers {
                w.wake();
            }

            let tasks_to_poll: Vec<u64> = {
                let mut data = self.shared.data.lock().unwrap();
                data.ready_queue.drain(..).collect()
            };

            for task_id in tasks_to_poll {
                let maybe_task = {
                    let mut data = self.shared.data.lock().unwrap();
                    data.tasks.remove(&task_id)
                };

                if let Some(mut task) = maybe_task {
                    let waker = task_waker(&self.shared, task_id);
                    let mut cx = Context::from_waker(&waker);

                    match task.poll(&mut cx) {
                        std::task::Poll::Ready(()) => {}
                        std::task::Poll::Pending => {
                            let mut data = self.shared.data.lock().unwrap();
                            if !data.ready_queue.contains(&task_id) {
                                data.tasks.insert(task_id, task);
                            }
                        }
                    }
                }
            }

            {
                let data = self.shared.data.lock().unwrap();
                if data.tasks.is_empty() {
                    break;
                }
            }
        }
    }

    pub fn shared(&self) -> Arc<SharedCore> {
        Arc::clone(&self.shared)
    }
}
