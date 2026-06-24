use std::collections::BinaryHeap;
use std::time::{Duration, Instant};
use std::cmp::Ordering;
use std::task::Waker;

pub(crate) struct TimerEntry {
    pub deadline: Instant,
    pub waker: Waker,
}

impl Ord for TimerEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other.deadline.cmp(&self.deadline)
    }
}

impl PartialOrd for TimerEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for TimerEntry {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline
    }
}

impl Eq for TimerEntry {}

pub(crate) struct TimerWheel {
    heap: BinaryHeap<TimerEntry>,
}

impl TimerWheel {
    pub fn new() -> Self {
        Self { heap: BinaryHeap::new() }
    }

    pub fn next_timeout(&self) -> Option<Duration> {
        self.heap.peek().map(|e| {
            let now = Instant::now();
            if e.deadline > now {
                e.deadline - now
            } else {
                Duration::ZERO
            }
        })
    }

    pub fn add(&mut self, deadline: Instant, waker: Waker) {
        self.heap.push(TimerEntry { deadline, waker });
    }

    pub fn expire(&mut self, now: Instant) -> Vec<Waker> {
        let mut fired = Vec::new();
        let mut count = 0;
        while let Some(entry) = self.heap.peek() {
            if entry.deadline <= now {
                let entry = self.heap.pop().unwrap();
                fired.push(entry.waker);
                count += 1;
            } else {
                break;
            }
        }
        if count > 0 {
            eprintln!("[rusium] timer: expired {} timer(s), {} remaining", count, self.heap.len());
        }
        fired
    }

    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    pub fn len(&self) -> usize {
        self.heap.len()
    }
}
