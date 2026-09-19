//! Private bounded transport. The mutex coordinates sleeping and counters;
//! bounded MPMC queues own payload transfer. No lock-free progress claim is made.
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Condvar, Mutex},
    thread::{self, JoinHandle},
};
use stratum_queue::{Layout, Queue};

struct Item<J> {
    id: u64,
    job: J,
}
pub(crate) struct Completion<C> {
    pub id: u64,
    pub result: Result<C, ()>,
}
#[derive(Default)]
struct State {
    queued: usize,
    stop: bool,
}
struct Shared<J, C> {
    jobs: Queue<Item<J>>,
    completions: Queue<Completion<C>>,
    state: Mutex<State>,
    wake: Condvar,
}
pub(crate) struct Pool<J, C> {
    shared: Arc<Shared<J, C>>,
    workers: Vec<JoinHandle<()>>,
    outstanding: usize,
    limit: usize,
    pub peak: usize,
}
impl<J: Send + 'static, C: Send + 'static> Pool<J, C> {
    pub fn new(workers: usize, limit: usize, execute: fn(J) -> C) -> std::io::Result<Self> {
        if !(1..=2).contains(&workers) || !(1..=2).contains(&limit) {
            return Err(std::io::Error::other(
                "workers and outstanding limit must be 1..=2",
            ));
        }
        let queue = || Queue::new(2, Layout::Compact).expect("constant valid capacity");
        let shared = Arc::new(Shared {
            jobs: queue(),
            completions: Queue::new(2, Layout::Compact).expect("constant valid capacity"),
            state: Mutex::new(State::default()),
            wake: Condvar::new(),
        });
        let mut pool = Self {
            shared,
            workers: Vec::new(),
            outstanding: 0,
            limit,
            peak: 0,
        };
        for n in 0..workers {
            let shared = Arc::clone(&pool.shared);
            match thread::Builder::new()
                .name(format!("stratum-maintenance-{n}"))
                .spawn(move || {
                    loop {
                        let item = {
                            let mut state = shared.state.lock().unwrap_or_else(|p| p.into_inner());
                            while state.queued == 0 && !state.stop {
                                state = shared.wake.wait(state).unwrap_or_else(|p| p.into_inner());
                            }
                            if state.queued == 0 && state.stop {
                                break;
                            }
                            let Some(item) = shared.jobs.try_pop() else {
                                drop(state);
                                thread::yield_now();
                                continue;
                            };
                            state.queued -= 1;
                            item
                        };
                        let mut completion = Completion {
                            id: item.id,
                            result: catch_unwind(AssertUnwindSafe(|| execute(item.job)))
                                .map_err(|_| ()),
                        };
                        loop {
                            let guard = shared.state.lock().unwrap_or_else(|p| p.into_inner());
                            match shared.completions.try_push(completion) {
                                Ok(()) => break,
                                Err(original) => completion = original,
                            }
                            drop(guard);
                            thread::yield_now();
                        }
                    }
                }) {
                Ok(handle) => pool.workers.push(handle),
                Err(error) => {
                    pool.stop_and_join();
                    return Err(error);
                }
            }
        }
        Ok(pool)
    }
    pub fn available(&self) -> bool {
        self.outstanding < self.limit
    }
    pub fn outstanding(&self) -> usize {
        self.outstanding
    }
    /// Sole-producer preflight must precede engine preparation. On rejection the
    /// exact original job returns. Outstanding includes unconsumed completions.
    pub fn submit(&mut self, id: u64, job: J) -> Result<(), J> {
        if !self.available() {
            return Err(job);
        }
        let mut item = Item { id, job };
        loop {
            let mut state = self.shared.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.stop {
                return Err(item.job);
            }
            match self.shared.jobs.try_push(item) {
                Ok(()) => {
                    state.queued += 1;
                    self.outstanding += 1;
                    self.peak = self.peak.max(self.outstanding);
                    self.shared.wake.notify_one();
                    return Ok(());
                }
                Err(original) => item = original,
            }
            drop(state);
            thread::yield_now();
        }
    }
    pub fn pop(&mut self) -> Option<Completion<C>> {
        let _state = self.shared.state.lock().unwrap_or_else(|p| p.into_inner());
        let completion = self.shared.completions.try_pop()?;
        self.outstanding -= 1;
        Some(completion)
    }
}
impl<J, C> Pool<J, C> {
    fn stop_and_join(&mut self) {
        {
            let mut state = self.shared.state.lock().unwrap_or_else(|p| p.into_inner());
            state.stop = true;
            self.shared.wake.notify_all();
        }
        // Completion capacity equals maximum outstanding, so workers never need
        // foreground drainage to finish. Existing queued jobs run before exit.
        for worker in self.workers.drain(..) {
            let _ = worker.join(); // execute panics are completions, not thread loss
        }
    }
}
impl<J, C> Drop for Pool<J, C> {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    struct Job {
        wait: mpsc::Receiver<()>,
        value: Box<u64>,
    }
    fn execute(job: Job) -> u64 {
        job.wait.recv().unwrap();
        *job.value
    }
    #[test]
    fn full_returns_owner_and_completion_keeps_admission_charged() {
        let (tx, rx) = mpsc::channel();
        let mut pool = Pool::new(1, 1, execute).unwrap();
        assert!(
            pool.submit(
                1,
                Job {
                    wait: rx,
                    value: Box::new(7)
                }
            )
            .is_ok()
        );
        let (_tx, rx) = mpsc::channel();
        let rejected = Job {
            wait: rx,
            value: Box::new(8),
        };
        let address = &*rejected.value as *const u64;
        let rejected = pool.submit(2, rejected).err().unwrap();
        assert_eq!(&*rejected.value as *const u64, address);
        assert!(!pool.available());
        tx.send(()).unwrap();
        let result = loop {
            if let Some(c) = pool.pop() {
                break c;
            }
            thread::yield_now();
        };
        assert_eq!(result.id, 1);
        assert_eq!(result.result, Ok(7));
        assert!(pool.available());
    }
    #[test]
    fn drop_joins_with_full_completion_queue() {
        let mut pool = Pool::new(2, 2, |n: usize| n + 1).unwrap();
        pool.submit(1, 1).unwrap();
        pool.submit(2, 2).unwrap();
        drop(pool);
    }
}
