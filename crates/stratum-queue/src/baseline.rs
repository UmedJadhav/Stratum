//! Independent bounded semantic baseline; no unsafe code.
#![forbid(unsafe_code)]
use std::{collections::VecDeque, sync::Mutex};
pub struct MutexQueue<T> {
    values: Mutex<VecDeque<T>>,
    capacity: usize,
}
impl<T> MutexQueue<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            values: Mutex::new(VecDeque::with_capacity(capacity)),
            capacity,
        }
    }
    pub fn try_push(&self, value: T) -> Result<(), T> {
        let mut q = self.values.lock().unwrap_or_else(|p| p.into_inner());
        if q.len() == self.capacity {
            Err(value)
        } else {
            q.push_back(value);
            Ok(())
        }
    }
    pub fn try_pop(&self) -> Option<T> {
        self.values
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pop_front()
    }
}
