//! Bounded owned copies decouple parser pressure from shared kernel buffers.
use std::collections::VecDeque;

pub(crate) struct Ingress {
    chunks: VecDeque<Box<[u8]>>,
    offset: usize,
    charged: usize,
    limit: usize,
}
impl Ingress {
    pub fn new(limit: usize) -> Self {
        Self {
            chunks: VecDeque::new(),
            offset: 0,
            charged: 0,
            limit,
        }
    }
    pub fn push(&mut self, bytes: Box<[u8]>) -> Result<(), Box<[u8]>> {
        if bytes.is_empty() {
            return Ok(());
        }
        if self.chunks.len() == 2 || bytes.len() > self.limit.saturating_sub(self.charged) {
            return Err(bytes);
        }
        self.charged += bytes.len();
        self.chunks.push_back(bytes);
        Ok(())
    }
    pub fn prefix(&self, maximum: usize) -> Option<&[u8]> {
        self.chunks.front().map(|bytes| {
            let end = bytes.len().min(self.offset.saturating_add(maximum));
            &bytes[self.offset..end]
        })
    }
    pub fn consume(&mut self, bytes: usize) {
        let first = self
            .chunks
            .front()
            .expect("consumption requires an ingress chunk");
        assert!(bytes <= first.len() - self.offset);
        self.offset += bytes;
        if self.offset == first.len() {
            self.charged -= first.len();
            self.chunks.pop_front();
            self.offset = 0;
        }
    }
    pub fn charged(&self) -> usize {
        self.charged
    }
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }
}
/// Kernel credits and application capacity are both necessary; empty-pool turns
/// never submit another receive merely because the previous one ended ENOBUFS.
pub(crate) fn receive_ready(
    available: usize,
    armed: bool,
    work_ready: bool,
    pending: bool,
) -> bool {
    available != 0 && !armed && work_ready && !pending
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exhaustion_does_not_busy_rearm_and_requires_work() {
        let mut submissions = 0;
        for _ in 0..1000 {
            if receive_ready(0, false, true, false) {
                submissions += 1;
            }
        }
        assert_eq!(submissions, 0);
        for (armed, work, pending) in [
            (true, true, false),
            (false, false, false),
            (false, true, true),
        ] {
            assert!(!receive_ready(2, armed, work, pending));
        }
        assert!(receive_ready(1, false, true, false));
    }
    #[test]
    fn full_allocations_charged_until_final_prefix_and_order_retained() {
        let mut queue = Ingress::new(8);
        queue.push(vec![1, 2, 3, 4].into()).unwrap();
        queue.push(vec![5, 6, 7, 8].into()).unwrap();
        queue.consume(3);
        assert_eq!(queue.charged(), 8);
        assert!(queue.push(vec![9].into()).is_err());
        assert_eq!(queue.prefix(8).unwrap(), &[4]);
        queue.consume(1);
        assert_eq!(queue.charged, 4);
        assert_eq!(queue.prefix(2).unwrap(), &[5, 6]);
        queue.consume(2);
        queue.consume(2);
        assert!(queue.is_empty());
        assert_eq!(queue.charged, 0);
    }
    #[test]
    fn both_pool_ids_can_return_despite_two_blocked_peers() {
        // Independent symbolic pool ownership. Production ingress stores no ID:
        // each copy succeeds before its caller returns that ID to the pool.
        let mut kernel = [false; 2];
        let mut slow = [Ingress::new(16), Ingress::new(16)];
        for id in 0..2 {
            slow[id].push(vec![id as u8; 8].into()).unwrap();
            kernel[id] = true;
        }
        assert!(slow.iter().all(|q| !q.is_empty()));
        assert!(receive_ready(
            kernel.iter().filter(|&&v| v).count(),
            false,
            true,
            false
        ));
        // A peer exhausting its own bounded staging is refused independently;
        // no global buffer credit is withheld and no other peer's queue changes.
        slow[0].push(vec![2; 8].into()).unwrap();
        assert!(slow[0].push(vec![3; 1].into()).is_err());
        assert_eq!(slow[1].prefix(8).unwrap(), &[1; 8]);
        assert_eq!(slow[0].charged + slow[1].charged, 24);
    }
}
