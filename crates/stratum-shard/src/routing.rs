//! Bounded retained request/reply credits with safe explicit wakeups.
use std::{
    collections::VecDeque,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

/// Frozen routing algorithm: FNV-1a 64, exact bytes, wrapping multiplication.
pub fn stable_hash(key: &[u8]) -> u64 {
    key.iter().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

/// Every command has a key; no ingress-local shortcut exists.
#[derive(Debug, Eq, PartialEq)]
pub enum Operation {
    Get(Box<[u8]>),
    Put(Box<[u8]>, Box<[u8]>),
    Delete(Box<[u8]>),
}
impl Operation {
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Get(k) | Self::Put(k, _) | Self::Delete(k) => k,
        }
    }
    fn valid(&self) -> bool {
        self.key().len() <= stratum_format::MAX_KEY_BYTES
            && match self {
                Self::Put(_, value) => value.len() <= stratum_format::MAX_VALUE_BYTES,
                _ => true,
            }
    }
}
/// A slot cannot be reused until any admitted operation has completed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Connection {
    pub ingress: usize,
    pub slot: usize,
    pub generation: u64,
}
/// IDs are response correlation only, not deduplication or global sequence order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Token {
    pub connection: Connection,
    pub request_id: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rejection {
    Invalid,
    Full,
    Busy,
    Closed,
    Stopped,
}
/// Owns the unaccepted operation; definite pre-execution rejection.
#[derive(Debug)]
pub struct Rejected {
    pub reason: Rejection,
    pub operation: Operation,
}

/// Limits are small enough to bound slot metadata and prevent unchecked products.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub shards: usize,
    pub ingresses: usize,
    pub inbox: usize,
    pub credits: usize,
    pub connections: usize,
}
impl Config {
    pub fn validate(self) -> Result<(), Rejection> {
        if self.shards == 0
            || self.shards > 256
            || self.ingresses == 0
            || self.ingresses > 256
            || self.inbox == 0
            || self.inbox > 4096
            || self.credits == 0
            || self.credits > 4096
            || self.connections == 0
            || self.connections > 4096
            || self
                .ingresses
                .checked_mul(self.credits)
                .is_none_or(|n| n > 4096)
        {
            return Err(Rejection::Invalid);
        }
        Ok(())
    }
    /// Conservative admitted payload ceiling; excludes storage, transport and RSS.
    pub fn payload_bound(self) -> Result<usize, Rejection> {
        self.validate()?;
        Ok(self.ingresses
            * self.credits
            * (stratum_format::MAX_KEY_BYTES + 2 * stratum_format::MAX_VALUE_BYTES))
    }
}
#[derive(Debug)]
pub enum Outcome {
    /// Explicit owner-local application fixture reply; does not imply durability.
    Application {
        status: stratum_protocol::Status,
        value: Box<[u8]>,
    },
    Value(Option<Box<[u8]>>),
    Written(u64),
    Storage(stratum_background::Error),
    OwnerFailed,
}
#[derive(Debug)]
pub struct Reply {
    pub token: Token,
    pub shard: usize,
    pub outcome: Outcome,
    pub queue_wait: Duration,
    pub service: Duration,
}
#[derive(Default)]
struct Slot {
    generation: u64,
    alive: bool,
    busy: Option<u64>,
}
struct IngressState {
    slots: Vec<Slot>,
    replies: VecDeque<Reply>,
    outstanding: usize,
    peak: usize,
    retired: u64,
}
struct Ingress {
    state: Mutex<IngressState>,
    wake: Condvar,
}
struct InboxState {
    queue: VecDeque<Work>,
    stopped: bool,
    peak: usize,
}
struct Inbox {
    state: Mutex<InboxState>,
    wake: Condvar,
}
/// Explicit post-publication wake callback. Failure handling belongs to the native owner.
pub type Wake = Arc<dyn Fn() + Send + Sync>;
struct Shared {
    inbox_wakes: Vec<Wake>,
    reply_wakes: Vec<Wake>,
    config: Config,
    inboxes: Vec<Inbox>,
    ingresses: Vec<Ingress>,
}
/// Cloneable producer/connection-owner handle; owns no storage authority.
#[derive(Clone)]
pub struct Router {
    shared: Arc<Shared>,
}
/// Unique consumer for one shard. Dropping it stops admission to that inbox.
pub struct Owner {
    failed: bool,
    shard: usize,
    shared: Arc<Shared>,
}
/// Work retains both the request and its pre-reserved response credit.
struct Work {
    token: Token,
    operation: Operation,
    enqueued: Instant,
}
/// Snapshot of retained credits, including running work and completed replies.
#[derive(Debug, Clone, Copy)]
pub struct Usage {
    pub outstanding: usize,
    pub peak: usize,
    pub queued_replies: usize,
    pub retired_replies: u64,
    pub queued_requests: usize,
    pub peak_inbox: usize,
}

impl Router {
    /// Immutable admission limits shared with the deferred transport ledger.
    pub fn config(&self) -> Config {
        self.shared.config
    }
    /// Allocate bounded queues and return exactly one owner per shard.
    pub fn new(config: Config) -> Result<(Self, Vec<Owner>), Rejection> {
        Self::with_wakes(config, Vec::new(), Vec::new())
    }
    /// Wake hooks run after queue publication and after releasing queue locks.
    /// Empty hook lists retain the portable condition-variable implementation.
    pub fn with_wakes(
        config: Config,
        inbox_wakes: Vec<Wake>,
        reply_wakes: Vec<Wake>,
    ) -> Result<(Self, Vec<Owner>), Rejection> {
        config.validate()?;
        if (!inbox_wakes.is_empty() && inbox_wakes.len() != config.shards)
            || (!reply_wakes.is_empty() && reply_wakes.len() != config.ingresses)
        {
            return Err(Rejection::Invalid);
        }
        let shared = Arc::new(Shared {
            inbox_wakes,
            reply_wakes,
            config,
            inboxes: (0..config.shards)
                .map(|_| Inbox {
                    state: Mutex::new(InboxState {
                        queue: VecDeque::with_capacity(config.inbox),
                        stopped: false,
                        peak: 0,
                    }),
                    wake: Condvar::new(),
                })
                .collect(),
            ingresses: (0..config.ingresses)
                .map(|_| Ingress {
                    state: Mutex::new(IngressState {
                        slots: (0..config.connections).map(|_| Slot::default()).collect(),
                        replies: VecDeque::with_capacity(config.credits),
                        outstanding: 0,
                        peak: 0,
                        retired: 0,
                    }),
                    wake: Condvar::new(),
                })
                .collect(),
        });
        let owners = (0..config.shards)
            .map(|shard| Owner {
                failed: false,
                shard,
                shared: Arc::clone(&shared),
            })
            .collect();
        Ok((Self { shared }, owners))
    }
    pub fn shard(&self, key: &[u8]) -> usize {
        (stable_hash(key) % self.shared.config.shards as u64) as usize
    }
    pub fn connect(&self, ingress: usize) -> Result<Connection, Rejection> {
        let ingress_state = self
            .shared
            .ingresses
            .get(ingress)
            .ok_or(Rejection::Invalid)?;
        let mut state = ingress_state.state.lock().expect("fatal poisoned ingress");
        for (slot, value) in state.slots.iter_mut().enumerate() {
            if !value.alive && value.busy.is_none() {
                let Some(generation) = value.generation.checked_add(1) else {
                    continue;
                };
                value.generation = generation;
                value.alive = true;
                return Ok(Connection {
                    ingress,
                    slot,
                    generation,
                });
            }
        }
        Err(Rejection::Full)
    }
    /// Disconnect preserves credits for executing work; queued replies retire now.
    pub fn disconnect(&self, connection: Connection) -> Result<(), Rejection> {
        let ingress = self
            .shared
            .ingresses
            .get(connection.ingress)
            .ok_or(Rejection::Invalid)?;
        let mut state = ingress.state.lock().expect("fatal poisoned ingress");
        let slot = state
            .slots
            .get_mut(connection.slot)
            .ok_or(Rejection::Invalid)?;
        if slot.generation != connection.generation || !slot.alive {
            return Err(Rejection::Closed);
        }
        slot.alive = false;
        if let Some(index) = state
            .replies
            .iter()
            .position(|r| r.token.connection == connection)
        {
            state.replies.remove(index);
            state.slots[connection.slot].busy = None;
            state.outstanding -= 1;
            state.retired += 1;
        }
        Ok(())
    }
    /// Atomic admission order is inbox then ingress. No locks cover storage I/O.
    pub fn submit(&self, token: Token, operation: Operation) -> Result<(), Rejected> {
        let reject = |reason, operation| Err(Rejected { reason, operation });
        if !operation.valid() {
            return reject(Rejection::Invalid, operation);
        }
        let Some(ingress) = self.shared.ingresses.get(token.connection.ingress) else {
            return reject(Rejection::Invalid, operation);
        };
        let shard = self.shard(operation.key());
        let inbox = &self.shared.inboxes[shard];
        let mut incoming = inbox.state.lock().expect("fatal poisoned inbox");
        if incoming.stopped {
            return reject(Rejection::Stopped, operation);
        }
        if incoming.queue.len() == self.shared.config.inbox {
            return reject(Rejection::Full, operation);
        }
        let mut state = ingress.state.lock().expect("fatal poisoned ingress");
        let Some(slot) = state.slots.get(token.connection.slot) else {
            return reject(Rejection::Invalid, operation);
        };
        if !slot.alive || slot.generation != token.connection.generation {
            return reject(Rejection::Closed, operation);
        }
        if slot.busy.is_some() {
            return reject(Rejection::Busy, operation);
        }
        if state.outstanding == self.shared.config.credits {
            return reject(Rejection::Full, operation);
        }
        state.slots[token.connection.slot].busy = Some(token.request_id);
        state.outstanding += 1;
        state.peak = state.peak.max(state.outstanding);
        incoming.queue.push_back(Work {
            token,
            operation,
            enqueued: Instant::now(),
        });
        incoming.peak = incoming.peak.max(incoming.queue.len());
        drop(state);
        drop(incoming);
        inbox.wake.notify_one();
        if let Some(wake) = self.shared.inbox_wakes.get(shard) {
            wake();
        }
        Ok(())
    }
    /// Consume a reply and release its credit. A caller can then admit the next
    /// command from that connection. Timeout does not cancel an admitted request.
    pub fn receive(
        &self,
        ingress_id: usize,
        timeout: Duration,
    ) -> Result<Option<Reply>, Rejection> {
        let ingress = self
            .shared
            .ingresses
            .get(ingress_id)
            .ok_or(Rejection::Invalid)?;
        let state = ingress.state.lock().expect("fatal poisoned ingress");
        let (mut state, _) = ingress
            .wake
            .wait_timeout_while(state, timeout, |s| s.replies.is_empty())
            .expect("fatal poisoned ingress");
        let reply = state.replies.pop_front();
        if let Some(reply) = &reply {
            state.slots[reply.token.connection.slot].busy = None;
            state.outstanding -= 1;
        }
        Ok(reply)
    }
    /// Stop all inboxes, wake idle owners, and preserve already admitted work.
    pub fn stop(&self) {
        for (shard, inbox) in self.shared.inboxes.iter().enumerate() {
            inbox.state.lock().expect("fatal poisoned inbox").stopped = true;
            inbox.wake.notify_all();
            if let Some(wake) = self.shared.inbox_wakes.get(shard) {
                wake();
            }
        }
    }
    pub fn usage(&self) -> Usage {
        let mut result = Usage {
            outstanding: 0,
            peak: 0,
            queued_replies: 0,
            retired_replies: 0,
            queued_requests: 0,
            peak_inbox: 0,
        };
        for ingress in &self.shared.ingresses {
            let state = ingress.state.lock().expect("fatal poisoned ingress");
            result.outstanding += state.outstanding;
            result.peak += state.peak;
            result.queued_replies += state.replies.len();
            result.retired_replies += state.retired;
        }
        for inbox in &self.shared.inboxes {
            let state = inbox.state.lock().expect("fatal poisoned inbox");
            result.queued_requests += state.queue.len();
            result.peak_inbox += state.peak;
        }
        result
    }
}
impl Owner {
    pub fn shard(&self) -> usize {
        self.shard
    }
    /// Nonblocking single owner turn; storage executes without any routing lock.
    /// Returns false only when inbox is empty, allowing the foreground ring to run.
    pub fn try_run(&mut self, execute: &mut impl FnMut(Operation) -> Outcome) -> bool {
        self.try_run_with_token(&mut |_, op| execute(op))
    }
    /// Native backend fixtures retain IDs without using them as storage sequences.
    pub fn try_run_with_token(
        &mut self,
        execute: &mut impl FnMut(Token, Operation) -> Outcome,
    ) -> bool {
        let work = self.shared.inboxes[self.shard]
            .state
            .lock()
            .expect("fatal poisoned inbox")
            .queue
            .pop_front();
        let Some(work) = work else {
            return false;
        };
        let begin = Instant::now();
        let outcome = if self.failed {
            Outcome::OwnerFailed
        } else {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                execute(work.token, work.operation)
            })) {
                Ok(outcome) => outcome,
                Err(_) => {
                    self.failed = true;
                    self.stop();
                    Outcome::OwnerFailed
                }
            }
        };
        let outcome = match outcome {
            Outcome::Value(Some(value)) | Outcome::Application { value, .. }
                if value.len() > stratum_format::MAX_VALUE_BYTES =>
            {
                self.failed = true;
                self.stop();
                Outcome::OwnerFailed
            }
            outcome => outcome,
        };
        self.complete(Reply {
            token: work.token,
            shard: self.shard,
            outcome,
            queue_wait: begin.duration_since(work.enqueued),
            service: begin.elapsed(),
        });
        true
    }
    pub fn has_work(&self) -> bool {
        !self.shared.inboxes[self.shard]
            .state
            .lock()
            .expect("fatal poisoned inbox")
            .queue
            .is_empty()
    }
    pub fn healthy(&self) -> bool {
        !self.failed
    }
    /// Drain accepted work until stop, using condition-variable wakeups.
    pub fn run(mut self, mut execute: impl FnMut(Operation) -> Outcome) -> bool {
        loop {
            let inbox = &self.shared.inboxes[self.shard];
            let state = inbox.state.lock().expect("fatal poisoned inbox");
            let state = inbox
                .wake
                .wait_while(state, |s| s.queue.is_empty() && !s.stopped)
                .expect("fatal poisoned inbox");
            if state.queue.is_empty() {
                break;
            }
            drop(state);
            self.try_run(&mut execute);
        }
        self.healthy()
    }
    fn stop(&self) {
        let inbox = &self.shared.inboxes[self.shard];
        inbox.state.lock().expect("fatal poisoned inbox").stopped = true;
        inbox.wake.notify_all();
    }
    fn complete(&self, reply: Reply) {
        let ingress_id = reply.token.connection.ingress;
        let ingress = &self.shared.ingresses[ingress_id];
        let mut state = ingress.state.lock().expect("fatal poisoned ingress");
        let slot = &mut state.slots[reply.token.connection.slot];
        assert_eq!(
            slot.generation, reply.token.connection.generation,
            "retained slot reused"
        );
        assert_eq!(slot.busy, Some(reply.token.request_id), "credit mismatch");
        if slot.alive {
            assert!(state.replies.len() < self.shared.config.credits);
            state.replies.push_back(reply);
            ingress.wake.notify_one();
        } else {
            slot.busy = None;
            state.outstanding -= 1;
            state.retired += 1;
        }
        drop(state);
        if let Some(wake) = self.shared.reply_wakes.get(ingress_id) {
            wake();
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.stop();
        // A never-started or aborted owner must return every admitted credit.
        loop {
            let work = self.shared.inboxes[self.shard]
                .state
                .lock()
                .expect("fatal poisoned inbox")
                .queue
                .pop_front();
            let Some(work) = work else {
                break;
            };
            self.complete(Reply {
                token: work.token,
                shard: self.shard,
                outcome: Outcome::OwnerFailed,
                queue_wait: work.enqueued.elapsed(),
                service: Duration::ZERO,
            });
        }
    }
}
