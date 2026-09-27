//! Replaceable replication transport boundary and deterministic simulator.

use std::collections::VecDeque;
use std::fmt;

use crate::{Record, ReplicaId, Sequence};

/// Wire-level semantic message. A future socket codec must preserve these fields.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Envelope {
    /// Leader-to-follower immutable log append.
    Append {
        /// Fixed leader sender.
        from: ReplicaId,
        /// Intended follower.
        to: ReplicaId,
        /// Complete immutable record.
        record: Record,
    },
    /// Follower-to-leader durable persistence acknowledgement.
    Persisted {
        /// Follower that synced the record.
        from: ReplicaId,
        /// Fixed leader destination.
        to: ReplicaId,
        /// Synced authoritative sequence.
        sequence: Sequence,
    },
}

/// Transport boundary used by the state machine.
pub trait Transport {
    /// Attempts to enqueue one owned message.
    fn send(&mut self, envelope: Envelope) -> Result<(), TransportError>;
    /// Receives the next scheduled message, or `None` when idle.
    fn receive(&mut self) -> Result<Option<Envelope>, TransportError>;
}

/// Explicit bounded transport failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransportError {
    /// The transport's own message queue is full.
    QueueFull {
        /// Configured message bound.
        capacity: usize,
    },
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueueFull { capacity } => {
                write!(f, "transport queue reached {capacity} messages")
            }
        }
    }
}

impl std::error::Error for TransportError {}

/// Deterministic bounded in-memory transport with explicit fault controls.
#[derive(Debug)]
pub struct SimulatedTransport {
    capacity: usize,
    queue: VecDeque<Envelope>,
}

impl SimulatedTransport {
    /// Creates a transport with a fixed message bound.
    #[must_use]
    pub fn new(capacity: std::num::NonZeroUsize) -> Self {
        Self {
            capacity: capacity.get(),
            queue: VecDeque::with_capacity(capacity.get()),
        }
    }

    /// Number of scheduled messages.
    #[must_use]
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Returns whether no messages are scheduled.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Drops one scheduled message at `index`, modeling loss.
    pub fn drop_at(&mut self, index: usize) -> Option<Envelope> {
        self.queue.remove(index)
    }

    /// Duplicates one scheduled message at the tail, modeling retransmission.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::QueueFull`] at the finite capacity.
    pub fn duplicate_at(&mut self, index: usize) -> Result<bool, TransportError> {
        if self.queue.len() >= self.capacity {
            return Err(TransportError::QueueFull {
                capacity: self.capacity,
            });
        }
        let Some(message) = self.queue.get(index).cloned() else {
            return Ok(false);
        };
        self.queue.push_back(message);
        Ok(true)
    }

    /// Moves one scheduled message to the front, modeling deterministic reordering.
    pub fn move_to_front(&mut self, index: usize) -> bool {
        let Some(message) = self.queue.remove(index) else {
            return false;
        };
        self.queue.push_front(message);
        true
    }
}

impl Transport for SimulatedTransport {
    fn send(&mut self, envelope: Envelope) -> Result<(), TransportError> {
        if self.queue.len() >= self.capacity {
            return Err(TransportError::QueueFull {
                capacity: self.capacity,
            });
        }
        self.queue.push_back(envelope);
        Ok(())
    }

    fn receive(&mut self) -> Result<Option<Envelope>, TransportError> {
        Ok(self.queue.pop_front())
    }
}
