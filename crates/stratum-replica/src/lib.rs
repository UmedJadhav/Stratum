//! Fixed-leader ordered-replication laboratory.
//!
//! This crate is deliberately smaller than a consensus system. One configured
//! leader assigns every sequence. Followers persist that exact sequence, client
//! reads are served only by the leader, and automatic or manual promotion is
//! refused. [`SimulatedTransport`] makes loss, duplication, and reordering
//! deterministic while keeping the boundary replaceable by a later socket
//! implementation.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod journal;
mod process;
mod transport;
mod wire;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::num::{NonZeroU16, NonZeroUsize};
use std::path::{Path, PathBuf};

pub use process::{
    ClientFailure, ClientMutation, ClientStatus, run_fixed_follower, run_fixed_leader, send_get,
    send_mutation, send_mutation_without_reply, send_status,
};
pub use transport::{Envelope, SimulatedTransport, Transport, TransportError};

use journal::Journal;

/// The only authority that may assign log sequences in this laboratory.
pub const LEADER_ID: ReplicaId = ReplicaId(0);

/// Stable identifier for one client.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ClientId(pub u64);

/// Monotonic request identity within one client.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RequestId {
    /// Client namespace.
    pub client: ClientId,
    /// Monotonic serial selected by that client. Zero is invalid.
    pub serial: u64,
}

impl RequestId {
    /// Constructs a non-zero client request identity.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidRequestId`] when `serial` is zero.
    pub fn new(client: ClientId, serial: u64) -> Result<Self, Error> {
        if serial == 0 {
            return Err(Error::InvalidRequestId);
        }
        Ok(Self { client, serial })
    }
}

/// Leader-assigned authoritative log position. Sequences start at one.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Sequence(pub u64);

/// Fixed replica identifier. The leader is always [`LEADER_ID`].
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ReplicaId(pub u16);

/// Replicated state-machine mutation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    /// Set `key` to `value`.
    Put {
        /// State-machine key.
        key: Vec<u8>,
        /// Complete replacement value.
        value: Vec<u8>,
    },
    /// Remove `key` if present.
    Delete {
        /// State-machine key.
        key: Vec<u8>,
    },
}

/// One immutable leader-authored replication record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    /// Original authoritative sequence.
    pub sequence: Sequence,
    /// Durable client identity used for retry deduplication.
    pub request: RequestId,
    /// Mutation body.
    pub operation: Operation,
}

/// Durability boundary represented by a successful acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AckPolicy {
    /// The leader log is synced and the leader state machine has applied it.
    LeaderDurable,
    /// Leader and every configured follower have synced the same record.
    AllReplicasDurable,
}

/// Successful client acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Ack {
    /// Request being acknowledged.
    pub request: RequestId,
    /// Authoritative leader sequence.
    pub sequence: Sequence,
    /// Durability boundary reached before this acknowledgement.
    pub policy: AckPolicy,
}

/// Result of submitting or retrying a mutation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmitResult {
    /// The configured durability boundary was reached.
    Acknowledged(Ack),
    /// The leader is durable, but all-replica durability has not yet completed.
    PendingReplication {
        /// Request already durable at the leader.
        request: RequestId,
        /// Authoritative sequence assigned by the leader.
        sequence: Sequence,
    },
}

/// Leader-only read result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadResult {
    /// Current value, or `None` when absent.
    pub value: Option<Vec<u8>>,
    /// Highest mutation sequence applied by the leader.
    pub applied_through: Option<Sequence>,
}

/// Fixed finite laboratory configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config {
    /// Number of followers, excluding the leader.
    pub followers: NonZeroU16,
    /// Maximum unacknowledged records retained per follower.
    pub backlog_records: NonZeroUsize,
    /// Number of recent request outcomes retained per client.
    pub dedup_records_per_client: NonZeroUsize,
    /// Meaning of a successful client acknowledgement.
    pub ack_policy: AckPolicy,
}

/// Explicit fixed-leader replication failure modes.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Filesystem or journal I/O failed.
    Io(io::Error),
    /// A complete durable record is malformed or conflicts with existing history.
    CorruptJournal(&'static str),
    /// A client serial of zero was supplied.
    InvalidRequestId,
    /// A request ID was reused for a different operation.
    ConflictingRequestId {
        /// Reused request identity.
        request: RequestId,
    },
    /// The request precedes the finite retained dedup window and is refused.
    DedupHistoryExpired {
        /// Request identity that can no longer be proved a duplicate.
        request: RequestId,
        /// Durable high-water mark retained for this client.
        highest_seen: u64,
    },
    /// A follower has reached its bounded outstanding-record limit.
    BacklogFull {
        /// Saturated follower.
        follower: ReplicaId,
        /// Configured record bound.
        capacity: usize,
    },
    /// A follower received a gap instead of the next leader sequence.
    SequenceGap {
        /// Follower detecting the gap.
        follower: ReplicaId,
        /// Only sequence currently admissible.
        expected: Sequence,
        /// Out-of-order sequence received.
        received: Sequence,
    },
    /// A retransmission conflicts with a record already durable at this sequence.
    SequenceConflict {
        /// Follower holding conflicting content.
        follower: ReplicaId,
        /// Conflicting durable position.
        sequence: Sequence,
    },
    /// The requested replica is not configured.
    UnknownReplica(ReplicaId),
    /// Followers are not eligible read authorities in this increment.
    FollowerReadsUnsupported,
    /// This fixed-leader laboratory never promotes another replica.
    FailoverUnsupported,
    /// The transport rejected a message.
    Transport(TransportError),
    /// The leader sequence space is exhausted.
    SequenceExhausted,
    /// A mutation exceeds the finite journal record limit.
    RecordTooLarge,
    /// A prior append may have partially modified the journal; reopen is required.
    JournalPoisoned,
    /// The database path is not a recognized complete replica root.
    InvalidRoot(&'static str),
    /// Another process or cluster instance owns the replica root.
    Locked,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "journal I/O failed: {error}"),
            Self::CorruptJournal(message) => write!(f, "corrupt journal: {message}"),
            Self::InvalidRequestId => f.write_str("request serial must be non-zero"),
            Self::ConflictingRequestId { request } => write!(
                f,
                "request ID {request:?} conflicts with its durable operation"
            ),
            Self::DedupHistoryExpired {
                request,
                highest_seen,
            } => write!(
                f,
                "request ID {request:?} is outside the retained dedup window ending at {highest_seen}"
            ),
            Self::BacklogFull { follower, capacity } => write!(
                f,
                "replication backlog for {follower:?} reached {capacity} records"
            ),
            Self::SequenceGap {
                follower,
                expected,
                received,
            } => write!(
                f,
                "{follower:?} expected {expected:?}, received {received:?}"
            ),
            Self::SequenceConflict { follower, sequence } => write!(
                f,
                "{follower:?} has conflicting durable content at {sequence:?}"
            ),
            Self::UnknownReplica(replica) => write!(f, "unknown replica {replica:?}"),
            Self::FollowerReadsUnsupported => f.write_str("follower reads are unsupported"),
            Self::FailoverUnsupported => {
                f.write_str("failover is unsupported by the fixed-leader laboratory")
            }
            Self::Transport(error) => write!(f, "transport failed: {error}"),
            Self::SequenceExhausted => f.write_str("leader sequence space exhausted"),
            Self::RecordTooLarge => f.write_str("mutation exceeds the journal record limit"),
            Self::JournalPoisoned => f.write_str("journal is poisoned; reopen before continuing"),
            Self::InvalidRoot(message) => write!(f, "invalid replica root: {message}"),
            Self::Locked => f.write_str("replica root is already owned"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Transport(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<TransportError> for Error {
    fn from(error: TransportError) -> Self {
        Self::Transport(error)
    }
}

#[derive(Debug)]
struct ClientWindow {
    highest_seen: u64,
    retained: BTreeMap<u64, (Operation, Sequence)>,
}

fn remember_dedup(
    dedup: &mut BTreeMap<ClientId, ClientWindow>,
    capacity: usize,
    record: &Record,
) -> Result<(), Error> {
    let window = dedup
        .entry(record.request.client)
        .or_insert_with(|| ClientWindow {
            highest_seen: 0,
            retained: BTreeMap::new(),
        });
    if record.request.serial <= window.highest_seen {
        return Err(Error::CorruptJournal(
            "client request serial is not strictly increasing",
        ));
    }
    window.highest_seen = record.request.serial;
    window.retained.insert(
        record.request.serial,
        (record.operation.clone(), record.sequence),
    );
    while window.retained.len() > capacity {
        let oldest = *window
            .retained
            .first_key_value()
            .ok_or(Error::CorruptJournal("empty dedup window"))?
            .0;
        window.retained.remove(&oldest);
    }
    Ok(())
}

fn lookup_dedup(
    dedup: &BTreeMap<ClientId, ClientWindow>,
    request: RequestId,
    operation: &Operation,
) -> Result<Option<Sequence>, Error> {
    let Some(window) = dedup.get(&request.client) else {
        return Ok(None);
    };
    if let Some((known, sequence)) = window.retained.get(&request.serial) {
        if known != operation {
            return Err(Error::ConflictingRequestId { request });
        }
        return Ok(Some(*sequence));
    }
    if request.serial <= window.highest_seen {
        return Err(Error::DedupHistoryExpired {
            request,
            highest_seen: window.highest_seen,
        });
    }
    Ok(None)
}

#[derive(Debug)]
struct Node {
    id: ReplicaId,
    journal: Journal,
    state: BTreeMap<Vec<u8>, Vec<u8>>,
    applied_through: Option<Sequence>,
}

impl Node {
    fn open(id: ReplicaId, path: &Path, fresh: bool) -> Result<Self, Error> {
        let journal = Journal::open(path, fresh)?;
        let mut node = Self {
            id,
            journal,
            state: BTreeMap::new(),
            applied_through: None,
        };
        let records = node.journal.records().to_vec();
        for record in &records {
            node.apply(record);
        }
        Ok(node)
    }

    fn apply(&mut self, record: &Record) {
        match &record.operation {
            Operation::Put { key, value } => {
                self.state.insert(key.clone(), value.clone());
            }
            Operation::Delete { key } => {
                self.state.remove(key);
            }
        }
        self.applied_through = Some(record.sequence);
    }

    fn persist_follower(&mut self, record: &Record) -> Result<(), Error> {
        let expected = Sequence(
            self.journal
                .last_sequence()
                .map_or(1, |sequence| sequence.0.saturating_add(1)),
        );
        if record.sequence == expected {
            self.journal.append(record)?;
            self.apply(record);
            return Ok(());
        }
        if record.sequence.0 < expected.0 {
            let existing = self
                .journal
                .record(record.sequence)
                .ok_or(Error::CorruptJournal("missing prior sequence"))?;
            return if existing == record {
                Ok(())
            } else {
                Err(Error::SequenceConflict {
                    follower: self.id,
                    sequence: record.sequence,
                })
            };
        }
        Err(Error::SequenceGap {
            follower: self.id,
            expected,
            received: record.sequence,
        })
    }
}

#[derive(Debug)]
struct FollowerProgress {
    outstanding: VecDeque<Sequence>,
    acknowledged: BTreeSet<Sequence>,
}

/// Fixed-leader cluster driven explicitly through a transport.
#[derive(Debug)]
pub struct Cluster<T> {
    root: PathBuf,
    _lease: File,
    config: Config,
    leader: Node,
    followers: BTreeMap<ReplicaId, Node>,
    progress: BTreeMap<ReplicaId, FollowerProgress>,
    dedup: BTreeMap<ClientId, ClientWindow>,
    transport: T,
}

impl<T: Transport> Cluster<T> {
    /// Opens or creates a fixed cluster without deleting any existing data.
    ///
    /// # Errors
    ///
    /// Returns an error for I/O, corrupt history, incompatible follower history,
    /// or lag exceeding the configured bounded backlog.
    pub fn open(root: impl AsRef<Path>, config: Config, transport: T) -> Result<Self, Error> {
        let root = root.as_ref().to_path_buf();
        let (lease, fresh) = prepare_root(&root, config)?;
        let leader = Node::open(LEADER_ID, &root.join("replica-0"), fresh)?;
        let mut followers = BTreeMap::new();
        let mut progress = BTreeMap::new();
        for raw in 1..=config.followers.get() {
            let id = ReplicaId(raw);
            let node = Node::open(id, &root.join(format!("replica-{raw}")), fresh)?;
            if node.journal.last_sequence().map_or(0, |value| value.0)
                > leader.journal.last_sequence().map_or(0, |value| value.0)
            {
                return Err(Error::CorruptJournal("follower is ahead of fixed leader"));
            }
            let mut outstanding = VecDeque::new();
            let start = node
                .journal
                .last_sequence()
                .map_or(1, |value| value.0.saturating_add(1));
            let end = leader.journal.last_sequence().map_or(0, |value| value.0);
            for sequence in start..=end {
                outstanding.push_back(Sequence(sequence));
            }
            if outstanding.len() > config.backlog_records.get() {
                return Err(Error::BacklogFull {
                    follower: id,
                    capacity: config.backlog_records.get(),
                });
            }
            progress.insert(
                id,
                FollowerProgress {
                    outstanding,
                    acknowledged: BTreeSet::new(),
                },
            );
            followers.insert(id, node);
        }
        let mut cluster = Self {
            root,
            _lease: lease,
            config,
            leader,
            followers,
            progress,
            dedup: BTreeMap::new(),
            transport,
        };
        cluster.rebuild_dedup()?;
        if fresh {
            publish_ready(&cluster.root)?;
        }
        Ok(cluster)
    }

    fn rebuild_dedup(&mut self) -> Result<(), Error> {
        let records = self.leader.journal.records().to_vec();
        for record in &records {
            self.remember(record)?;
        }
        Ok(())
    }

    fn remember(&mut self, record: &Record) -> Result<(), Error> {
        remember_dedup(
            &mut self.dedup,
            self.config.dedup_records_per_client.get(),
            record,
        )
    }

    /// Submits a new mutation or safely retries a retained request.
    ///
    /// Backlog saturation is checked before leader persistence, so
    /// [`Error::BacklogFull`] is a definite rejection. Any returned
    /// [`SubmitResult::PendingReplication`] is already leader-durable.
    ///
    /// # Errors
    ///
    /// Returns typed errors for conflicting/expired request IDs, full backlog,
    /// sequence exhaustion, record size, transport, journal, or I/O failure.
    pub fn submit(
        &mut self,
        request: RequestId,
        operation: Operation,
    ) -> Result<SubmitResult, Error> {
        if request.serial == 0 {
            return Err(Error::InvalidRequestId);
        }
        if let Some(sequence) = lookup_dedup(&self.dedup, request, &operation)? {
            return Ok(self.result_for(request, sequence));
        }
        for (follower, state) in &self.progress {
            if state.outstanding.len() >= self.config.backlog_records.get() {
                return Err(Error::BacklogFull {
                    follower: *follower,
                    capacity: self.config.backlog_records.get(),
                });
            }
        }
        let next = match self.leader.journal.last_sequence() {
            None => 1,
            Some(sequence) => sequence.0.checked_add(1).ok_or(Error::SequenceExhausted)?,
        };
        let record = Record {
            sequence: Sequence(next),
            request,
            operation,
        };
        self.leader.journal.append(&record)?;
        self.leader.apply(&record);
        self.remember(&record)?;
        let follower_ids: Vec<_> = self.followers.keys().copied().collect();
        for follower in follower_ids {
            self.progress
                .get_mut(&follower)
                .ok_or(Error::UnknownReplica(follower))?
                .outstanding
                .push_back(record.sequence);
            let _ = self.transport.send(Envelope::Append {
                from: LEADER_ID,
                to: follower,
                record: record.clone(),
            });
        }
        Ok(self.result_for(request, record.sequence))
    }

    fn result_for(&self, request: RequestId, sequence: Sequence) -> SubmitResult {
        let durable = self.config.ack_policy == AckPolicy::LeaderDurable
            || self
                .progress
                .values()
                .all(|state| !state.outstanding.contains(&sequence));
        if durable {
            SubmitResult::Acknowledged(Ack {
                request,
                sequence,
                policy: self.config.ack_policy,
            })
        } else {
            SubmitResult::PendingReplication { request, sequence }
        }
    }

    /// Polls the current acknowledgement state of a retained request.
    ///
    /// # Errors
    ///
    /// Returns a conflict/expiry error under the same rules as [`Self::submit`].
    pub fn poll(
        &self,
        request: RequestId,
        operation: &Operation,
    ) -> Result<Option<SubmitResult>, Error> {
        Ok(lookup_dedup(&self.dedup, request, operation)?
            .map(|sequence| self.result_for(request, sequence)))
    }

    /// Delivers the next deterministic transport envelope, if any.
    ///
    /// # Errors
    ///
    /// Returns a typed follower-ordering, transport, or journal error.
    pub fn step(&mut self) -> Result<bool, Error> {
        let Some(envelope) = self.transport.receive()? else {
            return Ok(false);
        };
        match envelope {
            Envelope::Append { from, to, record } => {
                if from != LEADER_ID {
                    return Err(Error::FailoverUnsupported);
                }
                let follower = self
                    .followers
                    .get_mut(&to)
                    .ok_or(Error::UnknownReplica(to))?;
                follower.persist_follower(&record)?;
                let _ = self.transport.send(Envelope::Persisted {
                    from: to,
                    to: LEADER_ID,
                    sequence: record.sequence,
                });
            }
            Envelope::Persisted { from, to, sequence } => {
                if to != LEADER_ID {
                    return Err(Error::UnknownReplica(to));
                }
                let state = self
                    .progress
                    .get_mut(&from)
                    .ok_or(Error::UnknownReplica(from))?;
                if !state.outstanding.contains(&sequence) {
                    let leader_last = self.leader.journal.last_sequence().map_or(0, |last| last.0);
                    if sequence.0 > leader_last {
                        return Err(Error::CorruptJournal(
                            "persistence acknowledgement exceeds leader history",
                        ));
                    }
                    return Ok(true);
                }
                state.acknowledged.insert(sequence);
                while state
                    .outstanding
                    .front()
                    .is_some_and(|front| state.acknowledged.contains(front))
                {
                    let front = state
                        .outstanding
                        .pop_front()
                        .ok_or(Error::CorruptJournal("missing backlog head"))?;
                    state.acknowledged.remove(&front);
                }
            }
        }
        Ok(true)
    }

    /// Retransmits every currently outstanding record once.
    ///
    /// Transport refusal does not lose the leader-side bounded backlog.
    ///
    /// # Errors
    ///
    /// Returns an error only if durable leader history is internally missing.
    pub fn retransmit_outstanding(&mut self) -> Result<usize, Error> {
        let mut sent = 0;
        for (follower, state) in &self.progress {
            for sequence in &state.outstanding {
                let record = self
                    .leader
                    .journal
                    .record(*sequence)
                    .ok_or(Error::CorruptJournal("backlog record missing from leader"))?
                    .clone();
                if self
                    .transport
                    .send(Envelope::Append {
                        from: LEADER_ID,
                        to: *follower,
                        record,
                    })
                    .is_ok()
                {
                    sent += 1;
                }
            }
        }
        Ok(sent)
    }

    /// Reads state from the durable-and-applied fixed leader.
    #[must_use]
    pub fn read_leader(&self, key: &[u8]) -> ReadResult {
        ReadResult {
            value: self.leader.state.get(key).cloned(),
            applied_through: self.leader.applied_through,
        }
    }

    /// Refuses follower reads because this increment specifies leader-only reads.
    pub fn read_follower(&self, _replica: ReplicaId, _key: &[u8]) -> Result<ReadResult, Error> {
        Err(Error::FollowerReadsUnsupported)
    }

    /// Refuses all attempts to change the fixed leader.
    pub fn promote(&mut self, _replica: ReplicaId) -> Result<(), Error> {
        Err(Error::FailoverUnsupported)
    }

    /// Reopens one follower from its durable journal, preserving leader backlog.
    ///
    /// # Errors
    ///
    /// Returns I/O or corruption errors while reopening the follower.
    pub fn restart_follower(&mut self, replica: ReplicaId) -> Result<(), Error> {
        if replica == LEADER_ID {
            return Err(Error::FailoverUnsupported);
        }
        let node = Node::open(
            replica,
            &self.root.join(format!("replica-{}", replica.0)),
            false,
        )?;
        self.followers
            .insert(replica, node)
            .ok_or(Error::UnknownReplica(replica))?;
        Ok(())
    }

    /// Returns the number of durable records on a replica.
    pub fn durable_len(&self, replica: ReplicaId) -> Result<usize, Error> {
        if replica == LEADER_ID {
            return Ok(self.leader.journal.records().len());
        }
        self.followers
            .get(&replica)
            .map(|node| node.journal.records().len())
            .ok_or(Error::UnknownReplica(replica))
    }

    /// Returns outstanding logical replication records for one follower.
    pub fn backlog_len(&self, replica: ReplicaId) -> Result<usize, Error> {
        self.progress
            .get(&replica)
            .map(|state| state.outstanding.len())
            .ok_or(Error::UnknownReplica(replica))
    }

    /// Returns out-of-order persistence acknowledgements buffered for a follower.
    ///
    /// This count is always bounded by that follower's replication backlog.
    pub fn buffered_ack_len(&self, replica: ReplicaId) -> Result<usize, Error> {
        self.progress
            .get(&replica)
            .map(|state| state.acknowledged.len())
            .ok_or(Error::UnknownReplica(replica))
    }

    /// Borrows the transport for deterministic fault scheduling.
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }
}

const OWNER_MARKER: &[u8] = b"STRREP20";
const IDENTITY_LIMIT: u64 = 256;

fn prepare_root(path: &Path, config: Config) -> Result<(File, bool), Error> {
    let fresh = match fs::create_dir(path) {
        Ok(()) => true,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
        Err(error) => return Err(error.into()),
    };
    if !fresh && !fs::symlink_metadata(path)?.file_type().is_dir() {
        return Err(Error::InvalidRoot("path is not a directory"));
    }
    if fresh {
        sync_parent(path)?;
    }
    let owner_path = path.join("OWNER");
    let mut owner = if fresh {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&owner_path)?
    } else {
        require_regular(&owner_path)?;
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&owner_path)?
    };
    owner.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => Error::Locked,
        TryLockError::Error(error) => Error::Io(error),
    })?;
    if fresh {
        owner.write_all(OWNER_MARKER)?;
        owner.sync_all()?;
    } else {
        let mut marker = [0_u8; OWNER_MARKER.len()];
        if owner.metadata()?.len()
            != u64::try_from(OWNER_MARKER.len())
                .map_err(|_| Error::InvalidRoot("owner length overflow"))?
        {
            return Err(Error::InvalidRoot("bad owner marker length"));
        }
        owner.read_exact(&mut marker)?;
        if marker != OWNER_MARKER {
            return Err(Error::InvalidRoot("unsupported owner marker"));
        }
    }

    let identity_path = path.join("IDENTITY");
    let expected = identity(config);
    if fresh {
        let mut identity = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&identity_path)?;
        identity.write_all(expected.as_bytes())?;
        identity.sync_all()?;
        File::open(path)?.sync_all()?;
    } else {
        require_regular(&identity_path)?;
        let metadata = fs::metadata(&identity_path)?;
        if metadata.len() > IDENTITY_LIMIT {
            return Err(Error::InvalidRoot("identity exceeds limit"));
        }
        let bytes = fs::read(&identity_path)?;
        let mut ready = expected.into_bytes();
        ready.extend_from_slice(b"READY\n");
        if bytes != ready {
            return Err(Error::InvalidRoot(
                "identity is incompatible or initialization is incomplete",
            ));
        }
        let expected_entries = usize::from(config.followers.get()) + 3;
        if fs::read_dir(path)?.count() != expected_entries {
            return Err(Error::InvalidRoot("unknown or missing root entries"));
        }
    }
    Ok((owner, fresh))
}

fn identity(config: Config) -> String {
    let ack = match config.ack_policy {
        AckPolicy::LeaderDurable => "leader",
        AckPolicy::AllReplicasDurable => "all",
    };
    format!(
        "STRATUM-REPLICA-v1\nfollowers={}\ndedup={}\nack={ack}\n",
        config.followers, config.dedup_records_per_client
    )
}

fn publish_ready(path: &Path) -> Result<(), Error> {
    let mut identity = OpenOptions::new()
        .append(true)
        .open(path.join("IDENTITY"))?;
    identity.write_all(b"READY\n")?;
    identity.sync_all()?;
    File::open(path)?.sync_all()?;
    Ok(())
}

fn require_regular(path: &Path) -> Result<(), Error> {
    if !fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(Error::InvalidRoot("expected regular managed file"));
    }
    Ok(())
}

fn sync_parent(path: &Path) -> Result<(), Error> {
    File::open(
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?
    .sync_all()?;
    Ok(())
}
