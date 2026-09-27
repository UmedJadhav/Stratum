//! A bounded, deterministic, three-node Raft learning implementation.
//!
//! The crate deliberately owns no sockets or threads. Callers drive time and
//! delivery through [`Cluster`], which makes partitions, loss, duplication,
//! reordering and restart schedules repeatable. Every message that depends on a
//! stable-state change is emitted only after [`Storage::save`] succeeds.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod storage;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::path::Path;

pub use storage::{FileStorage, MemoryStorage, Storage};

/// The fixed number of members in this laboratory.
pub const NODE_COUNT: usize = 3;
/// A quorum in the fixed three-member configuration.
pub const QUORUM: usize = 2;
/// Finite per-leader outstanding read-barrier bound.
pub const MAX_READ_BARRIERS: usize = 64;
/// Maximum retained suffix entries in one node.
pub const MAX_LOG_ENTRIES: usize = 4_096;
/// Maximum key bytes in one command.
pub const MAX_KEY_BYTES: usize = 4 * 1_024;
/// Maximum value bytes in one command.
pub const MAX_VALUE_BYTES: usize = 1_024 * 1_024;
/// Maximum encoded snapshot bytes staged by a follower.
pub const MAX_SNAPSHOT_BYTES: usize = 16 * 1_024 * 1_024;
/// Maximum aggregate command/state bytes retained by one node.
pub const MAX_DURABLE_BYTES: usize = 24 * 1_024 * 1_024;
/// Maximum undrained messages retained by one node.
pub const MAX_OUTBOX_MESSAGES: usize = 256;
/// Maximum retained diagnostic events per node.
pub const MAX_TRACE_EVENTS: usize = 1_024;

/// Stable member identity. Only values zero through two are accepted.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NodeId(u8);

impl NodeId {
    /// Constructs a member identity in the fixed configuration.
    pub fn new(value: u8) -> Result<Self, Error> {
        if usize::from(value) < NODE_COUNT {
            Ok(Self(value))
        } else {
            Err(Error::UnknownNode(value))
        }
    }

    /// Returns the integer identity.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    fn all() -> [Self; NODE_COUNT] {
        [Self(0), Self(1), Self(2)]
    }
}

/// Monotonically increasing election epoch.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct Term(pub u64);

/// One-based replicated-log position; zero denotes the point before the log.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct LogIndex(pub u64);

/// Stable client request identity used to make retries idempotent.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RequestId {
    /// Client namespace.
    pub client: u64,
    /// Non-zero serial chosen by that client.
    pub serial: u64,
}

impl RequestId {
    /// Creates a request identity.
    pub fn new(client: u64, serial: u64) -> Result<Self, Error> {
        if serial == 0 {
            Err(Error::InvalidRequestId)
        } else {
            Ok(Self { client, serial })
        }
    }
}

/// Deterministic state-machine command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Command {
    /// Replace a key's value.
    Put(Vec<u8>, Vec<u8>),
    /// Remove a key.
    Delete(Vec<u8>),
    /// Establish leadership in the leader's current term.
    Noop,
}

/// One immutable Raft log entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    /// Term in which the leader created this entry.
    pub term: Term,
    /// Client identity, absent only for an internal no-op.
    pub request: Option<RequestId>,
    /// Replicated command.
    pub command: Command,
}

/// Durable snapshot identity and materialized state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Snapshot {
    /// Highest included committed log position.
    pub last_index: LogIndex,
    /// Term of `last_index`.
    pub last_term: Term,
    /// Deterministic identity covering metadata and payload.
    pub identity: u64,
    /// Materialized key/value state.
    pub state: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Committed request results needed for retry deduplication.
    pub dedup: BTreeMap<RequestId, (Command, LogIndex)>,
}

impl Snapshot {
    fn empty() -> Self {
        let mut snapshot = Self {
            last_index: LogIndex(0),
            last_term: Term(0),
            identity: 0,
            state: BTreeMap::new(),
            dedup: BTreeMap::new(),
        };
        snapshot.identity = snapshot_identity(&snapshot);
        snapshot
    }
}

/// State that Raft requires to survive a crash before related messages.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DurableState {
    /// Highest observed term.
    pub current_term: Term,
    /// Candidate voted for in `current_term`, if any.
    pub voted_for: Option<NodeId>,
    /// Snapshot prefix.
    pub snapshot: Snapshot,
    /// Entries strictly after `snapshot.last_index`.
    pub log: Vec<Entry>,
}

impl Default for DurableState {
    fn default() -> Self {
        Self {
            current_term: Term(0),
            voted_for: None,
            snapshot: Snapshot::empty(),
            log: Vec::new(),
        }
    }
}

/// Current volatile server role.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    /// Passive member.
    Follower,
    /// Election participant.
    Candidate,
    /// Elected log authority for one term.
    Leader,
}

/// A protocol message. Terms are carried by every variant for stale fencing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    /// Request a vote after durably incrementing term and voting for self.
    RequestVote {
        /// Candidate term.
        term: Term,
        /// Candidate identity.
        candidate: NodeId,
        /// Candidate's final log index.
        last_index: LogIndex,
        /// Candidate's final log term.
        last_term: Term,
    },
    /// Vote response.
    VoteResponse {
        /// Responder term.
        term: Term,
        /// Whether the vote was durably granted.
        granted: bool,
    },
    /// Replicate entries or perform a heartbeat/read barrier.
    AppendEntries {
        /// Leader term.
        term: Term,
        /// Leader identity.
        leader: NodeId,
        /// Entry immediately preceding `entries`.
        prev_index: LogIndex,
        /// Term at `prev_index`.
        prev_term: Term,
        /// Consecutive entries after `prev_index`.
        entries: Vec<Entry>,
        /// Highest index known committed by the leader.
        leader_commit: LogIndex,
        /// Optional explicit read-barrier round.
        read_context: Option<u64>,
    },
    /// Append outcome and conflict hint.
    AppendResponse {
        /// Responder term.
        term: Term,
        /// Whether the prefix matched and new entries are durable.
        success: bool,
        /// Highest matching durable position on success.
        match_index: LogIndex,
        /// Next index the follower can plausibly accept on rejection.
        conflict_index: LogIndex,
        /// Echoed read round only for a successful current-term append.
        read_context: Option<u64>,
    },
    /// One bounded chunk of a snapshot installation.
    InstallSnapshot {
        /// Leader term.
        term: Term,
        /// Leader identity.
        leader: NodeId,
        /// Snapshot index.
        last_index: LogIndex,
        /// Snapshot term.
        last_term: Term,
        /// Whole-snapshot identity.
        identity: u64,
        /// Byte offset of this chunk.
        offset: usize,
        /// Bounded payload chunk.
        data: Vec<u8>,
        /// Whether this is the final chunk.
        done: bool,
    },
    /// Snapshot progress response.
    SnapshotResponse {
        /// Responder term.
        term: Term,
        /// Snapshot identity being acknowledged.
        identity: u64,
        /// Next requested byte offset.
        next_offset: usize,
        /// Whether installation completed durably.
        installed: bool,
    },
}

impl Message {
    fn term(&self) -> Term {
        match self {
            Self::RequestVote { term, .. }
            | Self::VoteResponse { term, .. }
            | Self::AppendEntries { term, .. }
            | Self::AppendResponse { term, .. }
            | Self::InstallSnapshot { term, .. }
            | Self::SnapshotResponse { term, .. } => *term,
        }
    }
}

/// Addressed deterministic-network message.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Envelope {
    /// Sender.
    pub from: NodeId,
    /// Recipient.
    pub to: NodeId,
    /// Protocol body.
    pub message: Message,
}

/// Inspectable ordering events emitted by a node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TraceEvent {
    /// Stable state completed before dependent output.
    Persist {
        /// Persisted term.
        term: Term,
        /// Persisted log tail.
        last_index: LogIndex,
        /// Short reason for the transition.
        reason: &'static str,
    },
    /// A protocol message became deliverable.
    Send {
        /// Recipient.
        to: NodeId,
        /// Message class.
        kind: &'static str,
    },
    /// A committed entry was applied.
    Apply {
        /// Applied position.
        index: LogIndex,
    },
    /// A stale leader/candidate was fenced.
    StaleTerm {
        /// Rejected term.
        received: Term,
        /// Local durable term.
        current: Term,
    },
}

/// Successful committed mutation result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Commit {
    /// Original request identity.
    pub request: RequestId,
    /// Authoritative log position.
    pub index: LogIndex,
}

/// Result of proposing or retrying a mutation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProposeResult {
    /// The same request and command are already committed.
    Committed(Commit),
    /// The request occupies this durable leader-log position but lacks commit.
    Pending(LogIndex),
}

/// Token for an explicit quorum-confirmed read barrier.
#[derive(Debug, Eq, PartialEq)]
pub struct ReadToken {
    leader: NodeId,
    term: Term,
    context: u64,
}

/// Errors are fail-closed; none imply client success.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Stable storage failed.
    Io(std::io::Error),
    /// Encoded stable state or snapshot is malformed.
    Corrupt(&'static str),
    /// Identity is outside fixed membership.
    UnknownNode(u8),
    /// Request serial zero is reserved.
    InvalidRequestId,
    /// Operation requires the current leader.
    NotLeader,
    /// A request identity was reused for different content.
    ConflictingRequestId(RequestId),
    /// Arithmetic would overflow a protocol counter.
    Exhausted(&'static str),
    /// A read barrier is not yet safe to serve.
    ReadNotReady,
    /// The caller has not consumed earlier read barriers.
    ReadBarrierLimit,
    /// A stable-state write failed; reopen before any further authority action.
    Poisoned,
    /// A finite teaching bound would be exceeded.
    LimitExceeded(&'static str),
    /// Snapshot chunk exceeds the configured bound.
    SnapshotChunkTooLarge,
    /// Snapshot chunk does not continue the staged install.
    SnapshotChunkMismatch,
    /// Requested compaction point is not fully applied and committed.
    SnapshotNotApplied,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "stable storage failed: {error}"),
            Self::Corrupt(message) => write!(f, "corrupt durable state: {message}"),
            Self::UnknownNode(id) => write!(f, "node {id} is outside fixed membership"),
            Self::InvalidRequestId => f.write_str("request serial must be non-zero"),
            Self::NotLeader => f.write_str("operation requires the current leader"),
            Self::ConflictingRequestId(id) => write!(f, "request {id:?} has different content"),
            Self::Exhausted(counter) => write!(f, "{counter} exhausted"),
            Self::ReadNotReady => f.write_str("read barrier has not reached a quorum"),
            Self::ReadBarrierLimit => f.write_str("outstanding read barrier limit reached"),
            Self::Poisoned => {
                f.write_str("node is poisoned after a failed stable write; reopen it")
            }
            Self::LimitExceeded(resource) => write!(f, "{resource} limit exceeded"),
            Self::SnapshotChunkTooLarge => f.write_str("snapshot chunk exceeds configured bound"),
            Self::SnapshotChunkMismatch => {
                f.write_str("snapshot chunk does not match staged install")
            }
            Self::SnapshotNotApplied => f.write_str("snapshot point is not committed and applied"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

#[derive(Debug)]
struct SnapshotInstall {
    identity: u64,
    last_index: LogIndex,
    last_term: Term,
    bytes: Vec<u8>,
}

/// One crash-recoverable Raft member.
#[derive(Debug)]
pub struct Node<S: Storage> {
    id: NodeId,
    storage: S,
    durable: DurableState,
    role: Role,
    leader: Option<NodeId>,
    commit_index: LogIndex,
    last_applied: LogIndex,
    state: BTreeMap<Vec<u8>, Vec<u8>>,
    dedup: BTreeMap<RequestId, (Command, LogIndex)>,
    votes: BTreeSet<NodeId>,
    next_index: [LogIndex; NODE_COUNT],
    match_index: [LogIndex; NODE_COUNT],
    read_acks: BTreeMap<u64, BTreeSet<NodeId>>,
    next_read_context: u64,
    install: Option<SnapshotInstall>,
    snapshot_chunk_bytes: usize,
    outbox: VecDeque<Envelope>,
    trace: VecDeque<TraceEvent>,
    trace_dropped: u64,
    poisoned: bool,
}

impl<S: Storage> Node<S> {
    /// Opens or recovers a node from its storage adapter.
    pub fn open(id: NodeId, mut storage: S, snapshot_chunk_bytes: usize) -> Result<Self, Error> {
        if snapshot_chunk_bytes == 0 || snapshot_chunk_bytes > MAX_SNAPSHOT_BYTES {
            return Err(Error::SnapshotChunkTooLarge);
        }
        let durable = storage.load()?.unwrap_or_default();
        validate_durable(&durable)?;
        let last = last_index_of(&durable);
        let mut node = Self {
            id,
            storage,
            durable,
            role: Role::Follower,
            leader: None,
            commit_index: LogIndex(0),
            last_applied: LogIndex(0),
            state: BTreeMap::new(),
            dedup: BTreeMap::new(),
            votes: BTreeSet::new(),
            next_index: [next_index(last)?; NODE_COUNT],
            match_index: [LogIndex(0); NODE_COUNT],
            read_acks: BTreeMap::new(),
            next_read_context: 1,
            install: None,
            snapshot_chunk_bytes,
            outbox: VecDeque::new(),
            trace: VecDeque::new(),
            trace_dropped: 0,
            poisoned: false,
        };
        node.restore_snapshot();
        Ok(node)
    }

    /// Member identity.
    #[must_use]
    pub const fn id(&self) -> NodeId {
        self.id
    }

    /// Durable current term.
    #[must_use]
    pub const fn term(&self) -> Term {
        self.durable.current_term
    }

    /// Current role.
    #[must_use]
    pub const fn role(&self) -> Role {
        self.role
    }

    /// Current known leader, if any.
    #[must_use]
    pub const fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    /// Highest locally committed position.
    #[must_use]
    pub const fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    /// Highest applied position.
    #[must_use]
    pub const fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    /// Read-only materialized state for tests and demos.
    #[must_use]
    pub fn value(&self, key: &[u8]) -> Option<&[u8]> {
        self.state.get(key).map(Vec::as_slice)
    }

    /// Durable state for invariant inspection.
    #[must_use]
    pub const fn durable_state(&self) -> &DurableState {
        &self.durable
    }

    /// Takes accumulated ordering evidence.
    pub fn take_trace(&mut self) -> Vec<TraceEvent> {
        self.trace.drain(..).collect()
    }

    /// Number of oldest diagnostic events discarded to preserve the trace bound.
    #[must_use]
    pub const fn dropped_trace_events(&self) -> u64 {
        self.trace_dropped
    }

    /// Takes all newly emitted messages.
    pub fn take_outbox(&mut self) -> Vec<Envelope> {
        self.outbox.drain(..).collect()
    }

    /// Starts an election, durably recording term and self-vote first.
    pub fn start_election(&mut self) -> Result<(), Error> {
        self.ensure_healthy()?;
        self.role = Role::Candidate;
        self.leader = None;
        self.durable.current_term = Term(
            self.durable
                .current_term
                .0
                .checked_add(1)
                .ok_or(Error::Exhausted("term"))?,
        );
        self.durable.voted_for = Some(self.id);
        self.votes.clear();
        self.votes.insert(self.id);
        self.persist("start election")?;
        let (last_index, last_term) = self.last_log();
        let id = self.id;
        for peer in NodeId::all().into_iter().filter(|peer| *peer != id) {
            self.send(
                peer,
                Message::RequestVote {
                    term: self.term(),
                    candidate: self.id,
                    last_index,
                    last_term,
                },
            )?;
        }
        Ok(())
    }

    /// Proposes or retries a client mutation on the leader.
    pub fn propose(
        &mut self,
        request: RequestId,
        command: Command,
    ) -> Result<ProposeResult, Error> {
        self.ensure_healthy()?;
        if self.role != Role::Leader {
            return Err(Error::NotLeader);
        }
        if command == Command::Noop {
            return Err(Error::Corrupt("clients cannot propose no-op"));
        }
        validate_command(&command)?;
        if let Some((known, index)) = self.find_request(request) {
            if known != &command {
                return Err(Error::ConflictingRequestId(request));
            }
            return Ok(if index <= self.commit_index {
                ProposeResult::Committed(Commit { request, index })
            } else {
                self.broadcast_append(None)?;
                ProposeResult::Pending(index)
            });
        }
        ensure_additional_bytes(&self.durable, command_bytes(&command)?)?;
        self.push_entry(Entry {
            term: self.term(),
            request: Some(request),
            command,
        })?;
        self.persist("append proposal")?;
        let index = last_index_of(&self.durable);
        self.match_index[usize::from(self.id.get())] = index;
        self.broadcast_append(None)?;
        Ok(ProposeResult::Pending(index))
    }

    /// Begins a linearizable read barrier by contacting a quorum in this term.
    pub fn begin_read(&mut self) -> Result<ReadToken, Error> {
        self.ensure_healthy()?;
        if self.role != Role::Leader || !self.has_committed_current_term() {
            return Err(Error::ReadNotReady);
        }
        if self.read_acks.len() >= MAX_READ_BARRIERS {
            return Err(Error::ReadBarrierLimit);
        }
        let context = self.next_read_context;
        self.next_read_context = self
            .next_read_context
            .checked_add(1)
            .ok_or(Error::Exhausted("read context"))?;
        self.read_acks.insert(context, BTreeSet::from([self.id]));
        self.broadcast_append(Some(context))?;
        Ok(ReadToken {
            leader: self.id,
            term: self.term(),
            context,
        })
    }

    /// Retransmits replication/heartbeat state to every follower.
    ///
    /// This is the deterministic driver's explicit stand-in for a timer tick.
    pub fn replicate(&mut self) -> Result<(), Error> {
        self.ensure_healthy()?;
        if self.role != Role::Leader {
            return Err(Error::NotLeader);
        }
        self.broadcast_append(None)
    }

    /// Serves a read only after the matching current-term quorum barrier.
    pub fn read(&mut self, token: &ReadToken, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.ensure_healthy()?;
        let ready = self.role == Role::Leader
            && token.leader == self.id
            && token.term == self.term()
            && self
                .read_acks
                .get(&token.context)
                .is_some_and(|acks| acks.len() >= QUORUM);
        if ready {
            self.read_acks.remove(&token.context);
            Ok(self.state.get(key).cloned())
        } else {
            Err(Error::ReadNotReady)
        }
    }

    /// Handles one delivered message.
    pub fn handle(&mut self, from: NodeId, message: Message) -> Result<(), Error> {
        self.ensure_healthy()?;
        if message.term() > self.term() {
            self.become_follower(message.term(), None, "observe higher term")?;
        } else if message.term() < self.term() {
            self.record_trace(TraceEvent::StaleTerm {
                received: message.term(),
                current: self.term(),
            });
            self.reject_stale(from, &message)?;
            return Ok(());
        }
        match message {
            Message::RequestVote {
                term,
                candidate,
                last_index,
                last_term,
            } => self.handle_vote_request(from, term, candidate, last_index, last_term),
            Message::VoteResponse { term, granted } => {
                self.handle_vote_response(from, term, granted)
            }
            Message::AppendEntries {
                term,
                leader,
                prev_index,
                prev_term,
                entries,
                leader_commit,
                read_context,
            } => self.handle_append(
                from,
                term,
                leader,
                prev_index,
                prev_term,
                entries,
                leader_commit,
                read_context,
            ),
            Message::AppendResponse {
                term,
                success,
                match_index,
                conflict_index,
                read_context,
            } => self.handle_append_response(
                from,
                term,
                success,
                match_index,
                conflict_index,
                read_context,
            ),
            Message::InstallSnapshot {
                term,
                leader,
                last_index,
                last_term,
                identity,
                offset,
                data,
                done,
            } => self.handle_snapshot(
                from, term, leader, last_index, last_term, identity, offset, data, done,
            ),
            Message::SnapshotResponse {
                term,
                identity,
                next_offset,
                installed,
            } => self.handle_snapshot_response(from, term, identity, next_offset, installed),
        }
    }

    /// Creates and durably installs a snapshot through the applied commit point.
    pub fn compact(&mut self) -> Result<Snapshot, Error> {
        self.ensure_healthy()?;
        if self.last_applied != self.commit_index || self.commit_index.0 == 0 {
            return Err(Error::SnapshotNotApplied);
        }
        let last_term = self
            .term_at(self.commit_index)
            .ok_or(Error::Corrupt("commit index missing"))?;
        let mut snapshot = Snapshot {
            last_index: self.commit_index,
            last_term,
            identity: 0,
            state: self.state.clone(),
            dedup: self.dedup.clone(),
        };
        snapshot.identity = snapshot_identity(&snapshot);
        let remove = usize::try_from(
            self.commit_index
                .0
                .checked_sub(self.durable.snapshot.last_index.0)
                .ok_or(Error::Corrupt("snapshot moved backwards"))?,
        )
        .map_err(|_| Error::Corrupt("snapshot prefix too large"))?;
        self.durable.log.drain(..remove);
        self.durable.snapshot = snapshot.clone();
        self.persist("install local snapshot")?;
        Ok(snapshot)
    }

    fn restore_snapshot(&mut self) {
        self.state.clone_from(&self.durable.snapshot.state);
        self.dedup.clone_from(&self.durable.snapshot.dedup);
        self.commit_index = self.durable.snapshot.last_index;
        self.last_applied = self.durable.snapshot.last_index;
    }

    fn persist(&mut self, reason: &'static str) -> Result<(), Error> {
        if let Err(error) = self.storage.save(&self.durable) {
            self.poisoned = true;
            return Err(error);
        }
        self.record_trace(TraceEvent::Persist {
            term: self.term(),
            last_index: last_index_of(&self.durable),
            reason,
        });
        Ok(())
    }

    fn ensure_healthy(&self) -> Result<(), Error> {
        if self.poisoned {
            Err(Error::Poisoned)
        } else {
            Ok(())
        }
    }

    fn push_entry(&mut self, entry: Entry) -> Result<(), Error> {
        if self.durable.log.len() >= MAX_LOG_ENTRIES {
            return Err(Error::LimitExceeded("retained log entries"));
        }
        self.durable.log.push(entry);
        Ok(())
    }

    fn send(&mut self, to: NodeId, message: Message) -> Result<(), Error> {
        if self.outbox.len() >= MAX_OUTBOX_MESSAGES {
            return Err(Error::LimitExceeded("node outbox"));
        }
        let kind = match &message {
            Message::RequestVote { .. } => "request-vote",
            Message::VoteResponse { .. } => "vote-response",
            Message::AppendEntries { .. } => "append-entries",
            Message::AppendResponse { .. } => "append-response",
            Message::InstallSnapshot { .. } => "install-snapshot",
            Message::SnapshotResponse { .. } => "snapshot-response",
        };
        self.record_trace(TraceEvent::Send { to, kind });
        self.outbox.push_back(Envelope {
            from: self.id,
            to,
            message,
        });
        Ok(())
    }

    fn record_trace(&mut self, event: TraceEvent) {
        if self.trace.len() == MAX_TRACE_EVENTS {
            self.trace.pop_front();
            self.trace_dropped = self.trace_dropped.saturating_add(1);
        }
        self.trace.push_back(event);
    }

    fn become_follower(
        &mut self,
        term: Term,
        leader: Option<NodeId>,
        reason: &'static str,
    ) -> Result<(), Error> {
        if term > self.term() {
            self.durable.current_term = term;
            self.durable.voted_for = None;
            self.persist(reason)?;
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.read_acks.clear();
        Ok(())
    }

    fn handle_vote_request(
        &mut self,
        from: NodeId,
        term: Term,
        candidate: NodeId,
        last_index: LogIndex,
        last_term: Term,
    ) -> Result<(), Error> {
        let local = self.last_log();
        let up_to_date = (last_term, last_index) >= (local.1, local.0);
        let may_vote =
            self.durable.voted_for.is_none() || self.durable.voted_for == Some(candidate);
        let granted = term == self.term() && may_vote && up_to_date;
        if granted && self.durable.voted_for != Some(candidate) {
            self.durable.voted_for = Some(candidate);
            self.persist("grant vote")?;
        }
        self.send(
            from,
            Message::VoteResponse {
                term: self.term(),
                granted,
            },
        )?;
        Ok(())
    }

    fn handle_vote_response(
        &mut self,
        from: NodeId,
        term: Term,
        granted: bool,
    ) -> Result<(), Error> {
        if self.role != Role::Candidate || term != self.term() || !granted {
            return Ok(());
        }
        self.votes.insert(from);
        if self.votes.len() >= QUORUM {
            self.become_leader()?;
        }
        Ok(())
    }

    fn become_leader(&mut self) -> Result<(), Error> {
        if self.durable.log.len() >= MAX_LOG_ENTRIES {
            return Err(Error::LimitExceeded("retained log entries"));
        }
        self.role = Role::Leader;
        self.leader = Some(self.id);
        let next = next_index(last_index_of(&self.durable))?;
        self.next_index.fill(next);
        self.match_index.fill(LogIndex(0));
        self.match_index[usize::from(self.id.get())] = last_index_of(&self.durable);
        self.push_entry(Entry {
            term: self.term(),
            request: None,
            command: Command::Noop,
        })?;
        self.persist("leader no-op")?;
        let last = last_index_of(&self.durable);
        self.match_index[usize::from(self.id.get())] = last;
        self.broadcast_append(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append(
        &mut self,
        from: NodeId,
        term: Term,
        leader: NodeId,
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<Entry>,
        leader_commit: LogIndex,
        read_context: Option<u64>,
    ) -> Result<(), Error> {
        self.role = Role::Follower;
        self.leader = Some(leader);
        if term != self.term() || self.term_at(prev_index) != Some(prev_term) {
            let conflict_index = self.conflict_hint(prev_index);
            self.send(
                from,
                Message::AppendResponse {
                    term: self.term(),
                    success: false,
                    match_index: LogIndex(0),
                    conflict_index,
                    read_context: None,
                },
            )?;
            return Ok(());
        }

        let mut index = prev_index;
        if entries.len() > MAX_LOG_ENTRIES {
            return Err(Error::LimitExceeded("append entries"));
        }
        let mut candidate_log = self.durable.log.clone();
        for entry in entries {
            validate_entry(&entry)?;
            index = next_index(index)?;
            let relative = index
                .0
                .checked_sub(self.durable.snapshot.last_index.0 + 1)
                .ok_or(Error::Corrupt("cannot append before snapshot"))?;
            let offset = usize::try_from(relative).map_err(|_| Error::Corrupt("log too large"))?;
            match candidate_log.get(offset) {
                Some(existing) if existing.term == entry.term => {
                    if existing != &entry {
                        return Err(Error::Corrupt("same index and term have different entries"));
                    }
                }
                Some(_) => {
                    candidate_log.truncate(offset);
                    candidate_log.push(entry);
                }
                None => {
                    if offset != candidate_log.len() {
                        return Err(Error::Corrupt("append created a gap"));
                    }
                    candidate_log.push(entry);
                }
            }
        }
        let candidate = DurableState {
            current_term: self.durable.current_term,
            voted_for: self.durable.voted_for,
            snapshot: self.durable.snapshot.clone(),
            log: candidate_log,
        };
        validate_durable(&candidate)?;
        if candidate.log != self.durable.log {
            self.durable = candidate;
            self.persist("append follower entries")?;
        }
        let matched = index.max(prev_index);
        let learned_commit = leader_commit.min(matched);
        if learned_commit > self.commit_index {
            // A matching prefix says nothing about an unmatched local suffix,
            // and delayed shorter exchanges never move commit backwards.
            self.commit_index = learned_commit;
            self.apply_committed()?;
        }
        self.send(
            from,
            Message::AppendResponse {
                term: self.term(),
                success: true,
                match_index: matched,
                conflict_index: next_index(matched)?,
                read_context,
            },
        )?;
        Ok(())
    }

    fn handle_append_response(
        &mut self,
        from: NodeId,
        term: Term,
        success: bool,
        match_index: LogIndex,
        conflict_index: LogIndex,
        read_context: Option<u64>,
    ) -> Result<(), Error> {
        if self.role != Role::Leader || term != self.term() {
            return Ok(());
        }
        if match_index > last_index_of(&self.durable) {
            return Err(Error::Corrupt("append response exceeds leader log"));
        }
        let peer = usize::from(from.get());
        if success {
            self.match_index[peer] = self.match_index[peer].max(match_index);
            self.next_index[peer] = next_index(self.match_index[peer])?;
            if let Some(context) = read_context
                && let Some(acks) = self.read_acks.get_mut(&context)
            {
                acks.insert(from);
            }
            self.advance_commit()?;
        } else {
            self.next_index[peer] = conflict_index.max(LogIndex(1));
            self.send_replication(from, None)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_snapshot(
        &mut self,
        from: NodeId,
        term: Term,
        leader: NodeId,
        last_index: LogIndex,
        last_term: Term,
        identity: u64,
        offset: usize,
        data: Vec<u8>,
        done: bool,
    ) -> Result<(), Error> {
        if data.len() > self.snapshot_chunk_bytes {
            return Err(Error::SnapshotChunkTooLarge);
        }
        self.role = Role::Follower;
        self.leader = Some(leader);
        if term != self.term() {
            return Ok(());
        }
        if offset == 0 {
            self.install = Some(SnapshotInstall {
                identity,
                last_index,
                last_term,
                bytes: Vec::new(),
            });
        }
        let staged = self.install.as_mut().ok_or(Error::SnapshotChunkMismatch)?;
        if staged.identity != identity
            || staged.last_index != last_index
            || staged.last_term != last_term
            || staged.bytes.len() != offset
        {
            return Err(Error::SnapshotChunkMismatch);
        }
        let staged_len = staged
            .bytes
            .len()
            .checked_add(data.len())
            .ok_or(Error::LimitExceeded("snapshot staging bytes"))?;
        if staged_len > MAX_SNAPSHOT_BYTES {
            return Err(Error::LimitExceeded("snapshot staging bytes"));
        }
        staged.bytes.extend_from_slice(&data);
        let next_offset = staged.bytes.len();
        let mut installed = false;
        if done {
            let decoded = storage::decode_snapshot(&staged.bytes)?;
            if decoded.identity != identity
                || decoded.last_index != last_index
                || decoded.last_term != last_term
                || snapshot_identity(&decoded) != identity
            {
                return Err(Error::Corrupt("snapshot identity mismatch"));
            }
            if decoded.last_index > self.last_applied {
                let suffix = if self.term_at(decoded.last_index) == Some(decoded.last_term) {
                    self.entries_after(decoded.last_index)?.to_vec()
                } else {
                    Vec::new()
                };
                self.durable.snapshot = decoded;
                self.durable.log = suffix;
                self.persist("install received snapshot")?;
                self.restore_snapshot();
            }
            self.install = None;
            installed = true;
        }
        self.send(
            from,
            Message::SnapshotResponse {
                term: self.term(),
                identity,
                next_offset,
                installed,
            },
        )?;
        Ok(())
    }

    fn handle_snapshot_response(
        &mut self,
        from: NodeId,
        term: Term,
        identity: u64,
        next_offset: usize,
        installed: bool,
    ) -> Result<(), Error> {
        if self.role != Role::Leader
            || term != self.term()
            || identity != self.durable.snapshot.identity
        {
            return Ok(());
        }
        if installed {
            let peer = usize::from(from.get());
            self.match_index[peer] = self.durable.snapshot.last_index;
            self.next_index[peer] = next_index(self.durable.snapshot.last_index)?;
            self.send_replication(from, None)?;
        } else {
            self.send_snapshot_chunk(from, next_offset)?;
        }
        Ok(())
    }

    fn advance_commit(&mut self) -> Result<(), Error> {
        let mut candidate = last_index_of(&self.durable);
        while candidate > self.commit_index {
            let replicated = self
                .match_index
                .iter()
                .filter(|matched| **matched >= candidate)
                .count();
            if replicated >= QUORUM && self.term_at(candidate) == Some(self.term()) {
                self.commit_index = candidate;
                self.apply_committed()?;
                self.broadcast_append(None)?;
                break;
            }
            candidate = LogIndex(candidate.0 - 1);
        }
        Ok(())
    }

    fn apply_committed(&mut self) -> Result<(), Error> {
        while self.last_applied < self.commit_index {
            let index = next_index(self.last_applied)?;
            let entry = self
                .entry_at(index)
                .cloned()
                .ok_or(Error::Corrupt("committed entry missing"))?;
            match &entry.command {
                Command::Put(key, value) => {
                    self.state.insert(key.clone(), value.clone());
                }
                Command::Delete(key) => {
                    self.state.remove(key);
                }
                Command::Noop => {}
            }
            if let Some(request) = entry.request {
                if let Some((known, known_index)) = self.dedup.get(&request) {
                    if known != &entry.command || *known_index != index {
                        return Err(Error::Corrupt("committed request identity conflict"));
                    }
                } else {
                    self.dedup.insert(request, (entry.command, index));
                }
            }
            self.last_applied = index;
            self.record_trace(TraceEvent::Apply { index });
        }
        Ok(())
    }

    fn broadcast_append(&mut self, context: Option<u64>) -> Result<(), Error> {
        let id = self.id;
        for peer in NodeId::all().into_iter().filter(|peer| *peer != id) {
            self.send_replication(peer, context)?;
        }
        Ok(())
    }

    fn send_replication(&mut self, peer: NodeId, context: Option<u64>) -> Result<(), Error> {
        let next = self.next_index[usize::from(peer.get())];
        if next <= self.durable.snapshot.last_index {
            return self.send_snapshot_chunk(peer, 0);
        }
        let prev_index = LogIndex(next.0 - 1);
        let prev_term = self
            .term_at(prev_index)
            .ok_or(Error::Corrupt("leader replication prefix missing"))?;
        let entries = self.entries_after(prev_index)?.to_vec();
        self.send(
            peer,
            Message::AppendEntries {
                term: self.term(),
                leader: self.id,
                prev_index,
                prev_term,
                entries,
                leader_commit: self.commit_index,
                read_context: context,
            },
        )?;
        Ok(())
    }

    fn send_snapshot_chunk(&mut self, peer: NodeId, offset: usize) -> Result<(), Error> {
        let bytes = storage::encode_snapshot(&self.durable.snapshot)?;
        if offset > bytes.len() {
            return Err(Error::SnapshotChunkMismatch);
        }
        let end = offset
            .saturating_add(self.snapshot_chunk_bytes)
            .min(bytes.len());
        self.send(
            peer,
            Message::InstallSnapshot {
                term: self.term(),
                leader: self.id,
                last_index: self.durable.snapshot.last_index,
                last_term: self.durable.snapshot.last_term,
                identity: self.durable.snapshot.identity,
                offset,
                data: bytes[offset..end].to_vec(),
                done: end == bytes.len(),
            },
        )?;
        Ok(())
    }

    fn reject_stale(&mut self, from: NodeId, message: &Message) -> Result<(), Error> {
        match message {
            Message::RequestVote { .. } => self.send(
                from,
                Message::VoteResponse {
                    term: self.term(),
                    granted: false,
                },
            ),
            Message::AppendEntries { .. } => self.send(
                from,
                Message::AppendResponse {
                    term: self.term(),
                    success: false,
                    match_index: LogIndex(0),
                    conflict_index: next_index(last_index_of(&self.durable))
                        .unwrap_or(LogIndex(u64::MAX)),
                    read_context: None,
                },
            ),
            Message::InstallSnapshot { identity, .. } => self.send(
                from,
                Message::SnapshotResponse {
                    term: self.term(),
                    identity: *identity,
                    next_offset: 0,
                    installed: false,
                },
            ),
            Message::VoteResponse { .. }
            | Message::AppendResponse { .. }
            | Message::SnapshotResponse { .. } => Ok(()),
        }
    }

    fn last_log(&self) -> (LogIndex, Term) {
        let index = last_index_of(&self.durable);
        let term = self.term_at(index).unwrap_or(Term(0));
        (index, term)
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == self.durable.snapshot.last_index {
            return Some(self.durable.snapshot.last_term);
        }
        self.entry_at(index).map(|entry| entry.term)
    }

    fn entry_at(&self, index: LogIndex) -> Option<&Entry> {
        let relative = index
            .0
            .checked_sub(self.durable.snapshot.last_index.0 + 1)?;
        self.durable.log.get(usize::try_from(relative).ok()?)
    }

    fn entries_after(&self, index: LogIndex) -> Result<&[Entry], Error> {
        let relative = index
            .0
            .checked_sub(self.durable.snapshot.last_index.0)
            .ok_or(Error::Corrupt("index precedes snapshot"))?;
        let offset = usize::try_from(relative).map_err(|_| Error::Corrupt("log too large"))?;
        self.durable
            .log
            .get(offset..)
            .ok_or(Error::Corrupt("log index outside suffix"))
    }

    fn conflict_hint(&self, prev_index: LogIndex) -> LogIndex {
        if prev_index > last_index_of(&self.durable) {
            return next_index(last_index_of(&self.durable)).unwrap_or(LogIndex(u64::MAX));
        }
        if prev_index <= self.durable.snapshot.last_index {
            return next_index(self.durable.snapshot.last_index).unwrap_or(LogIndex(u64::MAX));
        }
        let Some(term) = self.term_at(prev_index) else {
            return LogIndex(1);
        };
        let mut first = prev_index;
        while first.0 > self.durable.snapshot.last_index.0 + 1
            && self.term_at(LogIndex(first.0 - 1)) == Some(term)
        {
            first = LogIndex(first.0 - 1);
        }
        first
    }

    fn find_request(&self, request: RequestId) -> Option<(&Command, LogIndex)> {
        if let Some((command, index)) = self.dedup.get(&request) {
            return Some((command, *index));
        }
        self.durable
            .log
            .iter()
            .enumerate()
            .find_map(|(offset, entry)| {
                (entry.request == Some(request)).then(|| {
                    let delta =
                        u64::try_from(offset).expect("usize always fits u64 on supported targets");
                    (
                        &entry.command,
                        LogIndex(self.durable.snapshot.last_index.0 + 1 + delta),
                    )
                })
            })
    }

    fn has_committed_current_term(&self) -> bool {
        self.term_at(self.commit_index) == Some(self.term())
    }
}

/// A deterministic, bounded simulated network around three memory-backed nodes.
#[derive(Debug)]
pub struct Cluster {
    nodes: [Node<MemoryStorage>; NODE_COUNT],
    messages: VecDeque<Envelope>,
    queue_limit: usize,
    online: [bool; NODE_COUNT],
    links: [[bool; NODE_COUNT]; NODE_COUNT],
}

impl Cluster {
    /// Creates three fresh nodes and a finite network queue.
    pub fn new(queue_limit: usize, snapshot_chunk_bytes: usize) -> Result<Self, Error> {
        if queue_limit == 0 {
            return Err(Error::Corrupt("network queue limit must be non-zero"));
        }
        Ok(Self {
            nodes: [
                Node::open(NodeId(0), MemoryStorage::default(), snapshot_chunk_bytes)?,
                Node::open(NodeId(1), MemoryStorage::default(), snapshot_chunk_bytes)?,
                Node::open(NodeId(2), MemoryStorage::default(), snapshot_chunk_bytes)?,
            ],
            messages: VecDeque::new(),
            queue_limit,
            online: [true; NODE_COUNT],
            links: [[true; NODE_COUNT]; NODE_COUNT],
        })
    }

    /// Borrows a member.
    #[must_use]
    pub fn node(&self, id: NodeId) -> &Node<MemoryStorage> {
        &self.nodes[usize::from(id.get())]
    }

    /// Mutably borrows a member.
    pub fn node_mut(&mut self, id: NodeId) -> &mut Node<MemoryStorage> {
        &mut self.nodes[usize::from(id.get())]
    }

    /// Starts an election and enqueues its messages.
    pub fn start_election(&mut self, id: NodeId) -> Result<(), Error> {
        self.nodes[usize::from(id.get())].start_election()?;
        self.collect(id)
    }

    /// Proposes a mutation and enqueues replication messages.
    pub fn propose(
        &mut self,
        leader: NodeId,
        request: RequestId,
        command: Command,
    ) -> Result<ProposeResult, Error> {
        let result = self.nodes[usize::from(leader.get())].propose(request, command)?;
        self.collect(leader)?;
        Ok(result)
    }

    /// Begins a read barrier and enqueues heartbeat messages.
    pub fn begin_read(&mut self, leader: NodeId) -> Result<ReadToken, Error> {
        let token = self.nodes[usize::from(leader.get())].begin_read()?;
        self.collect(leader)?;
        Ok(token)
    }

    /// Runs one explicit leader replication tick.
    pub fn replicate(&mut self, leader: NodeId) -> Result<(), Error> {
        self.nodes[usize::from(leader.get())].replicate()?;
        self.collect(leader)
    }

    /// Delivers the oldest currently deliverable message, dropping blocked traffic.
    pub fn deliver_one(&mut self) -> Result<Option<Envelope>, Error> {
        while let Some(envelope) = self.messages.pop_front() {
            let from = usize::from(envelope.from.get());
            let to = usize::from(envelope.to.get());
            if self.online[from] && self.online[to] && self.links[from][to] {
                self.nodes[to].handle(envelope.from, envelope.message.clone())?;
                self.collect(envelope.to)?;
                return Ok(Some(envelope));
            }
        }
        Ok(None)
    }

    /// Delivers until the finite queue is empty.
    pub fn drain(&mut self) -> Result<usize, Error> {
        let mut delivered = 0usize;
        while self.deliver_one()?.is_some() {
            delivered = delivered.saturating_add(1);
        }
        Ok(delivered)
    }

    /// Removes and returns queued traffic for controlled reordering or loss.
    pub fn take_messages(&mut self) -> Vec<Envelope> {
        self.messages.drain(..).collect()
    }

    /// Injects one message, enforcing the same queue bound.
    pub fn inject(&mut self, envelope: Envelope) -> Result<(), Error> {
        if self.messages.len() >= self.queue_limit {
            return Err(Error::Corrupt("simulated network queue full"));
        }
        self.messages.push_back(envelope);
        Ok(())
    }

    /// Enables or disables a directed link.
    pub fn set_link(&mut self, from: NodeId, to: NodeId, enabled: bool) {
        self.links[usize::from(from.get())][usize::from(to.get())] = enabled;
    }

    /// Isolates one member in both directions.
    pub fn isolate(&mut self, id: NodeId) {
        for peer in NodeId::all() {
            self.set_link(id, peer, id == peer);
            self.set_link(peer, id, id == peer);
        }
    }

    /// Restores every directed link.
    pub fn heal(&mut self) {
        self.links = [[true; NODE_COUNT]; NODE_COUNT];
    }

    /// Crashes a member, discarding volatile state and preserving stable bytes.
    pub fn crash(&mut self, id: NodeId) -> Result<(), Error> {
        let slot = usize::from(id.get());
        let storage = self.nodes[slot].storage.clone();
        let chunk = self.nodes[slot].snapshot_chunk_bytes;
        self.nodes[slot] = Node::open(id, storage, chunk)?;
        self.online[slot] = false;
        Ok(())
    }

    /// Makes a crashed/recovered member deliverable again.
    pub fn restart(&mut self, id: NodeId) {
        self.online[usize::from(id.get())] = true;
    }

    /// Returns the finite queued-message count.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.messages.len()
    }

    fn collect(&mut self, id: NodeId) -> Result<(), Error> {
        for envelope in self.nodes[usize::from(id.get())].take_outbox() {
            self.inject(envelope)?;
        }
        Ok(())
    }
}

/// Opens a durable file-backed node for the native recovery demo.
pub fn open_file_node(
    id: NodeId,
    root: &Path,
    snapshot_chunk_bytes: usize,
) -> Result<Node<FileStorage>, Error> {
    Node::open(id, FileStorage::open(root, id)?, snapshot_chunk_bytes)
}

fn validate_durable(state: &DurableState) -> Result<(), Error> {
    if state.log.len() > MAX_LOG_ENTRIES {
        return Err(Error::LimitExceeded("retained log entries"));
    }
    if state.snapshot.state.len() > MAX_LOG_ENTRIES || state.snapshot.dedup.len() > MAX_LOG_ENTRIES
    {
        return Err(Error::LimitExceeded("snapshot collections"));
    }
    for (key, value) in &state.snapshot.state {
        if key.len() > MAX_KEY_BYTES || value.len() > MAX_VALUE_BYTES {
            return Err(Error::LimitExceeded("snapshot state bytes"));
        }
    }
    for (request, (command, index)) in &state.snapshot.dedup {
        if request.serial == 0 || *index > state.snapshot.last_index {
            return Err(Error::Corrupt("invalid snapshot dedup record"));
        }
        validate_command(command)?;
    }
    if snapshot_identity(&state.snapshot) != state.snapshot.identity {
        return Err(Error::Corrupt("snapshot checksum mismatch"));
    }
    for entry in &state.log {
        validate_entry(entry)?;
        if entry.term.0 == 0 || entry.term > state.current_term {
            return Err(Error::Corrupt("log term outside durable term"));
        }
        if entry.request.is_none() != (entry.command == Command::Noop) {
            return Err(Error::Corrupt("request/no-op identity mismatch"));
        }
    }
    if durable_logical_bytes(state)? > MAX_DURABLE_BYTES {
        return Err(Error::LimitExceeded("durable bytes"));
    }
    Ok(())
}

fn validate_entry(entry: &Entry) -> Result<(), Error> {
    validate_command(&entry.command)?;
    if entry.request.is_some_and(|request| request.serial == 0) {
        return Err(Error::InvalidRequestId);
    }
    Ok(())
}

fn validate_command(command: &Command) -> Result<(), Error> {
    match command {
        Command::Put(key, value) => {
            if key.len() > MAX_KEY_BYTES {
                return Err(Error::LimitExceeded("command key bytes"));
            }
            if value.len() > MAX_VALUE_BYTES {
                return Err(Error::LimitExceeded("command value bytes"));
            }
        }
        Command::Delete(key) => {
            if key.len() > MAX_KEY_BYTES {
                return Err(Error::LimitExceeded("command key bytes"));
            }
        }
        Command::Noop => {}
    }
    Ok(())
}

fn ensure_additional_bytes(state: &DurableState, additional: usize) -> Result<(), Error> {
    let total = durable_logical_bytes(state)?
        .checked_add(additional)
        .ok_or(Error::LimitExceeded("durable bytes"))?;
    if total > MAX_DURABLE_BYTES {
        Err(Error::LimitExceeded("durable bytes"))
    } else {
        Ok(())
    }
}

fn durable_logical_bytes(state: &DurableState) -> Result<usize, Error> {
    let mut total = 0usize;
    for entry in &state.log {
        total = total
            .checked_add(command_bytes(&entry.command)?)
            .ok_or(Error::LimitExceeded("durable bytes"))?;
    }
    for (key, value) in &state.snapshot.state {
        total = total
            .checked_add(key.len())
            .and_then(|sum| sum.checked_add(value.len()))
            .ok_or(Error::LimitExceeded("durable bytes"))?;
    }
    for (command, _) in state.snapshot.dedup.values() {
        total = total
            .checked_add(command_bytes(command)?)
            .ok_or(Error::LimitExceeded("durable bytes"))?;
    }
    Ok(total)
}

fn command_bytes(command: &Command) -> Result<usize, Error> {
    match command {
        Command::Put(key, value) => key
            .len()
            .checked_add(value.len())
            .ok_or(Error::LimitExceeded("command bytes")),
        Command::Delete(key) => Ok(key.len()),
        Command::Noop => Ok(0),
    }
}

fn last_index_of(state: &DurableState) -> LogIndex {
    LogIndex(
        state
            .snapshot
            .last_index
            .0
            .saturating_add(u64::try_from(state.log.len()).unwrap_or(u64::MAX)),
    )
}

fn next_index(index: LogIndex) -> Result<LogIndex, Error> {
    Ok(LogIndex(
        index
            .0
            .checked_add(1)
            .ok_or(Error::Exhausted("log index"))?,
    ))
}

fn snapshot_identity(snapshot: &Snapshot) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut add = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    add(&snapshot.last_index.0.to_le_bytes());
    add(&snapshot.last_term.0.to_le_bytes());
    for (key, value) in &snapshot.state {
        add(&(key.len() as u64).to_le_bytes());
        add(key);
        add(&(value.len() as u64).to_le_bytes());
        add(value);
    }
    for (request, (command, index)) in &snapshot.dedup {
        add(&request.client.to_le_bytes());
        add(&request.serial.to_le_bytes());
        add(&index.0.to_le_bytes());
        match command {
            Command::Put(key, value) => {
                add(&[1]);
                add(key);
                add(value);
            }
            Command::Delete(key) => {
                add(&[2]);
                add(key);
            }
            Command::Noop => add(&[3]),
        }
    }
    hash
}
