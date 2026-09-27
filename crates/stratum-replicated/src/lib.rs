//! Durable application of committed Raft history into real Stratum LSM engines.
//!
//! Consensus owns order and commitment. This crate owns only the application
//! checkpoint and whole-generation snapshot publication.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod process;

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use stratum_consensus::{
    Command, Entry, Envelope, FileStorage, LogIndex, Node, NodeId, ProposeResult, ReadToken,
    RequestId, Snapshot, Term,
};
use stratum_engine::{Engine, Options};

const OWNER_MAGIC: &[u8; 8] = b"STRRPL01";
const CURRENT_MAGIC: &[u8; 8] = b"STRCUR01";
const GENERATION_MAGIC: &[u8; 8] = b"STRGEN01";
const OWNER_BYTES: usize = 8 + 8 + 1 + 8;
const CURRENT_U64_FIELDS: usize = 11;
const CURRENT_BYTES: usize = 8 + 1 + CURRENT_U64_FIELDS * 8 + 8;
const GENERATION_BYTES: usize = 8 + 1 + 4 * 8 + 8;
const MAX_METADATA_BYTES: u64 = 4 * 1024;
const HISTORY_SEED: u64 = 0xcbf2_9ce4_8422_2325;

/// Named application boundary exposed to process-kill tests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplyStage {
    /// The real engine mutation has returned durable success.
    EngineSynced,
    /// The application checkpoint has been atomically published and synced.
    CheckpointPublished,
}

/// Named snapshot-generation publication boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotStage {
    /// A complete fresh engine generation has been renamed into place and synced.
    GenerationPublished,
    /// `CURRENT` atomically names the new generation and snapshot checkpoint.
    CurrentPublished,
}

/// Durable application checkpoint. `local_sequence` is diagnostic, never Raft authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Checkpoint {
    /// Cluster identity supplied by the caller.
    pub cluster: u64,
    /// Fixed Raft member identity.
    pub node: NodeId,
    /// Active LSM generation number.
    pub generation: u64,
    /// Highest durably applied authoritative Raft position.
    pub index: LogIndex,
    /// Term of `index`.
    pub term: Term,
    /// Installed consensus snapshot identity, or zero before a snapshot.
    pub snapshot_identity: u64,
    /// Authoritative rolling history fingerprint or snapshot anchor.
    pub history: u64,
    /// Fingerprint of the record at `index` for exact immediate replay detection.
    pub last_record: u64,
    /// Request at `index`, absent for a no-op or snapshot boundary.
    pub request: Option<RequestId>,
    /// Latest engine-local WAL sequence observed by this replica.
    pub local_sequence: u64,
}

/// One authoritative committed record ready for application.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedRecord {
    /// One-based authoritative position.
    index: LogIndex,
    /// Entry creation term.
    term: Term,
    /// Optional client identity.
    request: Option<RequestId>,
    /// Deterministic state-machine command.
    command: Command,
    /// Fingerprint required immediately before this record.
    previous_history: u64,
    /// Fingerprint after this record.
    history: u64,
    /// Fingerprint of this exact record.
    fingerprint: u64,
}

impl CommittedRecord {
    /// Constructs a checked application record from one consensus entry.
    #[must_use]
    pub fn from_entry(previous_history: u64, index: LogIndex, entry: &Entry) -> Self {
        let fingerprint = record_fingerprint(index, entry);
        Self {
            index,
            term: entry.term,
            request: entry.request,
            command: entry.command.clone(),
            previous_history,
            history: mix(previous_history, fingerprint),
            fingerprint,
        }
    }
}

/// Snapshot state coupled to its application-history anchor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotImage {
    /// Consensus snapshot identity.
    pub identity: u64,
    /// Highest included index.
    pub index: LogIndex,
    /// Term of the highest included index.
    pub term: Term,
    /// History anchor used for following suffix records.
    pub history: u64,
    /// Exact logical key/value state; absent keys must disappear.
    pub state: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl From<&Snapshot> for SnapshotImage {
    fn from(snapshot: &Snapshot) -> Self {
        Self {
            identity: snapshot.identity,
            index: snapshot.last_index,
            term: snapshot.last_term,
            history: snapshot_history(snapshot),
            state: snapshot.state.clone(),
        }
    }
}

/// Acknowledgement proven committed by Raft and applied by the leader LSM.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Acknowledgement {
    /// Original request identity.
    pub request: RequestId,
    /// Authoritative Raft position; never an engine sequence.
    pub index: LogIndex,
    /// Leader's diagnostic engine-local sequence after application.
    pub local_sequence: u64,
}

/// Fail-closed replicated-application error.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Native filesystem operation failed.
    Io(std::io::Error),
    /// Underlying LSM operation failed or became uncertain.
    Engine(stratum_engine::Error),
    /// Underlying consensus operation failed.
    Consensus(stratum_consensus::Error),
    /// Root is already exclusively owned.
    Locked,
    /// Durable metadata, history, or directory shape is invalid.
    Corrupt(&'static str),
    /// A committed record skipped an unapplied predecessor.
    Gap {
        /// Required next authoritative position.
        expected: LogIndex,
        /// Supplied nonconsecutive position.
        received: LogIndex,
    },
    /// A stale or conflicting record was supplied.
    HistoryMismatch,
    /// An uncertain write poisoned this handle until reopen.
    Poisoned,
    /// Consensus state and the real LSM disagree after a safe read barrier.
    StateMismatch,
    /// Consensus did not commit the request during the finite deterministic drive.
    NotCommitted,
    /// Proposal may have reached durable consensus state before delivery failed.
    ProposalUncertain(stratum_consensus::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "replicated application I/O failed: {error}"),
            Self::Engine(error) => write!(f, "replicated application engine failed: {error}"),
            Self::Consensus(error) => write!(f, "replicated application consensus failed: {error}"),
            Self::Locked => f.write_str("replica root is already locked"),
            Self::Corrupt(reason) => write!(f, "replica root is corrupt: {reason}"),
            Self::Gap { expected, received } => {
                write!(
                    f,
                    "application gap: expected {expected:?}, received {received:?}"
                )
            }
            Self::HistoryMismatch => f.write_str("authoritative history does not match checkpoint"),
            Self::Poisoned => f.write_str("replica application is poisoned; reopen it"),
            Self::StateMismatch => f.write_str("consensus and LSM state disagree"),
            Self::NotCommitted => f.write_str("request did not reach committed state"),
            Self::ProposalUncertain(error) => {
                write!(f, "proposal outcome is uncertain: {error}")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Engine(error) => Some(error),
            Self::Consensus(error) | Self::ProposalUncertain(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<stratum_engine::Error> for Error {
    fn from(value: stratum_engine::Error) -> Self {
        Self::Engine(value)
    }
}

impl From<stratum_consensus::Error> for Error {
    fn from(value: stratum_consensus::Error) -> Self {
        Self::Consensus(value)
    }
}

/// One exclusively owned durable application replica.
pub struct ReplicaStore {
    root: PathBuf,
    directory: File,
    _owner: File,
    engine: Engine,
    checkpoint: Checkpoint,
    options: Options,
    poisoned: bool,
}

impl ReplicaStore {
    /// Opens a marked root or initializes a genuinely empty root.
    ///
    /// # Errors
    ///
    /// Refuses unknown/nonregular root entries, identity mismatch, malformed
    /// metadata, missing generations, concurrent ownership, and engine failure.
    pub fn open(
        root: impl AsRef<Path>,
        cluster: u64,
        node: NodeId,
        options: Options,
    ) -> Result<Self, Error> {
        let root = root.as_ref().to_path_buf();
        let created_root = create_root(&root)?;
        let directory = File::open(&root)?;
        let owner_path = root.join("OWNER");
        let created_owner = !owner_path.exists();
        if created_owner {
            if !created_root {
                return Err(Error::Corrupt("preexisting unmarked root"));
            }
            ensure_empty(&root)?;
        } else if !fs::symlink_metadata(&owner_path)?.file_type().is_file() {
            return Err(Error::Corrupt("OWNER is not a regular file"));
        }
        let mut owner_options = OpenOptions::new();
        owner_options.read(true).write(true).truncate(false);
        if created_owner {
            owner_options.create_new(true);
        }
        let mut owner = owner_options.open(&owner_path)?;
        owner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Locked,
            TryLockError::Error(error) => Error::Io(error),
        })?;
        if created_owner {
            let bytes = encode_owner(cluster, node);
            owner.write_all(&bytes)?;
            owner.sync_all()?;
            directory.sync_all()?;
        } else {
            let bytes = read_bounded(&mut owner)?;
            decode_owner(&bytes, cluster, node)?;
        }

        let current_path = root.join("CURRENT");
        let checkpoint = if current_path.exists() {
            let mut current = regular_file(&current_path)?;
            let checkpoint = decode_current(&read_bounded(&mut current)?)?;
            if checkpoint.cluster != cluster || checkpoint.node != node {
                return Err(Error::Corrupt("CURRENT identity mismatch"));
            }
            checkpoint
        } else {
            recover_incomplete_initial_build(&root, &directory, cluster, node)?;
            ensure_only_owner(&root)?;
            initialize_generation(&root, &directory, cluster, node, 1, 0, options)?;
            let checkpoint = Checkpoint {
                cluster,
                node,
                generation: 1,
                index: LogIndex(0),
                term: Term(0),
                snapshot_identity: 0,
                history: HISTORY_SEED,
                last_record: 0,
                request: None,
                local_sequence: 0,
            };
            publish_current(&root, &directory, &checkpoint)?;
            finish_build(&root, &directory)?;
            checkpoint
        };
        recover_managed_leftovers(&root, &directory, &checkpoint)?;
        validate_root_entries(&root, checkpoint.generation)?;
        validate_generation(&root, &checkpoint)?;
        let engine = Engine::open(
            generation_path(&root, checkpoint.generation, false),
            options,
        )?;
        if engine.last_sequence() < checkpoint.local_sequence {
            return Err(Error::Corrupt("checkpoint local sequence exceeds engine"));
        }
        Ok(Self {
            root,
            directory,
            _owner: owner,
            engine,
            checkpoint,
            options,
            poisoned: false,
        })
    }

    /// Returns the durable authoritative/local progress split.
    #[must_use]
    pub const fn checkpoint(&self) -> Checkpoint {
        self.checkpoint
    }

    /// Reads the real local LSM after checking handle health.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.ensure_healthy()?;
        self.engine.get(key).map_err(Error::Engine)
    }

    /// Applies every locally committed consensus entry in authoritative order.
    pub fn sync_from_node<S: stratum_consensus::Storage>(
        &mut self,
        node: &Node<S>,
    ) -> Result<(), Error> {
        let (snapshot, records) = plan(node, self.checkpoint)?;
        if let Some(snapshot) = snapshot {
            self.install_snapshot(&snapshot)?;
        }
        for record in &records {
            self.apply(record)?;
        }
        Ok(())
    }

    /// Consumes a ready Raft read barrier, catches up, and returns real LSM bytes.
    pub fn read_after_barrier<S: stratum_consensus::Storage>(
        &mut self,
        node: &mut Node<S>,
        token: &ReadToken,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let expected = node.read(token, key)?;
        self.sync_from_node(node)?;
        let actual = self.get(key)?;
        if actual != expected {
            return Err(Error::StateMismatch);
        }
        Ok(actual)
    }

    /// Applies one next committed record with no fault observation.
    pub fn apply(&mut self, record: &CommittedRecord) -> Result<(), Error> {
        self.apply_observed(record, |_| {})
    }

    /// Applies one next committed record and reports durable crash boundaries.
    pub fn apply_observed(
        &mut self,
        record: &CommittedRecord,
        mut observe: impl FnMut(ApplyStage),
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        let reconstructed = record_fingerprint(
            record.index,
            &Entry {
                term: record.term,
                request: record.request,
                command: record.command.clone(),
            },
        );
        if reconstructed != record.fingerprint {
            self.poisoned = true;
            return Err(Error::HistoryMismatch);
        }
        if record.index == self.checkpoint.index
            && record.fingerprint == self.checkpoint.last_record
            && record.history == self.checkpoint.history
        {
            return Ok(());
        }
        let expected = LogIndex(
            self.checkpoint
                .index
                .0
                .checked_add(1)
                .ok_or(Error::Corrupt("application index exhausted"))?,
        );
        if record.index != expected {
            self.poisoned = true;
            return Err(Error::Gap {
                expected,
                received: record.index,
            });
        }
        if record.previous_history != self.checkpoint.history
            || record.history != mix(record.previous_history, record.fingerprint)
        {
            self.poisoned = true;
            return Err(Error::HistoryMismatch);
        }
        let operation = match &record.command {
            Command::Put(key, value) => self.engine.put(key, value),
            Command::Delete(key) => self.engine.delete(key),
            Command::Noop => Ok(self.engine.last_sequence()),
        };
        let local_sequence = match operation {
            Ok(sequence) => sequence,
            Err(error) => {
                self.poisoned = true;
                return Err(Error::Engine(error));
            }
        };
        observe(ApplyStage::EngineSynced);
        let next = Checkpoint {
            index: record.index,
            term: record.term,
            history: record.history,
            last_record: record.fingerprint,
            request: record.request,
            local_sequence,
            ..self.checkpoint
        };
        if let Err(error) = publish_current(&self.root, &self.directory, &next) {
            self.poisoned = true;
            return Err(error);
        }
        self.checkpoint = next;
        observe(ApplyStage::CheckpointPublished);
        Ok(())
    }

    /// Replaces the entire LSM state through fresh-generation publication.
    pub fn install_snapshot(&mut self, image: &SnapshotImage) -> Result<(), Error> {
        self.install_snapshot_observed(image, |_| {})
    }

    /// Replaces state while reporting snapshot publication crash boundaries.
    pub fn install_snapshot_observed(
        &mut self,
        image: &SnapshotImage,
        mut observe: impl FnMut(SnapshotStage),
    ) -> Result<(), Error> {
        self.ensure_healthy()?;
        if image.index < self.checkpoint.index {
            self.poisoned = true;
            return Err(Error::HistoryMismatch);
        }
        if image.index == self.checkpoint.index
            && image.identity == self.checkpoint.snapshot_identity
        {
            return Ok(());
        }
        let generation = self
            .checkpoint
            .generation
            .checked_add(1)
            .ok_or(Error::Corrupt("generation exhausted"))?;
        recover_managed_leftovers(&self.root, &self.directory, &self.checkpoint)?;
        let pending = generation_path(&self.root, generation, true);
        if pending.exists() || generation_path(&self.root, generation, false).exists() {
            self.poisoned = true;
            return Err(Error::Corrupt("next generation already exists"));
        }
        let build = (|| -> Result<u64, Error> {
            begin_build(
                &self.root,
                &self.directory,
                self.checkpoint.cluster,
                self.checkpoint.node,
                generation,
                image.identity,
            )?;
            fs::create_dir(&pending)?;
            let mut engine = Engine::open(&pending, self.options)?;
            for (key, value) in &image.state {
                engine.put(key, value)?;
            }
            let sequence = engine.last_sequence();
            drop(engine);
            write_generation_marker(
                &pending,
                self.checkpoint.cluster,
                self.checkpoint.node,
                generation,
                image.identity,
            )?;
            File::open(&pending)?.sync_all()?;
            Ok(sequence)
        })();
        let local_sequence = match build {
            Ok(sequence) => sequence,
            Err(error) => {
                self.poisoned = true;
                return Err(error);
            }
        };
        let published = generation_path(&self.root, generation, false);
        if let Err(error) = fs::rename(&pending, &published)
            .map_err(Error::Io)
            .and_then(|()| self.directory.sync_all().map_err(Error::Io))
        {
            self.poisoned = true;
            return Err(error);
        }
        observe(SnapshotStage::GenerationPublished);
        let next = Checkpoint {
            cluster: self.checkpoint.cluster,
            node: self.checkpoint.node,
            generation,
            index: image.index,
            term: image.term,
            snapshot_identity: image.identity,
            history: image.history,
            last_record: 0,
            request: None,
            local_sequence,
        };
        if let Err(error) = publish_current(&self.root, &self.directory, &next) {
            self.poisoned = true;
            return Err(error);
        }
        observe(SnapshotStage::CurrentPublished);
        let new_engine = match Engine::open(&published, self.options) {
            Ok(engine) => engine,
            Err(error) => {
                self.poisoned = true;
                return Err(Error::Engine(error));
            }
        };
        let old_generation = self.checkpoint.generation;
        self.engine = new_engine;
        self.checkpoint = next;
        // CURRENT already makes this a successful publication. BUILD removal is
        // bounded cleanup debt recovered before another snapshot or on reopen.
        let _ = finish_build(&self.root, &self.directory);
        // CURRENT is already durable. Retirement is not part of snapshot success;
        // a later install/reopen retries removal before admitting more disk use.
        let _ = remove_managed_generation(
            &self.root,
            old_generation,
            self.checkpoint.cluster,
            self.checkpoint.node,
        )
        .and_then(|()| self.directory.sync_all().map_err(Error::Io));
        Ok(())
    }

    fn ensure_healthy(&self) -> Result<(), Error> {
        if self.poisoned {
            Err(Error::Poisoned)
        } else {
            Ok(())
        }
    }
}

/// Deterministic three-member Raft plus three real independently rooted LSMs.
pub struct ReplicatedCluster {
    consensus: DurableConsensus,
    stores: [ReplicaStore; 3],
}

impl ReplicatedCluster {
    /// Creates the deterministic consensus driver and opens three application roots.
    pub fn open(
        consensus_roots: [&Path; 3],
        application_roots: [&Path; 3],
        cluster: u64,
        queue_limit: usize,
        snapshot_chunk_bytes: usize,
        options: Options,
    ) -> Result<Self, Error> {
        Ok(Self {
            consensus: DurableConsensus::open(consensus_roots, queue_limit, snapshot_chunk_bytes)?,
            stores: [
                ReplicaStore::open(application_roots[0], cluster, NodeId::new(0)?, options)?,
                ReplicaStore::open(application_roots[1], cluster, NodeId::new(1)?, options)?,
                ReplicaStore::open(application_roots[2], cluster, NodeId::new(2)?, options)?,
            ],
        })
    }

    /// Borrows the deterministic consensus driver for fault scheduling.
    #[must_use]
    pub const fn consensus(&self) -> &DurableConsensus {
        &self.consensus
    }

    /// Mutably borrows the consensus driver for partitions and explicit delivery.
    pub fn consensus_mut(&mut self) -> &mut DurableConsensus {
        &mut self.consensus
    }

    /// Mutably borrows one real application store.
    pub fn store_mut(&mut self, node: NodeId) -> &mut ReplicaStore {
        &mut self.stores[usize::from(node.get())]
    }

    /// Starts an election, drains deterministic traffic, and applies learned commits.
    pub fn elect(&mut self, candidate: NodeId) -> Result<(), Error> {
        self.consensus.start_election(candidate)?;
        self.drive()?;
        Ok(())
    }

    /// Proposes, drives to quiescence, and returns success only after leader apply.
    pub fn mutate(
        &mut self,
        leader: NodeId,
        request: RequestId,
        command: Command,
    ) -> Result<Acknowledgement, Error> {
        self.mutate_observed(leader, request, command, |_| {})
    }

    /// Mutates while exposing the leader's application crash boundaries.
    pub fn mutate_observed(
        &mut self,
        leader: NodeId,
        request: RequestId,
        command: Command,
        mut observe: impl FnMut(ApplyStage),
    ) -> Result<Acknowledgement, Error> {
        let initial = self
            .consensus
            .propose(leader, request, command.clone())
            .map_err(proposal_error)?;
        self.drive_observed(leader, &mut observe)?;
        let commit = match initial {
            ProposeResult::Committed(commit) => commit,
            ProposeResult::Pending(_) => match self
                .consensus
                .propose(leader, request, command)
                .map_err(proposal_error)?
            {
                ProposeResult::Committed(commit) => commit,
                ProposeResult::Pending(_) => return Err(Error::NotCommitted),
            },
        };
        self.sync_all()?;
        let checkpoint = self.stores[usize::from(leader.get())].checkpoint();
        if checkpoint.index < commit.index {
            return Err(Error::NotCommitted);
        }
        Ok(Acknowledgement {
            request: commit.request,
            index: commit.index,
            local_sequence: checkpoint.local_sequence,
        })
    }

    /// Compacts one consensus member and publishes the matching LSM generation.
    pub fn compact_observed(
        &mut self,
        node: NodeId,
        mut observe: impl FnMut(SnapshotStage),
    ) -> Result<Snapshot, Error> {
        let snapshot = self.consensus.node_mut(node).compact()?;
        let image = SnapshotImage::from(&snapshot);
        self.stores[usize::from(node.get())].install_snapshot_observed(&image, &mut observe)?;
        Ok(snapshot)
    }

    /// Completes a fresh quorum barrier, catches up the leader LSM, and reads it.
    pub fn read(&mut self, leader: NodeId, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let token = self.consensus.begin_read(leader)?;
        self.drive()?;
        let expected = self.consensus.node_mut(leader).read(&token, key)?;
        self.sync_one(leader)?;
        let actual = self.stores[usize::from(leader.get())].get(key)?;
        if actual != expected {
            return Err(Error::StateMismatch);
        }
        Ok(actual)
    }

    /// Delivers the finite message queue and applies every learned commit.
    pub fn drive(&mut self) -> Result<usize, Error> {
        self.drive_observed(NodeId::new(0)?, &mut |_| {})
    }

    fn drive_observed(
        &mut self,
        observed: NodeId,
        observe: &mut impl FnMut(ApplyStage),
    ) -> Result<usize, Error> {
        let mut delivered = 0usize;
        while self.consensus.deliver_one()?.is_some() {
            delivered = delivered.saturating_add(1);
            self.sync_all_observed(observed, observe)?;
        }
        self.sync_all_observed(observed, observe)?;
        Ok(delivered)
    }

    /// Installs/application-rebases a local consensus snapshot when present.
    pub fn sync_all(&mut self) -> Result<(), Error> {
        for raw in 0..3 {
            self.sync_one(NodeId::new(raw)?)?;
        }
        Ok(())
    }

    fn sync_all_observed(
        &mut self,
        observed: NodeId,
        observe: &mut impl FnMut(ApplyStage),
    ) -> Result<(), Error> {
        for raw in 0..3 {
            let id = NodeId::new(raw)?;
            if id == observed {
                let slot = usize::from(id.get());
                let checkpoint = self.stores[slot].checkpoint();
                let (snapshot, records) = plan(self.consensus.node(id), checkpoint)?;
                if let Some(snapshot) = snapshot {
                    self.stores[slot].install_snapshot(&snapshot)?;
                }
                for record in &records {
                    self.stores[slot].apply_observed(record, &mut *observe)?;
                }
            } else {
                self.sync_one(id)?;
            }
        }
        Ok(())
    }

    fn sync_one(&mut self, id: NodeId) -> Result<(), Error> {
        let slot = usize::from(id.get());
        let checkpoint = self.stores[slot].checkpoint();
        let (snapshot, records) = plan(self.consensus.node(id), checkpoint)?;
        if let Some(snapshot) = snapshot {
            self.stores[slot].install_snapshot(&snapshot)?;
        }
        for record in &records {
            self.stores[slot].apply(record)?;
        }
        Ok(())
    }
}

/// Bounded deterministic in-process transport around three native file Raft nodes.
pub struct DurableConsensus {
    nodes: [Node<FileStorage>; 3],
    messages: VecDeque<Envelope>,
    queue_limit: usize,
    links: [[bool; 3]; 3],
}

impl DurableConsensus {
    /// Opens all three stable protocol roots without inferring any volatile commit.
    pub fn open(
        roots: [&Path; 3],
        queue_limit: usize,
        snapshot_chunk_bytes: usize,
    ) -> Result<Self, stratum_consensus::Error> {
        if queue_limit == 0 {
            return Err(stratum_consensus::Error::LimitExceeded(
                "replicated application transport queue",
            ));
        }
        Ok(Self {
            nodes: [
                stratum_consensus::open_file_node(NodeId::new(0)?, roots[0], snapshot_chunk_bytes)?,
                stratum_consensus::open_file_node(NodeId::new(1)?, roots[1], snapshot_chunk_bytes)?,
                stratum_consensus::open_file_node(NodeId::new(2)?, roots[2], snapshot_chunk_bytes)?,
            ],
            messages: VecDeque::new(),
            queue_limit,
            links: [[true; 3]; 3],
        })
    }

    /// Borrows one protocol member.
    #[must_use]
    pub fn node(&self, id: NodeId) -> &Node<FileStorage> {
        &self.nodes[usize::from(id.get())]
    }

    /// Mutably borrows one protocol member.
    pub fn node_mut(&mut self, id: NodeId) -> &mut Node<FileStorage> {
        &mut self.nodes[usize::from(id.get())]
    }

    /// Starts a deterministic election and enqueues its durable messages.
    pub fn start_election(&mut self, id: NodeId) -> Result<(), stratum_consensus::Error> {
        self.nodes[usize::from(id.get())].start_election()?;
        self.collect(id)
    }

    /// Proposes one command and collects its messages into the bounded queue.
    pub fn propose(
        &mut self,
        leader: NodeId,
        request: RequestId,
        command: Command,
    ) -> Result<ProposeResult, stratum_consensus::Error> {
        let result = self.nodes[usize::from(leader.get())].propose(request, command)?;
        self.collect(leader)?;
        Ok(result)
    }

    /// Begins a quorum read round.
    pub fn begin_read(&mut self, leader: NodeId) -> Result<ReadToken, stratum_consensus::Error> {
        let token = self.nodes[usize::from(leader.get())].begin_read()?;
        self.collect(leader)?;
        Ok(token)
    }

    /// Emits an explicit heartbeat/replication tick.
    pub fn replicate(&mut self, leader: NodeId) -> Result<(), stratum_consensus::Error> {
        self.nodes[usize::from(leader.get())].replicate()?;
        self.collect(leader)
    }

    /// Delivers the oldest reachable message, dropping partitioned traffic.
    pub fn deliver_one(&mut self) -> Result<Option<Envelope>, stratum_consensus::Error> {
        while let Some(envelope) = self.messages.pop_front() {
            let from = usize::from(envelope.from.get());
            let to = usize::from(envelope.to.get());
            if self.links[from][to] {
                self.nodes[to].handle(envelope.from, envelope.message.clone())?;
                self.collect(envelope.to)?;
                return Ok(Some(envelope));
            }
        }
        Ok(None)
    }

    /// Removes queued traffic for deterministic loss/reordering schedules.
    pub fn take_messages(&mut self) -> Vec<Envelope> {
        self.messages.drain(..).collect()
    }

    /// Injects one message under the same finite queue bound.
    pub fn inject(&mut self, envelope: Envelope) -> Result<(), stratum_consensus::Error> {
        if self.messages.len() >= self.queue_limit {
            return Err(stratum_consensus::Error::LimitExceeded(
                "replicated application transport queue",
            ));
        }
        self.messages.push_back(envelope);
        Ok(())
    }

    /// Enables or disables one directed transport link.
    pub fn set_link(&mut self, from: NodeId, to: NodeId, enabled: bool) {
        self.links[usize::from(from.get())][usize::from(to.get())] = enabled;
    }

    /// Partitions one member from both peers.
    pub fn isolate(&mut self, id: NodeId) {
        for raw in 0..3 {
            let peer = NodeId::new(raw).expect("fixed member ID");
            self.set_link(id, peer, id == peer);
            self.set_link(peer, id, id == peer);
        }
    }

    /// Restores all deterministic links.
    pub fn heal(&mut self) {
        self.links = [[true; 3]; 3];
    }

    /// Returns the current finite queue occupancy.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.messages.len()
    }

    fn collect(&mut self, id: NodeId) -> Result<(), stratum_consensus::Error> {
        for envelope in self.nodes[usize::from(id.get())].take_outbox() {
            self.inject(envelope)?;
        }
        Ok(())
    }
}

fn proposal_error(error: stratum_consensus::Error) -> Error {
    match error {
        stratum_consensus::Error::NotLeader => Error::Consensus(error),
        other => Error::ProposalUncertain(other),
    }
}

fn plan<S: stratum_consensus::Storage>(
    node: &Node<S>,
    checkpoint: Checkpoint,
) -> Result<(Option<SnapshotImage>, Vec<CommittedRecord>), Error> {
    let durable = node.durable_state();
    let mut next_checkpoint = checkpoint;
    let snapshot = if durable.snapshot.last_index.0 > 0
        && durable.snapshot.identity != checkpoint.snapshot_identity
    {
        if node.last_applied() < checkpoint.index {
            validate_checkpoint_tip(durable, checkpoint)?;
            return Ok((None, Vec::new()));
        }
        let image = materialize_snapshot_through(durable, node.last_applied())?;
        next_checkpoint.index = image.index;
        next_checkpoint.term = image.term;
        next_checkpoint.snapshot_identity = image.identity;
        next_checkpoint.history = image.history;
        Some(image)
    } else {
        validate_checkpoint_chain(durable, checkpoint)?;
        None
    };
    let applied = node.last_applied();
    if applied < next_checkpoint.index {
        return Ok((snapshot, Vec::new()));
    }
    let mut records = Vec::new();
    let mut index = next_checkpoint.index.0;
    let mut history = next_checkpoint.history;
    while index < applied.0 {
        index = index
            .checked_add(1)
            .ok_or(Error::Corrupt("index exhausted"))?;
        let offset = index
            .checked_sub(durable.snapshot.last_index.0 + 1)
            .ok_or(Error::Corrupt("applied entry compacted without snapshot"))?;
        let offset = usize::try_from(offset).map_err(|_| Error::Corrupt("log offset"))?;
        let entry = durable
            .log
            .get(offset)
            .ok_or(Error::Corrupt("applied entry missing"))?;
        let record = CommittedRecord::from_entry(history, LogIndex(index), entry);
        history = record.history;
        records.push(record);
    }
    Ok((snapshot, records))
}

fn materialize_snapshot_through(
    durable: &stratum_consensus::DurableState,
    through: LogIndex,
) -> Result<SnapshotImage, Error> {
    if through < durable.snapshot.last_index {
        return Err(Error::HistoryMismatch);
    }
    let mut image = SnapshotImage::from(&durable.snapshot);
    let mut index = image.index.0;
    while index < through.0 {
        index = index
            .checked_add(1)
            .ok_or(Error::Corrupt("index exhausted"))?;
        let entry = durable_entry(durable, LogIndex(index))?;
        let record = CommittedRecord::from_entry(image.history, LogIndex(index), entry);
        match &entry.command {
            Command::Put(key, value) => {
                image.state.insert(key.clone(), value.clone());
            }
            Command::Delete(key) => {
                image.state.remove(key);
            }
            Command::Noop => {}
        }
        image.index = LogIndex(index);
        image.term = entry.term;
        image.history = record.history;
    }
    Ok(image)
}

fn validate_checkpoint_chain(
    durable: &stratum_consensus::DurableState,
    checkpoint: Checkpoint,
) -> Result<(), Error> {
    if checkpoint.index == LogIndex(0) {
        return if checkpoint.snapshot_identity == 0
            && checkpoint.history == HISTORY_SEED
            && checkpoint.last_record == 0
        {
            Ok(())
        } else {
            Err(Error::HistoryMismatch)
        };
    }
    let (mut index, mut history) = if checkpoint.snapshot_identity == durable.snapshot.identity
        && durable.snapshot.last_index.0 > 0
    {
        (
            durable.snapshot.last_index.0,
            snapshot_history(&durable.snapshot),
        )
    } else if checkpoint.snapshot_identity == 0 && durable.snapshot.last_index.0 == 0 {
        (0, HISTORY_SEED)
    } else {
        return Err(Error::HistoryMismatch);
    };
    if checkpoint.index.0 < index {
        return Err(Error::HistoryMismatch);
    }
    if checkpoint.index.0 == index {
        return if checkpoint.history == history
            && checkpoint.term == durable.snapshot.last_term
            && checkpoint.last_record == 0
        {
            Ok(())
        } else {
            Err(Error::HistoryMismatch)
        };
    }
    let mut last = None;
    while index < checkpoint.index.0 {
        index = index
            .checked_add(1)
            .ok_or(Error::Corrupt("index exhausted"))?;
        let entry = durable_entry(durable, LogIndex(index))?;
        let record = CommittedRecord::from_entry(history, LogIndex(index), entry);
        history = record.history;
        last = Some(record);
    }
    let last = last.ok_or(Error::HistoryMismatch)?;
    let record_matches = if checkpoint.last_record == 0 {
        checkpoint.request.is_none()
    } else {
        checkpoint.last_record == last.fingerprint && checkpoint.request == last.request
    };
    if checkpoint.history != history || checkpoint.term != last.term || !record_matches {
        return Err(Error::HistoryMismatch);
    }
    Ok(())
}

fn validate_checkpoint_tip(
    durable: &stratum_consensus::DurableState,
    checkpoint: Checkpoint,
) -> Result<(), Error> {
    if checkpoint.index == LogIndex(0) {
        return validate_checkpoint_chain(durable, checkpoint);
    }
    let entry = durable_entry(durable, checkpoint.index)?;
    let record_matches = checkpoint.last_record == 0
        || (checkpoint.request == entry.request
            && checkpoint.last_record == record_fingerprint(checkpoint.index, entry));
    if checkpoint.term != entry.term || !record_matches {
        return Err(Error::HistoryMismatch);
    }
    Ok(())
}

fn durable_entry(
    durable: &stratum_consensus::DurableState,
    index: LogIndex,
) -> Result<&Entry, Error> {
    let relative = index
        .0
        .checked_sub(durable.snapshot.last_index.0 + 1)
        .ok_or(Error::HistoryMismatch)?;
    let offset = usize::try_from(relative).map_err(|_| Error::Corrupt("log offset"))?;
    durable.log.get(offset).ok_or(Error::HistoryMismatch)
}

fn create_root(root: &Path) -> Result<bool, Error> {
    match fs::create_dir(root) {
        Ok(()) => {
            let parent = root
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)?.sync_all()?;
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if fs::symlink_metadata(root)?.file_type().is_dir() {
                Ok(false)
            } else {
                Err(Error::Corrupt("replica root is not a directory"))
            }
        }
        Err(error) => Err(Error::Io(error)),
    }
}

fn ensure_empty(root: &Path) -> Result<(), Error> {
    if fs::read_dir(root)?.next().transpose()?.is_some() {
        Err(Error::Corrupt("nonempty unmarked root"))
    } else {
        Ok(())
    }
}

fn ensure_only_owner(root: &Path) -> Result<(), Error> {
    for entry in fs::read_dir(root)? {
        if entry?.file_name() != "OWNER" {
            return Err(Error::Corrupt("incomplete root has unknown entries"));
        }
    }
    Ok(())
}

fn regular_file(path: &Path) -> Result<File, Error> {
    if !fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(Error::Corrupt("metadata path is not a regular file"));
    }
    Ok(File::open(path)?)
}

fn read_bounded(file: &mut File) -> Result<Vec<u8>, Error> {
    if file.metadata()?.len() > MAX_METADATA_BYTES {
        return Err(Error::Corrupt("metadata exceeds bound"));
    }
    let mut bytes = Vec::with_capacity(usize::try_from(file.metadata()?.len()).unwrap_or(0));
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn initialize_generation(
    root: &Path,
    directory: &File,
    cluster: u64,
    node: NodeId,
    generation: u64,
    snapshot_identity: u64,
    options: Options,
) -> Result<(), Error> {
    begin_build(
        root,
        directory,
        cluster,
        node,
        generation,
        snapshot_identity,
    )?;
    let pending = generation_path(root, generation, true);
    fs::create_dir(&pending)?;
    let engine = Engine::open(&pending, options)?;
    drop(engine);
    write_generation_marker(&pending, cluster, node, generation, snapshot_identity)?;
    File::open(&pending)?.sync_all()?;
    fs::rename(&pending, generation_path(root, generation, false))?;
    directory.sync_all()?;
    Ok(())
}

fn begin_build(
    root: &Path,
    directory: &File,
    cluster: u64,
    node: NodeId,
    generation: u64,
    snapshot_identity: u64,
) -> Result<(), Error> {
    let path = root.join("BUILD");
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(&encode_generation(
        cluster,
        node,
        generation,
        snapshot_identity,
    ))?;
    file.sync_all()?;
    directory.sync_all()?;
    Ok(())
}

fn finish_build(root: &Path, directory: &File) -> Result<(), Error> {
    fs::remove_file(root.join("BUILD"))?;
    directory.sync_all()?;
    Ok(())
}

fn recover_incomplete_initial_build(
    root: &Path,
    directory: &File,
    cluster: u64,
    node: NodeId,
) -> Result<(), Error> {
    let build = root.join("BUILD");
    if !build.exists() {
        return Ok(());
    }
    let mut file = regular_file(&build)?;
    let bytes = read_bounded(&mut file)?;
    decode_generation(&bytes, cluster, node, 1, 0)?;
    remove_authorized_build_paths(root, 1)?;
    finish_build(root, directory)
}

fn publish_current(root: &Path, directory: &File, checkpoint: &Checkpoint) -> Result<(), Error> {
    let pending = root.join("CURRENT.pending");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&pending)?;
    file.write_all(&encode_current(checkpoint))?;
    file.sync_all()?;
    fs::rename(&pending, root.join("CURRENT"))?;
    directory.sync_all()?;
    Ok(())
}

fn write_generation_marker(
    root: &Path,
    cluster: u64,
    node: NodeId,
    generation: u64,
    snapshot_identity: u64,
) -> Result<(), Error> {
    let bytes = encode_generation(cluster, node, generation, snapshot_identity);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join("REPLICA-GENERATION"))?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok(())
}

fn validate_generation(root: &Path, checkpoint: &Checkpoint) -> Result<(), Error> {
    let path = generation_path(root, checkpoint.generation, false);
    if !fs::symlink_metadata(&path)?.file_type().is_dir() {
        return Err(Error::Corrupt("active generation is not a directory"));
    }
    let mut marker = regular_file(&path.join("REPLICA-GENERATION"))?;
    decode_generation(
        &read_bounded(&mut marker)?,
        checkpoint.cluster,
        checkpoint.node,
        checkpoint.generation,
        checkpoint.snapshot_identity,
    )
}

fn recover_managed_leftovers(
    root: &Path,
    directory: &File,
    checkpoint: &Checkpoint,
) -> Result<(), Error> {
    let current_pending = root.join("CURRENT.pending");
    if current_pending.exists() {
        regular_file(&current_pending)?;
        fs::remove_file(&current_pending)?;
        directory.sync_all()?;
    }
    let build_path = root.join("BUILD");
    if build_path.exists() {
        let mut build = regular_file(&build_path)?;
        let bytes = read_bounded(&mut build)?;
        verify(&bytes, GENERATION_BYTES, GENERATION_MAGIC)?;
        if bytes[8] != checkpoint.node.get() || take_u64(&bytes, 9)? != checkpoint.cluster {
            return Err(Error::Corrupt("build intent identity mismatch"));
        }
        let generation = take_u64(&bytes, 17)?;
        if generation == checkpoint.generation {
            validate_generation(root, checkpoint)?;
        } else {
            remove_authorized_build_paths(root, generation)?;
        }
        finish_build(root, directory)?;
    }
    let mut stale = Vec::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or(Error::Corrupt("non-UTF-8 root entry"))?;
        if let Some((generation, pending)) = parse_generation_name(name)
            && (generation != checkpoint.generation || pending)
        {
            stale.push((entry.path(), generation));
        }
    }
    for (path, generation) in stale {
        validate_managed_generation(&path, checkpoint.cluster, checkpoint.node, generation)?;
        fs::remove_dir_all(path)?;
        directory.sync_all()?;
    }
    Ok(())
}

fn remove_managed_generation(
    root: &Path,
    generation: u64,
    cluster: u64,
    node: NodeId,
) -> Result<(), Error> {
    let path = generation_path(root, generation, false);
    validate_managed_generation(&path, cluster, node, generation)?;
    fs::remove_dir_all(path)?;
    Ok(())
}

fn validate_managed_generation(
    path: &Path,
    cluster: u64,
    node: NodeId,
    generation: u64,
) -> Result<(), Error> {
    if !fs::symlink_metadata(path)?.file_type().is_dir() {
        return Err(Error::Corrupt("managed generation is not a directory"));
    }
    let mut marker = regular_file(&path.join("REPLICA-GENERATION"))?;
    let bytes = read_bounded(&mut marker)?;
    decode_generation_prefix(&bytes, cluster, node, generation)
}

fn validate_root_entries(root: &Path, active: u64) -> Result<(), Error> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or(Error::Corrupt("non-UTF-8 root entry"))?;
        let allowed = matches!(name, "OWNER" | "CURRENT")
            || parse_generation_name(name) == Some((active, false));
        if !allowed {
            return Err(Error::Corrupt("unknown replica root entry"));
        }
    }
    Ok(())
}

fn remove_authorized_build_paths(root: &Path, generation: u64) -> Result<(), Error> {
    for pending in [true, false] {
        let path = generation_path(root, generation, pending);
        if path.exists() {
            if !fs::symlink_metadata(&path)?.file_type().is_dir() {
                return Err(Error::Corrupt("authorized build path is not a directory"));
            }
            fs::remove_dir_all(path)?;
        }
    }
    Ok(())
}

fn generation_path(root: &Path, generation: u64, pending: bool) -> PathBuf {
    let suffix = if pending { ".pending" } else { "" };
    root.join(format!("gen-{generation:016x}{suffix}"))
}

fn parse_generation_name(name: &str) -> Option<(u64, bool)> {
    let body = name.strip_prefix("gen-")?;
    let (hex, pending) = match body.strip_suffix(".pending") {
        Some(hex) => (hex, true),
        None => (body, false),
    };
    if hex.len() != 16 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(hex, 16)
        .ok()
        .map(|value| (value, pending))
}

fn encode_owner(cluster: u64, node: NodeId) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(OWNER_BYTES);
    bytes.extend_from_slice(OWNER_MAGIC);
    push_u64(&mut bytes, cluster);
    bytes.push(node.get());
    append_checksum(&mut bytes);
    bytes
}

fn decode_owner(bytes: &[u8], cluster: u64, node: NodeId) -> Result<(), Error> {
    verify(bytes, OWNER_BYTES, OWNER_MAGIC)?;
    if take_u64(bytes, 8)? != cluster || bytes[16] != node.get() {
        return Err(Error::Corrupt("owner identity mismatch"));
    }
    Ok(())
}

fn encode_current(checkpoint: &Checkpoint) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(CURRENT_BYTES);
    bytes.extend_from_slice(CURRENT_MAGIC);
    bytes.push(checkpoint.node.get());
    for value in [
        checkpoint.cluster,
        checkpoint.generation,
        checkpoint.index.0,
        checkpoint.term.0,
        checkpoint.snapshot_identity,
        checkpoint.history,
        checkpoint.last_record,
        checkpoint.request.map_or(0, |request| request.client),
        checkpoint.request.map_or(0, |request| request.serial),
        checkpoint.local_sequence,
        0,
    ] {
        push_u64(&mut bytes, value);
    }
    append_checksum(&mut bytes);
    bytes
}

fn decode_current(bytes: &[u8]) -> Result<Checkpoint, Error> {
    verify(bytes, CURRENT_BYTES, CURRENT_MAGIC)?;
    let node = NodeId::new(bytes[8]).map_err(Error::Consensus)?;
    let field = |number: usize| take_u64(bytes, 9 + number * 8);
    let client = field(7)?;
    let serial = field(8)?;
    let request = if serial == 0 {
        if client != 0 {
            return Err(Error::Corrupt("request client without serial"));
        }
        None
    } else {
        Some(RequestId { client, serial })
    };
    Ok(Checkpoint {
        cluster: field(0)?,
        node,
        generation: field(1)?,
        index: LogIndex(field(2)?),
        term: Term(field(3)?),
        snapshot_identity: field(4)?,
        history: field(5)?,
        last_record: field(6)?,
        request,
        local_sequence: field(9)?,
    })
}

fn encode_generation(
    cluster: u64,
    node: NodeId,
    generation: u64,
    snapshot_identity: u64,
) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(GENERATION_BYTES);
    bytes.extend_from_slice(GENERATION_MAGIC);
    bytes.push(node.get());
    for value in [cluster, generation, snapshot_identity, 0] {
        push_u64(&mut bytes, value);
    }
    append_checksum(&mut bytes);
    bytes
}

fn decode_generation(
    bytes: &[u8],
    cluster: u64,
    node: NodeId,
    generation: u64,
    snapshot_identity: u64,
) -> Result<(), Error> {
    decode_generation_prefix(bytes, cluster, node, generation)?;
    if take_u64(bytes, 25)? != snapshot_identity {
        return Err(Error::Corrupt("generation snapshot mismatch"));
    }
    Ok(())
}

fn decode_generation_prefix(
    bytes: &[u8],
    cluster: u64,
    node: NodeId,
    generation: u64,
) -> Result<(), Error> {
    verify(bytes, GENERATION_BYTES, GENERATION_MAGIC)?;
    if bytes[8] != node.get()
        || take_u64(bytes, 9)? != cluster
        || take_u64(bytes, 17)? != generation
    {
        return Err(Error::Corrupt("generation identity mismatch"));
    }
    Ok(())
}

fn verify(bytes: &[u8], expected: usize, magic: &[u8; 8]) -> Result<(), Error> {
    if bytes.len() != expected || bytes.get(..8) != Some(magic.as_slice()) {
        return Err(Error::Corrupt("metadata framing"));
    }
    let stored = take_u64(bytes, bytes.len() - 8)?;
    if checksum(&bytes[..bytes.len() - 8]) != stored {
        return Err(Error::Corrupt("metadata checksum"));
    }
    Ok(())
}

fn append_checksum(bytes: &mut Vec<u8>) {
    push_u64(bytes, checksum(bytes));
}

fn push_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn take_u64(bytes: &[u8], offset: usize) -> Result<u64, Error> {
    let field = bytes
        .get(offset..offset + 8)
        .ok_or(Error::Corrupt("metadata field truncated"))?;
    let mut raw = [0_u8; 8];
    raw.copy_from_slice(field);
    Ok(u64::from_le_bytes(raw))
}

fn checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(HISTORY_SEED, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3)
    })
}

fn mix(history: u64, value: u64) -> u64 {
    (history ^ value).wrapping_mul(0x9e37_79b1_85eb_ca87)
}

fn record_fingerprint(index: LogIndex, entry: &Entry) -> u64 {
    let mut bytes = Vec::new();
    push_u64(&mut bytes, index.0);
    push_u64(&mut bytes, entry.term.0);
    match entry.request {
        Some(request) => {
            bytes.push(1);
            push_u64(&mut bytes, request.client);
            push_u64(&mut bytes, request.serial);
        }
        None => bytes.push(0),
    }
    match &entry.command {
        Command::Put(key, value) => {
            bytes.push(1);
            push_u64(&mut bytes, key.len() as u64);
            bytes.extend_from_slice(key);
            push_u64(&mut bytes, value.len() as u64);
            bytes.extend_from_slice(value);
        }
        Command::Delete(key) => {
            bytes.push(2);
            push_u64(&mut bytes, key.len() as u64);
            bytes.extend_from_slice(key);
        }
        Command::Noop => bytes.push(3),
    }
    checksum(&bytes)
}

fn snapshot_history(snapshot: &Snapshot) -> u64 {
    mix(
        mix(snapshot.identity, snapshot.last_index.0),
        snapshot.last_term.0,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(label: &str) -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let parent =
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch/replicated-unit");
            fs::create_dir_all(&parent).expect("scratch parent");
            let path = parent.join(format!(
                "stratum-replicated-{label}-{}-{nonce}",
                std::process::id()
            ));
            fs::create_dir(&path).expect("scratch root");
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn id(raw: u8) -> NodeId {
        NodeId::new(raw).expect("node")
    }

    fn record(previous: u64, index: u64, command: Command) -> CommittedRecord {
        CommittedRecord::from_entry(
            previous,
            LogIndex(index),
            &Entry {
                term: Term(1),
                request: Some(RequestId::new(9, index).expect("request")),
                command,
            },
        )
    }

    #[test]
    fn duplicate_of_published_checkpoint_is_idempotent() {
        let scratch = Scratch::new("replay");
        let root = scratch.0.join("node");
        let mut store = ReplicaStore::open(&root, 41, id(0), Options::default()).expect("open");
        let item = record(
            store.checkpoint().history,
            1,
            Command::Put(vec![0, 255], Vec::new()),
        );
        let mut killed = false;
        let result = store.apply_observed(&item, |stage| {
            if stage == ApplyStage::EngineSynced && !killed {
                killed = true;
            }
        });
        assert!(result.is_ok());
        let first_sequence = store.checkpoint().local_sequence;
        drop(store);
        let mut reopened =
            ReplicaStore::open(&root, 41, id(0), Options::default()).expect("reopen");
        reopened.apply(&item).expect("idempotent record");
        assert_eq!(reopened.get(&[0, 255]).expect("get"), Some(Vec::new()));
        assert_eq!(reopened.checkpoint().index, LogIndex(1));
        assert_eq!(reopened.checkpoint().local_sequence, first_sequence);
    }

    #[test]
    fn snapshot_replaces_entire_state_in_fresh_generation() {
        let scratch = Scratch::new("snapshot");
        let root = scratch.0.join("node");
        let mut store = ReplicaStore::open(&root, 42, id(1), Options::default()).expect("open");
        let put = record(
            store.checkpoint().history,
            1,
            Command::Put(b"old".to_vec(), b"x".to_vec()),
        );
        store.apply(&put).expect("old put");
        let image = SnapshotImage {
            identity: 88,
            index: LogIndex(4),
            term: Term(3),
            history: 99,
            state: BTreeMap::from([(b"new".to_vec(), Vec::new())]),
        };
        store.install_snapshot(&image).expect("install");
        assert_eq!(store.get(b"old").expect("old"), None);
        assert_eq!(store.get(b"new").expect("new"), Some(Vec::new()));
        drop(store);
        let mut reopened =
            ReplicaStore::open(&root, 42, id(1), Options::default()).expect("reopen");
        assert_eq!(reopened.get(b"old").expect("old"), None);
        assert_eq!(reopened.get(b"new").expect("new"), Some(Vec::new()));
        assert_eq!(reopened.checkpoint().snapshot_identity, 88);
    }

    #[test]
    fn deterministic_consensus_applies_real_three_root_lsms() {
        let scratch = Scratch::new("cluster");
        let consensus = [
            scratch.0.join("c0"),
            scratch.0.join("c1"),
            scratch.0.join("c2"),
        ];
        let roots = [
            scratch.0.join("n0"),
            scratch.0.join("n1"),
            scratch.0.join("n2"),
        ];
        let mut cluster = ReplicatedCluster::open(
            [&consensus[0], &consensus[1], &consensus[2]],
            [&roots[0], &roots[1], &roots[2]],
            43,
            256,
            64,
            Options::default(),
        )
        .expect("cluster");
        cluster.elect(id(0)).expect("elect");
        let request = RequestId::new(7, 1).expect("request");
        let ack = cluster
            .mutate(id(0), request, Command::Put(vec![0, 255], Vec::new()))
            .expect("ack");
        assert!(ack.index.0 >= 2);
        assert_eq!(
            cluster.read(id(0), &[0, 255]).expect("read"),
            Some(Vec::new())
        );
        cluster
            .mutate(
                id(0),
                RequestId::new(7, 2).expect("request"),
                Command::Delete(vec![0, 255]),
            )
            .expect("delete");
        assert_eq!(cluster.read(id(0), &[0, 255]).expect("deleted"), None);
        for node in [id(0), id(1), id(2)] {
            assert_eq!(
                cluster.store_mut(node).get(&[0, 255]).expect("replica"),
                None
            );
        }
    }

    #[test]
    fn stale_leader_is_fenced_before_it_can_acknowledge() {
        let scratch = Scratch::new("stale");
        let consensus = [
            scratch.0.join("c0"),
            scratch.0.join("c1"),
            scratch.0.join("c2"),
        ];
        let roots = [
            scratch.0.join("a0"),
            scratch.0.join("a1"),
            scratch.0.join("a2"),
        ];
        let mut cluster = ReplicatedCluster::open(
            [&consensus[0], &consensus[1], &consensus[2]],
            [&roots[0], &roots[1], &roots[2]],
            46,
            128,
            32,
            Options::default(),
        )
        .expect("cluster");
        cluster.elect(id(0)).expect("first leader");
        cluster.consensus_mut().isolate(id(0));
        cluster.elect(id(1)).expect("replacement leader");
        cluster.consensus_mut().heal();
        cluster.consensus_mut().replicate(id(1)).expect("heartbeat");
        cluster.drive().expect("fence");
        let result = cluster.mutate(
            id(0),
            RequestId::new(8, 1).expect("request"),
            Command::Put(b"stale".to_vec(), b"unsafe".to_vec()),
        );
        assert!(matches!(
            result,
            Err(Error::Consensus(stratum_consensus::Error::NotLeader))
        ));
        assert_eq!(cluster.store_mut(id(0)).get(b"stale").expect("get"), None);
    }

    #[test]
    fn slow_follower_installs_bounded_snapshot_then_all_roots_reopen() {
        let scratch = Scratch::new("slow-snapshot");
        let consensus = [
            scratch.0.join("c0"),
            scratch.0.join("c1"),
            scratch.0.join("c2"),
        ];
        let roots = [
            scratch.0.join("a0"),
            scratch.0.join("a1"),
            scratch.0.join("a2"),
        ];
        let options = Options {
            flush_entries: 2,
            compaction: stratum_engine::CompactionOptions {
                l0_trigger: 2,
                ..stratum_engine::CompactionOptions::default()
            },
            ..Options::default()
        };
        let mut cluster = ReplicatedCluster::open(
            [&consensus[0], &consensus[1], &consensus[2]],
            [&roots[0], &roots[1], &roots[2]],
            47,
            128,
            32,
            options,
        )
        .expect("cluster");
        cluster.elect(id(0)).expect("leader");
        cluster.consensus_mut().isolate(id(2));
        for serial in 1..=8 {
            let byte = u8::try_from(serial).expect("small serial");
            cluster
                .mutate(
                    id(0),
                    RequestId::new(10, serial).expect("request"),
                    Command::Put(vec![byte, 0, 255], vec![byte]),
                )
                .expect("quorum mutation");
            assert!(cluster.consensus().queued() <= 128);
        }
        cluster
            .compact_observed(id(0), |_| {})
            .expect("leader snapshot");
        cluster.consensus_mut().heal();
        cluster.consensus_mut().replicate(id(0)).expect("catch up");
        cluster.drive().expect("snapshot catch up");
        assert_eq!(
            cluster
                .store_mut(id(2))
                .get(&[8, 0, 255])
                .expect("follower"),
            Some(vec![8])
        );
        drop(cluster);

        let mut reopened = ReplicatedCluster::open(
            [&consensus[0], &consensus[1], &consensus[2]],
            [&roots[0], &roots[1], &roots[2]],
            47,
            128,
            32,
            options,
        )
        .expect("reopen all roots");
        reopened.elect(id(0)).expect("recover leadership");
        assert_eq!(
            reopened.read(id(0), &[8, 0, 255]).expect("recovered read"),
            Some(vec![8])
        );
    }

    #[test]
    fn gaps_and_unknown_roots_fail_closed() {
        let scratch = Scratch::new("closed");
        let root = scratch.0.join("unknown");
        fs::create_dir(&root).expect("root");
        fs::write(root.join("foreign"), b"do not adopt").expect("foreign");
        assert!(matches!(
            ReplicaStore::open(&root, 44, id(0), Options::default()),
            Err(Error::Corrupt("preexisting unmarked root"))
        ));

        let clean = scratch.0.join("clean");
        let mut store = ReplicaStore::open(&clean, 44, id(0), Options::default()).expect("open");
        let gap = record(
            store.checkpoint().history,
            2,
            Command::Delete(b"gap".to_vec()),
        );
        assert!(matches!(store.apply(&gap), Err(Error::Gap { .. })));
        assert!(matches!(store.get(b"gap"), Err(Error::Poisoned)));
    }

    #[cfg(unix)]
    #[test]
    fn owner_symlink_is_refused_without_touching_target() {
        use std::os::unix::fs::symlink;

        let scratch = Scratch::new("owner-symlink");
        let root = scratch.0.join("root");
        fs::create_dir(&root).expect("root");
        let target = scratch.0.join("target");
        fs::write(&target, b"preserve").expect("target");
        symlink(&target, root.join("OWNER")).expect("symlink");
        assert!(matches!(
            ReplicaStore::open(&root, 45, id(0), Options::default()),
            Err(Error::Corrupt("OWNER is not a regular file"))
        ));
        assert_eq!(fs::read(target).expect("target bytes"), b"preserve");
    }
}
