//! Prepared maintenance for the buffered engine. Workers create durable outputs;
//! only Owner can replace catalog authority or retire a WAL.
#![forbid(unsafe_code)]
use crate::{
    Engine, Error, Options, Result, Stage, catalog, choose, mapped::TableReader, remove_if_present,
    table_path, temp_path, wal_path,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use stratum_compaction::{Merge, Tombstones};
use stratum_format::{Codec, Decode, HEADER_BYTES, RecordRef};
use stratum_storage::ValueState;
use stratum_table::{Record, Table};
use stratum_wal::Engine as Wal;

static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);
/// Original engine-assigned sequence coverage, never renumbered. Flush records
/// the exact first/last WAL mutation (including overwritten versions). Compaction
/// conservatively covers 1..=captured global floor; zero/zero denotes no records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SequenceRange {
    pub first: u64,
    pub last: u64,
}
/// The two distinct maintenance operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Flush,
    Compaction,
}
/// Job identity survives queueing, execution and completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub owner: u64,
    pub file_id: u64,
    pub wal_id: Option<u64>,
    pub generation: u64,
    pub catalog_revision: u64,
    pub sequences: SequenceRange,
    pub kind: Kind,
}
/// Observable persistence and ownership boundaries; diagnostic callbacks may block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Started,
    Created,
    Written,
    FileSynced,
    Linked,
    DirectorySynced,
    Completed,
    BeforeCatalog,
    CatalogCommitted,
    Installed,
    WalRetired,
}
/// Test/diagnostic observer, invoked outside engine ownership during worker I/O.
pub type Observer = Arc<dyn Fn(Event, Identity) + Send + Sync>;
/// One-shot worker fault. WriteAfter performs a short write then fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    WriteAfter(u64),
    FileSync,
    DirectorySync,
    WalRetire,
    WalRetireSync,
}
/// Session counters. `output_bytes` includes actual partial/failed writes, even
/// to outputs later retired. Record counts describe consumed input/accepted writer
/// records, not durable records. `installed` and `failed` overlap when retirement
/// fails after durable installation; never reconcile prepared = installed + failed.
/// Worker errors/panics set counters_incomplete because interrupted record
/// accounting may lag; successfully returned write byte counts remain exact.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    pub prepared: u64,
    pub installed: u64,
    pub failed: u64,
    pub output_bytes: u64,
    pub input_records: u64,
    pub output_records: u64,
    pub counters_incomplete: bool,
    pub peak_payload_bytes: usize,
    pub peak_immutable_bytes: usize,
    pub peak_index_charge: usize,
    pub peak_pending: usize,
}
/// Logical accounting; payload/index charges are not allocator or RSS bounds.
#[derive(Clone, Copy, Debug, Default)]
pub struct Usage {
    pub active_payload_bytes: usize,
    pub immutable_payload_bytes: usize,
    pub immutable_entries: usize,
    pub generations: usize,
    pub pending: usize,
    pub charged_index_bytes: usize,
    pub charged_filter_bytes: usize,
}
struct Frozen {
    wal: Arc<Wal>,
    id: u64,
    range: SequenceRange,
}
struct Pending {
    identity: Identity,
    index_charge: usize,
    filter_charge: usize,
}
enum Input {
    Flush(Arc<Wal>),
    Compaction {
        tables: Vec<Table>,
        selected: Vec<u64>,
        input_options: stratum_table::Options,
        index_budget: usize,
        filter_budget: usize,
    },
}
/// Owned job. Dropping it cannot erase the owner's frozen view or replayable WAL.
#[must_use = "execute or cancel this owned work; abandoning it retains admission until recovery"]
pub struct Work {
    _owner_lease: Arc<File>,
    identity: Identity,
    path: PathBuf,
    input: Input,
    options: stratum_table::Options,
    fault: Option<Fault>,
    observer: Option<Observer>,
    bytes: u64,
    input_records: u64,
    output_records: u64,
    panicked: bool,
}
/// Completion still owns the input generation/cursors until foreground handling.
#[must_use = "install the completion to resolve ownership and maintenance errors"]
pub struct Finished {
    work: Work,
    result: Result<Table>,
}
/// Foreground-only authority. No mutex is shared with workers. Construction uses
/// safe buffered readers; the separate unsafe mmap API remains on Engine.
pub struct Owner {
    engine: Engine,
    owner_lease: Arc<File>,
    id: u64,
    frozen: Option<Frozen>,
    active_range: SequenceRange,
    flush: Option<Pending>,
    compact: Option<Pending>,
    stats: Stats,
}
impl Owner {
    /// Recover the ordinary persisted database, including a pending frozen WAL.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self> {
        let mut engine = Engine::open(path, options)?;
        let id = NEXT_OWNER
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::Limit("owner identities"))?;
        let active_id = *engine
            .state
            .wals
            .last()
            .ok_or(Error::Corrupt("active WAL"))?;
        let active_range = wal_range(&wal_path(&engine.path, active_id))?;
        let frozen = if let Some(wal) = engine.frozen.take() {
            let id = engine.state.wals[0];
            Some(Frozen {
                wal: Arc::new(wal),
                id,
                range: wal_range(&wal_path(&engine.path, id))?,
            })
        } else {
            None
        };
        engine.stage = Stage::Idle;
        let owner_lease = Arc::new(engine._owner.try_clone()?);
        let mut owner = Self {
            engine,
            owner_lease,
            id,
            frozen,
            active_range,
            flush: None,
            compact: None,
            stats: Stats::default(),
        };
        owner.record_peak();
        Ok(owner)
    }
    fn record_peak(&mut self) {
        let used = self.usage();
        self.stats.peak_payload_bytes = self
            .stats
            .peak_payload_bytes
            .max(used.active_payload_bytes + used.immutable_payload_bytes);
        self.stats.peak_immutable_bytes = self
            .stats
            .peak_immutable_bytes
            .max(used.immutable_payload_bytes);
        self.stats.peak_index_charge = self.stats.peak_index_charge.max(used.charged_index_bytes);
        self.stats.peak_pending = self.stats.peak_pending.max(used.pending);
    }
    /// True when the next foreground mutation needs rotation or explicit overload.
    pub fn needs_flush(&self) -> bool {
        self.engine.active.usage().entries >= self.engine.options.flush_entries
            || self.engine.active_writes >= self.engine.options.flush_entries as u64
    }
    pub fn has_frozen(&self) -> bool {
        self.frozen.is_some()
    }
    pub fn flush_pending(&self) -> bool {
        self.flush.is_some()
    }
    /// Configured L0 compaction trigger; zero disables automatic scheduling.
    pub fn compaction_due(&self) -> bool {
        let trigger = self.engine.options.compaction.l0_trigger;
        trigger != 0
            && self
                .engine
                .state
                .levels
                .iter()
                .filter(|&&level| level == 0)
                .count()
                >= trigger
    }
    pub fn compaction_pending(&self) -> bool {
        self.compact.is_some()
    }
    pub fn last_sequence(&self) -> u64 {
        self.engine.last_sequence()
    }
    pub fn stats(&self) -> Stats {
        self.stats
    }
    pub fn table_info(&self) -> Vec<crate::TableInfo> {
        self.engine.table_info()
    }
    pub fn usage(&self) -> Usage {
        Usage {
            active_payload_bytes: self.engine.active.usage().payload_bytes,
            immutable_payload_bytes: self
                .frozen
                .as_ref()
                .map_or(0, |f| f.wal.usage().payload_bytes),
            immutable_entries: self.frozen.as_ref().map_or(0, |f| f.wal.usage().entries),
            generations: 1 + usize::from(self.frozen.is_some()),
            pending: usize::from(self.flush.is_some()) + usize::from(self.compact.is_some()),
            charged_index_bytes: self
                .engine
                .tables
                .iter()
                .map(|(_, t)| t.stats().index_bytes)
                .sum::<usize>()
                + self
                    .flush
                    .iter()
                    .chain(self.compact.iter())
                    .map(|p| p.index_charge)
                    .sum::<usize>(),
            charged_filter_bytes: self
                .engine
                .tables
                .iter()
                .map(|(_, t)| t.filter_bytes())
                .sum::<usize>()
                + self
                    .flush
                    .iter()
                    .chain(self.compact.iter())
                    .map(|p| p.filter_charge)
                    .sum::<usize>(),
        }
    }
    /// Owned latest value across the active WAL, frozen WAL and installed readers.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.engine.ready()?;
        let mut best = None;
        for wal in
            std::iter::once(&self.engine.active).chain(self.frozen.iter().map(|f| f.wal.as_ref()))
        {
            if let Some(v) = wal.version(key)? {
                choose(
                    &mut best,
                    Record {
                        sequence: v.sequence().as_u64(),
                        key: key.to_vec(),
                        value: match v.state() {
                            ValueState::Present(v) => Some(v.clone()),
                            ValueState::Tombstone => None,
                        },
                    },
                );
            }
        }
        for (_, table) in &mut self.engine.tables {
            if let Some(record) = table.get(key)? {
                choose(&mut best, record);
            }
        }
        Ok(best.and_then(|r| r.value))
    }
    /// Definite Flushing rejection occurs before append when threshold is full.
    /// WAL submission failures preserve Engine's indeterminate/poisoned contract.
    pub fn mutate(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<u64> {
        self.engine.ready()?;
        if self.needs_flush() {
            return Err(Error::Flushing);
        }
        let result = self.engine.active.mutate_observed(key, value, |_| {});
        if self.engine.active.is_poisoned() {
            self.engine.poisoned = true;
        }
        let sequence = result?.as_u64();
        self.engine.active_writes += 1;
        if self.active_range.first == 0 {
            self.active_range.first = sequence;
        }
        self.active_range.last = sequence;
        self.record_peak();
        Ok(sequence)
    }
    fn admission(&self, extra_index: usize, extra_filter: usize) -> Result<stratum_table::Options> {
        let used = self.usage();
        let index = self
            .engine
            .options
            .max_total_index_bytes
            .checked_sub(used.charged_index_bytes)
            .and_then(|n| n.checked_sub(extra_index))
            .ok_or(Error::Limit("background aggregate index"))?;
        self.engine
            .options
            .max_total_filter_bytes
            .checked_sub(used.charged_filter_bytes)
            .and_then(|n| n.checked_sub(extra_filter))
            .ok_or(Error::Limit("background aggregate filter"))?;
        let mut files = 0usize;
        let mut disk = 0u64;
        for item in fs::read_dir(&self.engine.path)? {
            files = files.checked_add(1).ok_or(Error::Limit("file count"))?;
            disk = disk
                .checked_add(item?.metadata()?.len())
                .ok_or(Error::Limit("disk bytes"))?;
        }
        // Include all possible not-yet-created job outputs and the next WAL.
        let pending = used.pending as u64;
        let output = self
            .engine
            .options
            .table
            .max_file_bytes
            .min(self.engine.options.compaction.max_output_bytes);
        // A foreground active WAL may grow while the output is built. Bound
        // additional wire bytes by mutation threshold, not distinct map entries.
        let memory = self.engine.options.memory;
        let wal_growth = memory
            .max_key_bytes
            .checked_add(memory.max_value_bytes)
            .and_then(|n| n.checked_add(stratum_format::OVERHEAD_BYTES))
            .and_then(|n| n.checked_mul(self.engine.options.flush_entries))
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(Error::Limit("active WAL growth reservation"))?;
        let reserve = output
            .checked_mul(pending + 1)
            .and_then(|n| n.checked_add(wal_growth))
            .and_then(|n| n.checked_add(disk))
            .and_then(|n| n.checked_add(2 * (40 + 16 * catalog::MAX_FILES as u64 + 128)))
            .ok_or(Error::Limit("disk reservation"))?;
        if reserve > self.engine.options.compaction.max_disk_bytes {
            return Err(Error::Limit("background disk overlap"));
        }
        if files + 3 + used.pending * 2 > catalog::MAX_FILES
            || self.engine.state.wals.len() + self.engine.state.tables.len() + used.pending + 2
                > catalog::MAX_FILES
        {
            return Err(Error::Limit("background file count"));
        }
        Ok(stratum_table::Options {
            max_index_bytes: self.engine.options.table.max_index_bytes.min(index),
            max_file_bytes: output,
            ..self.engine.options.table
        })
    }
    /// Preflight queue capacity first. Freezes at most one bounded generation.
    /// A failure of catalog rotation poisons this owner, but never revokes old ACKs.
    pub fn prepare_flush(
        &mut self,
        fault: Option<Fault>,
        observer: Option<Observer>,
    ) -> Result<Option<Work>> {
        self.engine.ready()?;
        if self.flush.is_some() {
            return Err(Error::Flushing);
        }
        if self.frozen.is_none() && self.engine.active.usage().entries == 0 {
            return Ok(None);
        }
        let options = self.admission(0, 0)?;
        let output = if self.frozen.is_none() {
            loop {
                if self.engine.flush_step()? == Stage::TableReserved {
                    break;
                }
            }
            let wal = self
                .engine
                .frozen
                .take()
                .ok_or(Error::Corrupt("frozen owner"))?;
            self.frozen = Some(Frozen {
                wal: Arc::new(wal),
                id: self.engine.state.wals[0],
                range: self.active_range,
            });
            self.active_range = SequenceRange::default();
            self.engine.stage = Stage::Idle;
            self.engine.output
        } else {
            self.engine.poisoned = true;
            let id = self.engine.reserve()?;
            self.engine.poisoned = false;
            id
        };
        let frozen = self.frozen.as_ref().ok_or(Error::Corrupt("frozen owner"))?;
        let identity = Identity {
            owner: self.id,
            file_id: output,
            wal_id: Some(frozen.id),
            generation: frozen.id,
            catalog_revision: self.engine.state.revision,
            sequences: frozen.range,
            kind: Kind::Flush,
        };
        let frozen_owner = Arc::clone(&frozen.wal);
        self.flush = Some(Pending {
            identity,
            index_charge: options.max_index_bytes,
            filter_charge: 0,
        });
        self.stats.prepared = self.stats.prepared.saturating_add(1);
        self.record_peak();
        Ok(Some(Work {
            _owner_lease: Arc::clone(&self.owner_lease),
            identity,
            path: self.engine.path.clone(),
            input: Input::Flush(frozen_owner),
            options,
            fault,
            observer,
            bytes: 0,
            input_records: 0,
            output_records: 0,
            panicked: false,
        }))
    }
    /// Capture a distinct live input set and bounded independent cursors. Workers
    /// always retain tombstones; foreground writes cannot invalidate that proof.
    pub fn prepare_compaction(
        &mut self,
        selected: &[u64],
        fault: Option<Fault>,
        observer: Option<Observer>,
    ) -> Result<Option<Work>> {
        self.engine.ready()?;
        if self.compact.is_some() {
            return Err(Error::Flushing);
        }
        if selected.is_empty() {
            return Ok(None);
        }
        if selected.len() > self.engine.options.compaction.max_inputs {
            return Err(Error::Limit("compaction inputs"));
        }
        let mut selected = selected.to_vec();
        selected.sort_unstable();
        if selected.windows(2).any(|p| p[0] == p[1])
            || selected
                .iter()
                .any(|id| !self.engine.state.tables.contains(id))
        {
            return Err(Error::Corrupt("compaction selection"));
        }
        let index = self
            .engine
            .tables
            .iter()
            .filter(|(id, _)| selected.binary_search(id).is_ok())
            .map(|(_, t)| t.stats().index_bytes)
            .sum::<usize>();
        let filters = self
            .engine
            .tables
            .iter()
            .filter(|(id, _)| selected.binary_search(id).is_ok())
            .map(|(_, t)| t.filter_bytes())
            .sum::<usize>();
        let options = self.admission(index, filters)?;
        // The owner pins membership by forbidding cleanup/replacement while this
        // job exists. Opening/validating independent cursors runs on the worker.
        let tables = Vec::with_capacity(selected.len());
        self.engine.poisoned = true;
        let output = self.engine.reserve()?;
        self.engine.poisoned = false;
        let identity = Identity {
            owner: self.id,
            file_id: output,
            wal_id: None,
            generation: self.engine.state.revision,
            catalog_revision: self.engine.state.revision,
            sequences: SequenceRange {
                first: u64::from(self.last_sequence() != 0),
                last: self.last_sequence(),
            },
            kind: Kind::Compaction,
        };
        self.compact = Some(Pending {
            identity,
            index_charge: index + options.max_index_bytes,
            filter_charge: filters,
        });
        self.stats.prepared = self.stats.prepared.saturating_add(1);
        self.record_peak();
        Ok(Some(Work {
            _owner_lease: Arc::clone(&self.owner_lease),
            identity,
            path: self.engine.path.clone(),
            input: Input::Compaction {
                tables,
                selected,
                input_options: self.engine.options.table,
                index_budget: index,
                filter_budget: filters,
            },
            options,
            fault,
            observer,
            bytes: 0,
            input_records: 0,
            output_records: 0,
            panicked: false,
        }))
    }
    fn release(&mut self, identity: Identity) -> Result<()> {
        let slot = match identity.kind {
            Kind::Flush => &mut self.flush,
            Kind::Compaction => &mut self.compact,
        };
        if slot.as_ref().is_none_or(|p| p.identity != identity) {
            return Err(Error::Corrupt("stale/foreign completion"));
        }
        *slot = None;
        Ok(())
    }
    /// Explicit cancellation consumes the only job owner before releasing its
    /// charge. A copied diagnostic identity is never a cancellation capability.
    pub fn cancel(&mut self, work: Work) -> Result<()> {
        let identity = work.identity;
        drop(work);
        self.release(identity)?;
        self.stats.failed = self.stats.failed.saturating_add(1);
        Ok(())
    }
    /// Validate membership, durably replace authority, publish memory, retire WAL.
    /// Worker failures preserve live reads. Catalog failures require recovery.
    pub fn install(&mut self, finished: Finished) -> Result<()> {
        let Finished { work, result } = finished;
        let identity = work.identity;
        self.stats.counters_incomplete |= work.panicked || result.is_err();
        let pending = match identity.kind {
            Kind::Flush => &self.flush,
            Kind::Compaction => &self.compact,
        };
        if pending.as_ref().is_none_or(|p| p.identity != identity) {
            return Err(Error::Corrupt("stale/foreign completion"));
        }
        self.stats.output_bytes = self.stats.output_bytes.saturating_add(work.bytes);
        self.stats.input_records = self.stats.input_records.saturating_add(work.input_records);
        self.stats.output_records = self
            .stats
            .output_records
            .saturating_add(work.output_records);
        let result = result.and_then(|table| self.install_inner(&work, table));
        drop(work); // input cursors/Arc go away before admission credit is released
        self.release(identity)?;
        if result.is_err() {
            self.stats.failed = self.stats.failed.saturating_add(1);
        }
        result
    }
    fn install_inner(&mut self, work: &Work, table: Table) -> Result<()> {
        self.engine.ready()?;
        let identity = work.identity;
        if identity.owner != self.id || identity.catalog_revision > self.engine.state.revision {
            return Err(Error::Corrupt("completion generation"));
        }
        let mut next = self.engine.state.clone();
        next.version = 2;
        next.floor = next
            .floor
            .max(self.last_sequence())
            .max(identity.sequences.last);
        let (selected, level) = match &work.input {
            Input::Flush(_) => {
                let frozen = self
                    .frozen
                    .as_ref()
                    .ok_or(Error::Corrupt("missing frozen generation"))?;
                if Some(frozen.id) != identity.wal_id
                    || frozen.id != identity.generation
                    || frozen.range != identity.sequences
                    || !next.wals.contains(&frozen.id)
                {
                    return Err(Error::Corrupt("flush generation mismatch"));
                }
                next.wals.retain(|&id| id != frozen.id);
                (Vec::new(), 0)
            }
            Input::Compaction { selected, .. } => {
                if selected.iter().any(|id| !next.tables.contains(id)) {
                    return Err(Error::Corrupt("obsolete compaction"));
                }
                let level = u64::from(
                    next.tables
                        .iter()
                        .zip(&next.levels)
                        .all(|(id, l)| *l == 0 || selected.binary_search(id).is_ok()),
                );
                (selected.clone(), level)
            }
        };
        let mut members: Vec<_> = next
            .tables
            .iter()
            .copied()
            .zip(next.levels.iter().copied())
            .filter(|(id, _)| selected.binary_search(id).is_err())
            .collect();
        if table.stats().records > 0 {
            members.push((identity.file_id, level));
        }
        members.sort_unstable_by_key(|(id, _)| *id);
        next.tables = members.iter().map(|(id, _)| *id).collect();
        next.levels = members.iter().map(|(_, l)| *l).collect();
        self.engine.poisoned = true;
        work.observe(Event::BeforeCatalog);
        catalog::append(
            &mut self.engine.catalog,
            &mut next,
            self.engine.fault.take(),
        )
        .map_err(|e| Error::Indeterminate(Box::new(e)))?;
        self.engine.state = next;
        work.observe(Event::CatalogCommitted);
        self.engine
            .tables
            .retain(|(id, _)| selected.binary_search(id).is_err());
        if table.stats().records > 0 {
            // Owner::open is buffered-only: transfer the already validated cursor,
            // avoiding a second full validation scan in the publication section.
            self.engine
                .tables
                .push((identity.file_id, TableReader::Buffered(table)));
            self.engine.tables.sort_unstable_by_key(|(id, _)| *id);
        }
        if identity.kind == Kind::Flush {
            self.frozen = None;
        }
        self.stats.installed = self.stats.installed.saturating_add(1);
        work.observe(Event::Installed);
        self.engine.poisoned = false;
        if let Some(id) = identity.wal_id {
            // Authority and the in-memory view are already published. Retirement
            // errors are maintenance failures; retained files are harmless orphans.
            if work.fault == Some(Fault::WalRetire) {
                return Err(injected());
            }
            remove_if_present(&wal_path(&self.engine.path, id))?;
            if work.fault == Some(Fault::WalRetireSync) {
                return Err(injected());
            }
            self.engine.directory.sync_all()?;
            work.observe(Event::WalRetired);
        }
        Ok(())
    }
    /// No cleanup while workers can be creating or reading nonauthoritative files.
    pub fn cleanup(&mut self) -> Result<()> {
        if self.flush.is_some() || self.compact.is_some() {
            return Err(Error::Flushing);
        }
        self.engine.cleanup()
    }
    pub fn inject_catalog_fault(&mut self, fault: crate::Fault) {
        self.engine.inject_fault(fault);
    }
}
impl Work {
    pub fn identity(&self) -> Identity {
        self.identity
    }
    fn observe(&self, event: Event) {
        if let Some(observer) = &self.observer {
            observer(event, self.identity);
        }
    }
    /// Performs merge/encode and every output file barrier without Owner access.
    pub fn execute(mut self) -> Finished {
        let result = match catch_unwind(AssertUnwindSafe(|| {
            let result = self.execute_inner();
            self.observe(Event::Completed);
            result
        })) {
            Ok(result) => result,
            Err(_) => {
                self.panicked = true;
                Err(Error::Corrupt("worker panic"))
            }
        };
        Finished { work: self, result }
    }
    fn execute_inner(&mut self) -> Result<Table> {
        self.observe(Event::Started);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(temp_path(&self.path, self.identity.file_id))?;
        self.observe(Event::Created);
        {
            let mut output = Counted {
                file: &mut file,
                bytes: &mut self.bytes,
                left: match self.fault {
                    Some(Fault::WriteAfter(n)) => Some(n),
                    _ => None,
                },
            };
            let mut writer = stratum_table::TableWriter::new(&mut output, self.options)?;
            match &mut self.input {
                Input::Flush(wal) => {
                    for (key, v) in wal.iter()? {
                        self.input_records += 1;
                        writer.push(RecordRef {
                            sequence: v.sequence().as_u64(),
                            key,
                            value: match v.state() {
                                ValueState::Present(v) => Some(v),
                                ValueState::Tombstone => None,
                            },
                        })?;
                        self.output_records += 1;
                    }
                }
                Input::Compaction {
                    tables,
                    selected,
                    input_options,
                    index_budget,
                    filter_budget,
                } => {
                    let mut index_left = *index_budget;
                    let mut filter_left = *filter_budget;
                    for id in selected {
                        let table = Table::open_with_filter_budget(
                            table_path(&self.path, *id),
                            stratum_table::Options {
                                max_index_bytes: input_options.max_index_bytes.min(index_left),
                                ..*input_options
                            },
                            filter_left.min(stratum_table::MAX_FILTER_BYTES),
                        )?;
                        index_left -= table.stats().index_bytes;
                        filter_left -= table.filter_bytes();
                        tables.push(table);
                    }
                    let mut merge = Merge::new(
                        tables.iter_mut().map(|t| t.iter()).collect(),
                        Tombstones::Keep,
                    )
                    .map_err(Error::Merge)?;
                    loop {
                        let record = merge.next();
                        self.input_records = merge.stats().input_records;
                        let Some(record) = record else {
                            break;
                        };
                        writer.push(record.map_err(Error::Merge)?.as_ref())?;
                        self.output_records += 1;
                    }
                }
            }
            writer.finish_with_work()?;
        }
        self.observe(Event::Written);
        if self.fault == Some(Fault::FileSync) {
            return Err(injected());
        }
        file.sync_all()?;
        drop(file);
        self.observe(Event::FileSynced);
        fs::hard_link(
            temp_path(&self.path, self.identity.file_id),
            table_path(&self.path, self.identity.file_id),
        )?;
        self.observe(Event::Linked);
        fs::remove_file(temp_path(&self.path, self.identity.file_id))?;
        if self.fault == Some(Fault::DirectorySync) {
            return Err(injected());
        }
        File::open(&self.path)?.sync_all()?;
        self.observe(Event::DirectorySynced);
        Ok(Table::open_with_filter_budget(
            table_path(&self.path, self.identity.file_id),
            self.options,
            0,
        )?)
    }
}
struct Counted<'a> {
    file: &'a mut File,
    bytes: &'a mut u64,
    left: Option<u64>,
}
impl Write for Counted<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let count = self.left.map_or(bytes.len(), |n| {
            bytes.len().min(usize::try_from(n).unwrap_or(usize::MAX))
        });
        if count == 0 && !bytes.is_empty() {
            return Err(std::io::Error::other("injected background short write"));
        }
        let n = self.file.write(&bytes[..count])?;
        *self.bytes = self.bytes.saturating_add(n as u64);
        if let Some(left) = &mut self.left {
            *left -= n as u64;
        }
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
fn injected() -> Error {
    Error::Io(std::io::Error::other("injected background sync"))
}
fn wal_range(path: &Path) -> Result<SequenceRange> {
    let mut file = File::open(path)?;
    let mut range = SequenceRange::default();
    loop {
        let mut frame = vec![0; HEADER_BYTES];
        let n = file.read(&mut frame[..1])?;
        if n == 0 {
            return Ok(range);
        }
        file.read_exact(&mut frame[1..])?;
        let needed = match Codec::default().decode(&frame) {
            Decode::Incomplete { needed } => needed,
            _ => return Err(Error::Corrupt("recovered WAL header")),
        };
        // Codec validates integrity and its fixed frame ceiling before allocation.
        frame.resize(needed, 0);
        file.read_exact(&mut frame[HEADER_BYTES..])?;
        let Decode::Complete { record, .. } = Codec::default().decode(&frame) else {
            return Err(Error::Corrupt("recovered WAL frame"));
        };
        if range.first == 0 {
            range.first = record.sequence;
        }
        range.last = record.sequence;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn imported_empty_table_compaction_preserves_floor() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&root).unwrap();
        let path = root.join(format!(
            "background-empty-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = Options::default();
        let mut engine = Engine::open(&path, options).unwrap();
        engine.put(b"k", b"v").unwrap();
        engine.delete(b"k").unwrap();
        engine.flush().unwrap();
        let id = engine.table_info()[0].id;
        drop(engine);
        // A valid imported empty SST with a higher persisted catalog floor.
        fs::remove_file(table_path(&path, id)).unwrap();
        stratum_table::write_table(
            table_path(&path, id),
            std::iter::empty::<RecordRef<'_>>(),
            options.table,
        )
        .unwrap();
        let mut owner = Owner::open(&path, options).unwrap();
        let work = owner
            .prepare_compaction(&[id], None, None)
            .unwrap()
            .unwrap();
        owner.install(work.execute()).unwrap();
        assert!(owner.table_info().is_empty());
        assert_eq!(owner.last_sequence(), 2);
        drop(owner);
        for _ in 0..2 {
            let engine = Engine::open(&path, options).unwrap();
            assert_eq!(engine.last_sequence(), 2);
        }
        let mut owner = Owner::open(&path, options).unwrap();
        assert_eq!(owner.mutate(b"next", Some(b"v")).unwrap(), 3);
    }
}
