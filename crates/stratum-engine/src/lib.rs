//! Synchronous layered LSM. Catalog edits are the sole file authority.
//! One permanent owner lock covers all generations, including recovery/cleanup.
#[allow(unsafe_code)]
mod mapped;
pub use mapped::{MappedPin, MappedUsage};
use mapped::{ReaderMode, TableReader};
pub mod background;
mod catalog;
mod compaction;
pub use compaction::{
    CompactionFault, CompactionOptions, CompactionStage, CompactionStats, TableInfo,
};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use stratum_format::RecordRef;
use stratum_storage::{Limits, ValueState};
use stratum_table::Record;
use stratum_wal::Engine as Wal;
/// Engine operation error. A flush failure poisons the instance until reopen.
#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Wal(stratum_wal::Error),
    Table(stratum_table::Error),
    Corrupt(&'static str),
    Merge(stratum_compaction::Error<stratum_table::Error>),
    Limit(&'static str),
    Locked,
    Poisoned,
    Flushing,
    Indeterminate(Box<Error>),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "engine: {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<stratum_wal::Error> for Error {
    fn from(e: stratum_wal::Error) -> Self {
        Self::Wal(e)
    }
}
impl From<stratum_table::Error> for Error {
    fn from(e: stratum_table::Error) -> Self {
        Self::Table(e)
    }
}
type Result<T> = std::result::Result<T, Error>;
/// Memtable admission and automatic flush threshold; metadata has fixed ceilings.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub compaction: CompactionOptions,
    pub memory: Limits,
    pub flush_entries: usize,
    pub table: stratum_table::Options,
    /// Sum of serialized live indexes; parsed allocation overhead is additional.
    pub max_total_index_bytes: usize,
    /// Aggregate serialized Bloom filter budget, separate from table indexes.
    pub max_total_filter_bytes: usize,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            compaction: CompactionOptions::default(),
            memory: Limits::default(),
            flush_entries: 4096,
            table: stratum_table::Options::default(),
            max_total_index_bytes: 64 * 1024 * 1024,
            max_total_filter_bytes: 64 * 1024 * 1024,
        }
    }
}
/// Deterministic next-catalog fault; diagnostic facility used by qualification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    CatalogWrite,
    CatalogSync,
}
/// Completed crash boundaries of the resumable synchronous flush machine.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Idle,
    Reserved,
    WalSynced,
    RotationCommitted,
    Frozen,
    TableReserved,
    TableSynced,
    TableLinked,
    TableNamed,
    DirectorySynced,
    CatalogCommitted,
    Published,
    Retired,
}
/// A single owner with bounded active/frozen memtables and immutable disk tables.
pub struct Engine {
    path: PathBuf,
    directory: File,
    _owner: File,
    catalog: File,
    state: catalog::State,
    options: Options,
    active: Wal,
    active_writes: u64,
    frozen: Option<Wal>,
    tables: Vec<(u64, TableReader)>,
    reader_mode: ReaderMode,
    stage: Stage,
    new_wal: Option<Wal>,
    allocated: u64,
    output: u64,
    retired: Option<u64>,
    poisoned: bool,
    fault: Option<Fault>,
    compaction_fault: Option<CompactionFault>,
    compaction_stats: CompactionStats,
}
impl Engine {
    /// Recover only catalog-referenced artifacts; unknown files are never adopted.
    /// Missing catalog in a nonempty directory is fatal, including legacy databases.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self> {
        Self::open_observed(path, options, |_| {})
    }
    /// Initialization observations for external process-kill qualification.
    pub fn open_observed(
        path: impl AsRef<Path>,
        options: Options,
        observe: impl FnMut(&'static str),
    ) -> Result<Self> {
        Self::open_with_mode(path, options, observe, ReaderMode::Buffered)
    }
    fn open_with_mode(
        path: impl AsRef<Path>,
        options: Options,
        mut observe: impl FnMut(&'static str),
        reader_mode: ReaderMode,
    ) -> Result<Self> {
        if options.flush_entries == 0 || options.flush_entries > options.memory.max_entries {
            return Err(Error::Limit("flush threshold"));
        }
        if options.compaction.max_inputs == 0
            || options.compaction.max_inputs > catalog::MAX_FILES
            || options.compaction.l0_trigger > options.compaction.max_inputs
            || options.compaction.max_output_bytes < stratum_table::FOOTER_BYTES as u64
        {
            return Err(Error::Limit("compaction options"));
        }
        let path = path.as_ref().to_path_buf();
        match fs::create_dir(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
        let directory = File::open(&path)?;
        File::open(
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?
        .sync_all()?;
        let mut owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.join("OWNER"))?;
        owner.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => Error::Locked,
            TryLockError::Error(e) => Error::Io(e),
        })?;
        observe("owner-locked");
        if !path.join("CATALOG").exists() {
            for item in fs::read_dir(&path)? {
                if item?.file_name() != "OWNER" {
                    return Err(Error::Corrupt("missing catalog in nonempty directory"));
                }
            }
            let created = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path.join("CATALOG"))?;
            observe("catalog-created");
            created.sync_all()?;
            observe("catalog-file-synced");
            directory.sync_all()?;
            observe("catalog-directory-synced");
        }
        let mut catalog = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path.join("CATALOG"))?;
        let mut state = catalog::recover(&mut catalog)?;
        // Include orphan namespace in reservation, but never adopt its contents.
        for entry in fs::read_dir(&path)? {
            if let Some(id) = managed_id(&entry?.file_name().to_string_lossy()) {
                state.next = state.next.max(
                    id.checked_add(1)
                        .ok_or(Error::Limit("file ID exhaustion"))?,
                );
            }
        }
        if state.wals.is_empty() {
            if owner.metadata()?.len() != 0 {
                return Err(Error::Corrupt("initialized owner without live catalog"));
            }
            if state.revision != 0 && !state.tables.is_empty() {
                return Err(Error::Corrupt("no active WAL"));
            }
            let id = state.next;
            state.next = id
                .checked_add(1)
                .ok_or(Error::Limit("file ID exhaustion"))?;
            catalog::append(&mut catalog, &mut state, None)?;
            observe("initial-reserved");
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(wal_path(&path, id))?;
            observe("initial-wal-created");
            file.sync_all()?;
            observe("initial-wal-file-synced");
            directory.sync_all()?;
            observe("initial-wal-synced");
            state.wals.push(id);
            catalog::append(&mut catalog, &mut state, None)?;
            observe("initial-committed");
        }
        // A durable initialization marker distinguishes a lost catalog prefix
        // from legitimate interrupted creation. No ACK can precede this barrier.
        owner.seek(SeekFrom::Start(0))?;
        owner.write_all(b"STRATUM1")?;
        owner.sync_all()?;
        directory.sync_all()?;
        observe("owner-initialized");
        let mut floor = state.floor;
        let mut tables = Vec::new();
        let mut remaining_index = options.max_total_index_bytes;
        let mut remaining_filter = options.max_total_filter_bytes;
        for &id in &state.tables {
            let table_options = stratum_table::Options {
                max_index_bytes: options.table.max_index_bytes.min(remaining_index),
                ..options.table
            };
            let mut table = reader_mode.open(
                table_path(&path, id),
                table_options,
                remaining_filter.min(stratum_table::MAX_FILTER_BYTES),
            )?;
            remaining_filter -= table.filter_bytes();
            remaining_index -= table.stats().index_bytes;
            for record in table.iter() {
                floor = floor.max(record?.sequence);
            }
            tables.push((id, table));
        }
        let mut wals = Vec::new();
        for &id in &state.wals {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(wal_path(&path, id))?;
            let wal = Wal::recover_exclusive(file, options.memory)?;
            floor = floor.max(wal.last_sequence().as_u64());
            wals.push(wal);
        }
        let mut active = wals.pop().ok_or(Error::Corrupt("no active WAL"))?;
        active.advance_sequence_floor(floor)?;
        let active_writes = active.recovery().records;
        let frozen = wals.pop();
        let stage = if frozen.is_some() {
            Stage::Frozen
        } else {
            Stage::Idle
        };
        Ok(Self {
            path,
            directory,
            _owner: owner,
            catalog,
            state,
            options,
            active,
            active_writes,
            frozen,
            tables,
            reader_mode,
            stage,
            new_wal: None,
            allocated: 0,
            output: 0,
            retired: None,
            poisoned: false,
            fault: None,
            compaction_fault: None,
            compaction_stats: CompactionStats::default(),
        })
    }
    fn ready(&self) -> Result<()> {
        if self.poisoned {
            Err(Error::Poisoned)
        } else {
            Ok(())
        }
    }
    /// Greatest sequence across all sources wins, including authoritative deletions.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.ready()?;
        let mut best: Option<Record> = None;
        for wal in std::iter::once(&self.active).chain(self.frozen.iter()) {
            if let Some(v) = wal.version(key)? {
                let record = Record {
                    sequence: v.sequence().as_u64(),
                    key: key.to_vec(),
                    value: match v.state() {
                        ValueState::Present(v) => Some(v.clone()),
                        ValueState::Tombstone => None,
                    },
                };
                choose(&mut best, record);
            }
        }
        for (_, table) in &mut self.tables {
            if let Some(record) = table.get(key)? {
                choose(&mut best, record);
            }
        }
        Ok(best.and_then(|r| r.value))
    }
    /// Durable mutation; flushes before admission when the tiny threshold is reached.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<u64> {
        self.mutate(key, Some(value))
    }
    /// Durable tombstone that suppresses older tables.
    pub fn delete(&mut self, key: &[u8]) -> Result<u64> {
        self.mutate(key, None)
    }
    fn mutate(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<u64> {
        self.ready()?;
        if self.stage != Stage::Idle && self.stage != Stage::Retired {
            return Err(Error::Flushing);
        }
        if self.active.usage().entries >= self.options.flush_entries
            || self.active_writes >= self.options.flush_entries as u64
        {
            self.flush()?;
            if self.compact_if_needed()? {
                self.cleanup()?;
            }
        }
        let result = self.active.mutate_observed(key, value, |_| {});
        if self.active.is_poisoned() {
            self.poisoned = true;
        }
        let seq = result?.as_u64();
        self.active_writes += 1;
        Ok(seq)
    }
    /// Last sequence across all installed generations.
    pub fn last_sequence(&self) -> u64 {
        self.active.last_sequence().as_u64()
    }
    /// Current completed flush boundary.
    pub fn stage(&self) -> Stage {
        self.stage
    }
    /// Inject a single catalog failure, consumed at the next append.
    pub fn inject_fault(&mut self, fault: Fault) {
        self.fault = Some(fault);
    }
    fn edit(&mut self) -> Result<()> {
        catalog::append(&mut self.catalog, &mut self.state, self.fault.take())
    }
    fn reserve(&mut self) -> Result<u64> {
        let id = self.state.next;
        self.state.next = id.checked_add(1).ok_or(Error::Limit("file IDs"))?;
        self.edit()?;
        Ok(id)
    }
    /// Drive the same explicit machine used by stepwise observers/future workers.
    pub fn flush(&mut self) -> Result<()> {
        loop {
            if self.flush_step()? == Stage::Retired {
                return Ok(());
            }
        }
    }
    /// Complete one install boundary. Reads remain valid between successful steps.
    /// Writes are rejected during the transition. Any failure is indeterminate and
    /// poisons all operations; reopen decides authority from the durable catalog.
    pub fn flush_step(&mut self) -> Result<Stage> {
        self.ready()?;
        self.poisoned = true;
        match self.step() {
            Ok(stage) => {
                self.stage = stage;
                self.poisoned = false;
                Ok(stage)
            }
            Err(e) => Err(Error::Indeterminate(Box::new(e))),
        }
    }
    fn step(&mut self) -> Result<Stage> {
        match self.stage {
            Stage::Idle | Stage::Retired => {
                if self.active.usage().entries == 0 {
                    return Ok(Stage::Retired);
                }
                self.state.floor = self.last_sequence();
                self.allocated = self.reserve()?;
                Ok(Stage::Reserved)
            }
            Stage::Reserved => {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(wal_path(&self.path, self.allocated))?;
                let mut wal = Wal::recover_exclusive(file, self.options.memory)?;
                wal.advance_sequence_floor(self.last_sequence())?;
                self.directory.sync_all()?;
                self.new_wal = Some(wal);
                Ok(Stage::WalSynced)
            }
            Stage::WalSynced => {
                self.state.wals.push(self.allocated);
                self.edit()?;
                Ok(Stage::RotationCommitted)
            }
            Stage::RotationCommitted => {
                self.frozen = Some(std::mem::replace(
                    &mut self.active,
                    self.new_wal.take().ok_or(Error::Corrupt("pending WAL"))?,
                ));
                self.active_writes = 0;
                Ok(Stage::Frozen)
            }
            Stage::Frozen => {
                self.output = self.reserve()?;
                Ok(Stage::TableReserved)
            }
            Stage::TableReserved => {
                let records = self
                    .frozen
                    .as_ref()
                    .ok_or(Error::Corrupt("frozen WAL"))?
                    .iter()?
                    .map(|(key, v)| RecordRef {
                        sequence: v.sequence().as_u64(),
                        key,
                        value: match v.state() {
                            ValueState::Present(v) => Some(v),
                            ValueState::Tombstone => None,
                        },
                    });
                stratum_table::write_table(
                    temp_path(&self.path, self.output),
                    records,
                    stratum_table::Options {
                        max_index_bytes: self.options.table.max_index_bytes.min(
                            self.options.max_total_index_bytes.saturating_sub(
                                self.tables
                                    .iter()
                                    .map(|(_, t)| t.stats().index_bytes)
                                    .sum::<usize>(),
                            ),
                        ),
                        ..self.options.table
                    },
                )?;
                Ok(Stage::TableSynced)
            }
            Stage::TableSynced => {
                // Hard-link publication has rename semantics but atomically refuses
                // replacement even if an external actor created the destination.
                fs::hard_link(
                    temp_path(&self.path, self.output),
                    table_path(&self.path, self.output),
                )?;
                Ok(Stage::TableLinked)
            }
            Stage::TableLinked => {
                fs::remove_file(temp_path(&self.path, self.output))?;
                Ok(Stage::TableNamed)
            }
            Stage::TableNamed => {
                self.directory.sync_all()?;
                Ok(Stage::DirectorySynced)
            }
            Stage::DirectorySynced => {
                self.state.tables.push(self.output);
                self.state.levels.push(0);
                self.retired = Some(self.state.wals.remove(0));
                self.edit()?;
                Ok(Stage::CatalogCommitted)
            }
            Stage::CatalogCommitted => {
                self.tables.push((
                    self.output,
                    self.reader_mode.open(
                        table_path(&self.path, self.output),
                        self.options.table,
                        self.options
                            .max_total_filter_bytes
                            .saturating_sub(
                                self.tables
                                    .iter()
                                    .map(|(_, table)| table.filter_bytes())
                                    .sum::<usize>(),
                            )
                            .min(stratum_table::MAX_FILTER_BYTES),
                    )?,
                ));
                self.frozen = None;
                Ok(Stage::Published)
            }
            Stage::Published => {
                if let Some(id) = self.retired.take() {
                    remove_if_present(&wal_path(&self.path, id))?;
                }
                self.directory.sync_all()?;
                Ok(Stage::Retired)
            }
        }
    }
    /// List nonauthoritative managed files; no directory scan can install them.
    pub fn orphans(&self) -> Result<Vec<PathBuf>> {
        self.ready()?;
        self.orphans_unchecked()
    }
    fn orphans_unchecked(&self) -> Result<Vec<PathBuf>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(id) = managed_id(&name) {
                let live = (name.ends_with(".wal") && self.state.wals.contains(&id))
                    || (name.ends_with(".sst") && self.state.tables.contains(&id));
                if !live {
                    if out.len() == catalog::MAX_FILES {
                        return Err(Error::Limit("orphan listing; remove in bounded batches"));
                    }
                    out.push(entry.path());
                }
            }
        }
        Ok(out)
    }
    /// Retry orphan deletion when idle; first persist the namespace high-water mark.
    pub fn cleanup(&mut self) -> Result<()> {
        self.ready()?;
        if !matches!(self.stage, Stage::Idle | Stage::Retired) {
            return Err(Error::Flushing);
        }
        self.poisoned = true;
        let result = (|| {
            self.edit()?;
            for entry in fs::read_dir(&self.path)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if let Some(id) = managed_id(&name) {
                    let live = (name.ends_with(".wal") && self.state.wals.contains(&id))
                        || (name.ends_with(".sst") && self.state.tables.contains(&id));
                    if !live {
                        remove_if_present(&entry.path())?;
                    }
                }
            }
            self.directory.sync_all()?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                self.poisoned = false;
                Ok(())
            }
            Err(e) => Err(Error::Indeterminate(Box::new(e))),
        }
    }
}
fn choose(best: &mut Option<Record>, record: Record) {
    if best.as_ref().is_none_or(|b| record.sequence > b.sequence) {
        *best = Some(record);
    }
}
fn managed_id(name: &str) -> Option<u64> {
    let (id, ext) = name.split_once('.')?;
    if !matches!(ext, "wal" | "sst" | "tmp")
        || id.len() != 20
        || !id.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    id.parse().ok()
}
fn wal_path(path: &Path, id: u64) -> PathBuf {
    path.join(format!("{id:020}.wal"))
}
fn table_path(path: &Path, id: u64) -> PathBuf {
    path.join(format!("{id:020}.sst"))
}
fn temp_path(path: &Path, id: u64) -> PathBuf {
    path.join(format!("{id:020}.tmp"))
}
fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}
