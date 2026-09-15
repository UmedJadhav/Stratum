//! Atomic file-set replacement. Persistent authority is one catalog snapshot.
use crate::{Engine, Error, Result, Stage, catalog, table_path, temp_path};
use std::{
    fs::{self, OpenOptions},
    io::Write,
};
use stratum_compaction::{Merge, Tombstones};

/// Synchronous L0 -> L1 policy and transient output admission.
#[derive(Clone, Copy, Debug)]
pub struct CompactionOptions {
    /// Zero disables automatic compaction. Otherwise all L0 and L1 are selected
    /// once L0 reaches this file count. Explicit selections remain available.
    pub l0_trigger: usize,
    /// Maximum simultaneously borrowed input iterators/file cursors.
    pub max_inputs: usize,
    /// One output's physical file ceiling, also reserved before beginning.
    pub max_output_bytes: u64,
    /// Existing directory file lengths plus worst output must fit this ceiling.
    /// This is logical admission; external disk consumers can still cause ENOSPC.
    pub max_disk_bytes: u64,
}
impl Default for CompactionOptions {
    fn default() -> Self {
        Self {
            l0_trigger: 0,
            max_inputs: 64,
            max_output_bytes: 64 * 1024 * 1024,
            max_disk_bytes: 1 << 40,
        }
    }
}
/// Each before/after persistence boundary is observable by process-kill tests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompactionStage {
    BeforeReserve,
    Reserved,
    BeforeCreate,
    Created,
    Merged,
    BeforeFileSync,
    FileSynced,
    BeforeLink,
    Linked,
    BeforeUnlink,
    Named,
    BeforeDirectorySync,
    DirectorySynced,
    BeforeCatalog,
    CatalogCommitted,
    BeforePublish,
    Published,
}
/// Faults are consumed once by the next explicit/automatic compaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompactionFault {
    /// Fail before reading the record following this many output records.
    MergeAfter(u64),
    /// Return a real short write followed by an injected I/O error.
    WriteAfter(u64),
    FileSync,
    DirectorySync,
    CatalogWrite,
    CatalogSync,
}
/// Cumulative counters for this engine-open session, including failed attempts.
/// They survive cleanup and output retirement; export before closing the engine.
#[derive(Clone, Copy, Debug, Default)]
pub struct CompactionStats {
    pub attempts: u64,
    pub installed: u64,
    pub output_bytes: u64,
    pub input_read_bytes: u64,
    pub validation_read_bytes: u64,
    pub input_records: u64,
    pub output_records: u64,
    pub heap_pushes: u64,
    pub heap_pops: u64,
    pub peak_heads: usize,
    pub peak_head_bytes: usize,
    pub peak_input_index_bytes: usize,
    pub peak_writer_index_bytes: usize,
    pub peak_writer_block_bytes: usize,
    pub peak_writer_encoded_bytes: usize,
    pub peak_input_buffer_bound: usize,
    pub peak_disk_reserved_bytes: u64,
}
/// Inspect installed metadata. Levels are catalog authority; sequences decide GET.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableInfo {
    pub id: u64,
    pub level: u64,
    pub file_bytes: u64,
    pub records: u64,
}
struct Counted<'a> {
    file: &'a mut std::fs::File,
    bytes: &'a mut u64,
    left: Option<u64>,
}
impl Write for Counted<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let count = self.left.map_or(bytes.len(), |n| {
            bytes.len().min(usize::try_from(n).unwrap_or(usize::MAX))
        });
        if count == 0 && !bytes.is_empty() {
            return Err(std::io::Error::other("injected compaction write"));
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
fn fault_error() -> Error {
    Error::Io(std::io::Error::other("injected compaction failure"))
}
impl Engine {
    pub fn table_info(&self) -> Vec<TableInfo> {
        self.tables
            .iter()
            .zip(&self.state.levels)
            .map(|((id, t), level)| TableInfo {
                id: *id,
                level: *level,
                file_bytes: t.stats().file_bytes,
                records: t.stats().records,
            })
            .collect()
    }
    /// Logical block work across currently installed table handles. Both readers
    /// reset after eager open validation; the engine's later sequence-floor scan
    /// is included. Mapped work counts checked bytes, not disk reads/page faults.
    /// Take a before/after delta for a fixed live set.
    pub fn table_read_work(&self) -> stratum_table::ReadWork {
        self.tables
            .iter()
            .fold(stratum_table::ReadWork::default(), |mut sum, (_, table)| {
                let work = table.read_work();
                sum.bytes = sum.bytes.saturating_add(work.bytes);
                sum.blocks = sum.blocks.saturating_add(work.blocks);
                sum
            })
    }
    pub fn compaction_stats(&self) -> CompactionStats {
        self.compaction_stats
    }
    pub fn inject_compaction_fault(&mut self, fault: CompactionFault) {
        self.compaction_fault = Some(fault);
    }
    /// Apply configured trigger. Includes every L1 file and all L0 files, so the
    /// output is the sole L1 file. Zero threshold explicitly disables this policy.
    pub fn compact_if_needed(&mut self) -> Result<bool> {
        self.ready()?;
        let trigger = self.options.compaction.l0_trigger;
        if trigger == 0 || self.state.levels.iter().filter(|&&l| l == 0).count() < trigger {
            return Ok(false);
        }
        let selected = self.state.tables.clone();
        self.compact_selected(&selected)?;
        Ok(true)
    }
    /// Merge any distinct subset of live IDs. Partial selections retain tombstones.
    /// Selection including all L1 files becomes L1; otherwise output remains L0.
    /// Inputs remain physically present on both success and failure. `cleanup()`
    /// retires obsolete files idempotently after authority has been established.
    pub fn compact_selected(&mut self, selected: &[u64]) -> Result<()> {
        self.compact_selected_observed(selected, |_| {})
    }
    /// Same operation with observations before and after every publication barrier.
    /// Any failure after admission poisons the instance; reopening chooses the
    /// last complete checked catalog snapshot. Never retry on a poisoned handle.
    pub fn compact_selected_observed(
        &mut self,
        selected: &[u64],
        mut observe: impl FnMut(CompactionStage),
    ) -> Result<()> {
        self.ready()?;
        if !matches!(self.stage, Stage::Idle | Stage::Retired) {
            return Err(Error::Flushing);
        }
        if selected.is_empty() {
            return Ok(());
        }
        if selected.len() > self.options.compaction.max_inputs {
            return Err(Error::Limit("compaction inputs"));
        }
        let mut selected = selected.to_vec();
        selected.sort_unstable();
        if selected.windows(2).any(|p| p[0] == p[1])
            || selected.iter().any(|id| !self.state.tables.contains(id))
        {
            return Err(Error::Corrupt("invalid compaction selection"));
        }
        let output_limit = self
            .options
            .table
            .max_file_bytes
            .min(self.options.compaction.max_output_bytes);
        let mut disk = 0u64;
        let mut files = 0usize;
        for entry in fs::read_dir(&self.path)? {
            let metadata = entry?.metadata()?;
            disk = disk
                .checked_add(metadata.len())
                .ok_or(Error::Limit("disk bytes"))?;
            files += 1;
        }
        let reserved = disk
            .checked_add(2 * (40 + 16 * catalog::MAX_FILES as u64 + 128))
            .and_then(|n| n.checked_add(output_limit))
            .ok_or(Error::Limit("disk bytes"))?;
        if reserved > self.options.compaction.max_disk_bytes {
            return Err(Error::Limit("compaction disk overlap"));
        }
        if files + 2 > catalog::MAX_FILES {
            return Err(Error::Limit("physical file count"));
        }
        // Keep all existing reader metadata plus the prospective output within the
        // aggregate budget during publication, rather than discounting inputs early.
        let remaining_index = self
            .options
            .max_total_index_bytes
            .saturating_sub(self.tables.iter().map(|(_, t)| t.stats().index_bytes).sum());
        let options = stratum_table::Options {
            max_file_bytes: output_limit,
            max_index_bytes: self.options.table.max_index_bytes.min(remaining_index),
            ..self.options.table
        };
        self.compaction_stats.attempts = self.compaction_stats.attempts.saturating_add(1);
        self.compaction_stats.peak_disk_reserved_bytes =
            self.compaction_stats.peak_disk_reserved_bytes.max(reserved);
        self.poisoned = true;
        let fault = self.compaction_fault.take();
        let result = self.compact_inner(&selected, options, fault, &mut observe);
        match result {
            Ok(()) => {
                self.poisoned = false;
                Ok(())
            }
            Err(e) => Err(Error::Indeterminate(Box::new(e))),
        }
    }
    fn compact_inner(
        &mut self,
        selected: &[u64],
        options: stratum_table::Options,
        fault: Option<CompactionFault>,
        observe: &mut impl FnMut(CompactionStage),
    ) -> Result<()> {
        use CompactionStage::*;
        observe(BeforeReserve);
        let id = self.reserve()?;
        observe(Reserved);
        observe(BeforeCreate);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(temp_path(&self.path, id))?;
        observe(Created);
        let policy = if selected.len() == self.tables.len() && self.active.usage().entries == 0 {
            Tombstones::DropCovered
        } else {
            Tombstones::Keep
        };
        let index_bytes = self
            .tables
            .iter()
            .filter(|(id, _)| selected.binary_search(id).is_ok())
            .map(|(_, t)| t.stats().index_bytes)
            .sum();
        self.compaction_stats.peak_input_index_bytes = self
            .compaction_stats
            .peak_input_index_bytes
            .max(index_bytes);
        self.compaction_stats.peak_input_buffer_bound = self
            .compaction_stats
            .peak_input_buffer_bound
            .max(selected.len() * stratum_table::MAX_BLOCK_BYTES);
        let before: u64 = self.tables.iter().map(|(_, t)| t.read_work().bytes).sum();
        let write_result = (|| {
            let inputs = self
                .tables
                .iter_mut()
                .filter(|(id, _)| selected.binary_search(id).is_ok())
                .map(|(_, t)| t.iter())
                .collect();
            let mut merge = Merge::new(inputs, policy).map_err(Error::Merge)?;
            let mut output = Counted {
                file: &mut file,
                bytes: &mut self.compaction_stats.output_bytes,
                left: match fault {
                    Some(CompactionFault::WriteAfter(n)) => Some(n),
                    _ => None,
                },
            };
            let mut writer = stratum_table::TableWriter::new(&mut output, options)?;
            let result = (|| {
                let mut emitted = 0;
                loop {
                    if fault == Some(CompactionFault::MergeAfter(emitted)) {
                        return Err(fault_error());
                    }
                    let Some(record) = merge.next() else { break };
                    writer.push(record.map_err(Error::Merge)?.as_ref())?;
                    emitted += 1;
                }
                Ok(writer.finish_with_work()?)
            })();
            let stats = merge.stats();
            self.compaction_stats.input_records = self
                .compaction_stats
                .input_records
                .saturating_add(stats.input_records);
            self.compaction_stats.output_records = self
                .compaction_stats
                .output_records
                .saturating_add(stats.output_records);
            self.compaction_stats.heap_pushes = self
                .compaction_stats
                .heap_pushes
                .saturating_add(stats.heap_pushes);
            self.compaction_stats.heap_pops = self
                .compaction_stats
                .heap_pops
                .saturating_add(stats.heap_pops);
            self.compaction_stats.peak_heads =
                self.compaction_stats.peak_heads.max(stats.peak_heads);
            self.compaction_stats.peak_head_bytes = self
                .compaction_stats
                .peak_head_bytes
                .max(stats.peak_head_bytes);
            result
        })();
        let after: u64 = self.tables.iter().map(|(_, t)| t.read_work().bytes).sum();
        self.compaction_stats.input_read_bytes = self
            .compaction_stats
            .input_read_bytes
            .saturating_add(after.saturating_sub(before));
        let (stats, work) = write_result?;
        self.compaction_stats.peak_writer_block_bytes = self
            .compaction_stats
            .peak_writer_block_bytes
            .max(work.peak_block_bytes);
        self.compaction_stats.peak_writer_encoded_bytes = self
            .compaction_stats
            .peak_writer_encoded_bytes
            .max(work.peak_encoded_bytes);
        self.compaction_stats.peak_writer_index_bytes = self
            .compaction_stats
            .peak_writer_index_bytes
            .max(stats.index_bytes);
        observe(Merged);
        observe(BeforeFileSync);
        if fault == Some(CompactionFault::FileSync) {
            return Err(fault_error());
        }
        file.sync_all()?;
        drop(file);
        observe(FileSynced);
        observe(BeforeLink);
        fs::hard_link(temp_path(&self.path, id), table_path(&self.path, id))?;
        observe(Linked);
        observe(BeforeUnlink);
        fs::remove_file(temp_path(&self.path, id))?;
        observe(Named);
        observe(BeforeDirectorySync);
        if fault == Some(CompactionFault::DirectorySync) {
            return Err(fault_error());
        }
        self.directory.sync_all()?;
        observe(DirectorySynced);
        // Validate/open before authority changes: admission/read failure retains inputs.
        let table = self
            .reader_mode
            .open(table_path(&self.path, id), options, 0)?;
        self.compaction_stats.validation_read_bytes = self
            .compaction_stats
            .validation_read_bytes
            .saturating_add(table.stats().file_bytes);
        let level = if self
            .state
            .tables
            .iter()
            .zip(&self.state.levels)
            .all(|(id, l)| *l == 0 || selected.binary_search(id).is_ok())
        {
            1
        } else {
            0
        };
        let mut next = self.state.clone();
        next.version = 2;
        next.floor = self.last_sequence();
        let retained: Vec<_> = next
            .tables
            .iter()
            .copied()
            .zip(next.levels.iter().copied())
            .filter(|(id, _)| selected.binary_search(id).is_err())
            .collect();
        next.tables = retained.iter().map(|(id, _)| *id).collect();
        next.levels = retained.iter().map(|(_, level)| *level).collect();
        // Empty output is a valid 64-byte SST, deliberately not installed. It stays
        // orphan until cleanup; its bytes still count toward write amplification.
        if stats.records > 0 {
            next.tables.push(id);
            next.levels.push(level);
        }
        observe(BeforeCatalog);
        let catalog_fault = match fault {
            Some(CompactionFault::CatalogWrite) => Some(crate::Fault::CatalogWrite),
            Some(CompactionFault::CatalogSync) => Some(crate::Fault::CatalogSync),
            _ => self.fault.take(),
        };
        catalog::append(&mut self.catalog, &mut next, catalog_fault)?;
        self.state = next;
        observe(CatalogCommitted);
        observe(BeforePublish);
        self.tables
            .retain(|(id, _)| selected.binary_search(id).is_err());
        if stats.records > 0 {
            self.tables.push((id, table));
        }
        self.compaction_stats.installed = self.compaction_stats.installed.saturating_add(1);
        observe(Published);
        Ok(())
    }
}
