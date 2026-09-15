//! Narrow unsafe opt-in adapter. Private ReaderMode is a construction capability:
//! safe default opens can never manufacture its mapped variant.
use crate::{Engine, Error, Options, Result, catalog};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use stratum_mmap::MappedTable;
use stratum_table::{ReadWork, Record, Stats, Table};

/// Current residency charged to one mapped engine session, including retired pins.
/// File bytes are virtual mappings, not RSS; metadata fields are serialized bytes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MappedUsage {
    pub readers: usize,
    pub file_bytes: u64,
    pub index_bytes: usize,
    pub filter_bytes: usize,
}
/// Request-owned version pin. Cloning the Arc retains exactly one mapping and
/// its admission charge. Old pins remain usable after replacement/cleanup/close.
pub struct MappedPin {
    table: MappedTable,
    // Fields drop in declaration order: unmap before releasing admission.
    _charge: Charge,
}
struct Charge {
    budget: Arc<Mutex<MappedUsage>>,
    stats: Stats,
    filter_bytes: usize,
}
impl MappedPin {
    /// Return an owned table mutation; None is absence, not a tombstone/error.
    pub fn get(&self, key: &[u8]) -> std::result::Result<Option<Record>, stratum_table::Error> {
        self.table.get(key)
    }
    /// Borrow values from this pinned version; dropping the engine is irrelevant.
    pub fn iter(
        &self,
    ) -> impl Iterator<Item = std::result::Result<stratum_format::RecordRef<'_>, stratum_table::Error>>
    {
        self.table.iter()
    }
    pub fn stats(&self) -> Stats {
        self.table.stats()
    }
}
impl Drop for Charge {
    fn drop(&mut self) {
        // Mutex poison cannot hide a resource release. No operation holding this
        // mutex calls user code. Taking its inner value restores accounting.
        let mut used = self.budget.lock().unwrap_or_else(|e| e.into_inner());
        used.readers -= 1;
        used.file_bytes -= self.stats.file_bytes;
        used.index_bytes -= self.stats.index_bytes;
        used.filter_bytes -= self.filter_bytes;
    }
}
pub(super) enum ReaderMode {
    Buffered,
    Mapped {
        budget: Arc<Mutex<MappedUsage>>,
        limits: MappedUsage,
    },
}
impl ReaderMode {
    pub(super) fn open(
        &self,
        path: impl AsRef<Path>,
        mut options: stratum_table::Options,
        filter_budget: usize,
    ) -> Result<TableReader> {
        match self {
            Self::Buffered => Ok(TableReader::Buffered(Table::open_with_filter_budget(
                path,
                options,
                filter_budget,
            )?)),
            Self::Mapped { budget, limits } => {
                let mut used = budget
                    .lock()
                    .map_err(|_| Error::Corrupt("mapping budget poisoned"))?;
                if used.readers >= limits.readers {
                    return Err(Error::Limit("mapped readers including retired pins"));
                }
                options.max_index_bytes = options
                    .max_index_bytes
                    .min(limits.index_bytes.saturating_sub(used.index_bytes));
                options.max_file_bytes = options
                    .max_file_bytes
                    .min(limits.file_bytes.saturating_sub(used.file_bytes));
                let filter_budget =
                    filter_budget.min(limits.filter_bytes.saturating_sub(used.filter_bytes));
                // SAFETY: this variant is only constructed by unsafe open_mapped,
                // whose caller promises immutable backing inodes through the last
                // pin, even beyond Engine drop. Engine writes only unique files,
                // synchronizes before mapping, and retires with unlink, not truncate.
                let table =
                    unsafe { MappedTable::open_with_filter_budget(path, options, filter_budget)? };
                used.readers += 1;
                used.file_bytes += table.stats().file_bytes;
                used.index_bytes += table.stats().index_bytes;
                used.filter_bytes += table.filter_bytes();
                drop(used);
                let charge = Charge {
                    budget: Arc::clone(budget),
                    stats: table.stats(),
                    filter_bytes: table.filter_bytes(),
                };
                Ok(TableReader::Mapped(Arc::new(MappedPin {
                    table,
                    _charge: charge,
                })))
            }
        }
    }
}
pub(super) enum TableReader {
    Buffered(Table),
    Mapped(Arc<MappedPin>),
}
impl TableReader {
    pub(super) fn stats(&self) -> Stats {
        match self {
            Self::Buffered(t) => t.stats(),
            Self::Mapped(t) => t.table.stats(),
        }
    }
    pub(super) fn filter_bytes(&self) -> usize {
        match self {
            Self::Buffered(t) => t.filter_bytes(),
            Self::Mapped(t) => t.table.filter_bytes(),
        }
    }
    pub(super) fn read_work(&self) -> ReadWork {
        match self {
            Self::Buffered(t) => t.read_work(),
            Self::Mapped(t) => t.table.read_work(),
        }
    }
    pub(super) fn get(
        &mut self,
        key: &[u8],
    ) -> std::result::Result<Option<Record>, stratum_table::Error> {
        match self {
            Self::Buffered(t) => t.get(key),
            Self::Mapped(t) => t.table.get(key),
        }
    }
    pub(super) fn iter(&mut self) -> ReaderIter<'_> {
        match self {
            Self::Buffered(t) => ReaderIter::Buffered(t.iter()),
            Self::Mapped(t) => ReaderIter::Mapped(t.table.iter()),
        }
    }
}
pub(super) enum ReaderIter<'a> {
    Buffered(stratum_table::TableIter<'a>),
    Mapped(stratum_table::mapped_decode::CheckedIter<'a, stratum_mmap::Mapping>),
}
impl Iterator for ReaderIter<'_> {
    type Item = std::result::Result<Record, stratum_table::Error>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Buffered(t) => t.next(),
            Self::Mapped(t) => t.next().map(|r| r.map(Record::from)),
        }
    }
}
impl Engine {
    /// Opt into cached mapped SST readers while keeping the ordinary reader as
    /// the safe default. Maps once per installed reader, never once per GET.
    ///
    /// # Safety
    /// No code or external process may overwrite/truncate any table inode used
    /// by this database until all mapped readers and returned MappedPin Arcs have
    /// dropped. This obligation continues after Engine drop and catalog removal,
    /// includes hard-link aliases, and excludes external directory replacement.
    /// The cooperative OWNER lock cannot enforce this against arbitrary writers.
    /// Engine operations satisfy the contract by create-new, sync, then map;
    /// replacement only unlinks old files. The caller must preserve it externally.
    /// # Errors
    /// Same recovery errors as open plus mapping/admission failures. Per-session
    /// live+retired mapped bytes use compaction.max_disk_bytes as a virtual-address
    /// budget; live+retired serialized index/filter use the existing aggregate
    /// budgets. At most catalog::MAX_FILES mappings may remain pinned per session.
    pub unsafe fn open_mapped(path: impl AsRef<Path>, options: Options) -> Result<Self> {
        // SAFETY: forwards the same directory/inode lifetime precondition.
        unsafe { Self::open_mapped_observed(path, options, |_| {}) }
    }
    /// Mapped construction with recovery observations for process-death tests.
    /// # Safety
    /// Same last-pin immutable-inode requirement as [`Self::open_mapped`].
    /// # Errors
    /// Same mapping, admission and recovery errors as [`Self::open_mapped`].
    pub unsafe fn open_mapped_observed(
        path: impl AsRef<Path>,
        options: Options,
        observe: impl FnMut(&'static str),
    ) -> Result<Self> {
        let mode = ReaderMode::Mapped {
            budget: Arc::new(Mutex::new(MappedUsage::default())),
            limits: MappedUsage {
                readers: catalog::MAX_FILES,
                file_bytes: options.compaction.max_disk_bytes,
                index_bytes: options.max_total_index_bytes,
                filter_bytes: options.max_total_filter_bytes,
            },
        };
        Self::open_with_mode(path, options, observe, mode)
    }
    /// Pin an installed mapped version for a request. Buffered mode returns None.
    /// This is table-local data: callers still need cross-source sequence selection.
    pub fn pin_mapped_table(&self, id: u64) -> Option<Arc<MappedPin>> {
        self.tables.iter().find_map(|(candidate, t)| match t {
            TableReader::Mapped(t) if *candidate == id => Some(Arc::clone(t)),
            _ => None,
        })
    }
    /// Residency for this engine session, including externally retained old pins.
    pub fn mapped_usage(&self) -> MappedUsage {
        match &self.reader_mode {
            ReaderMode::Buffered => MappedUsage::default(),
            ReaderMode::Mapped { budget, .. } => *budget.lock().unwrap_or_else(|e| e.into_inner()),
        }
    }
}
