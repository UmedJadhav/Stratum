//! Conservative single-owner HTTP policy. Logical reservations, never RSS/free space.
use std::{
    fs,
    path::{Path, PathBuf},
    time::Instant,
};
use stratum_admission::{
    Config, Controller, DiskStats, Error, Mode, Pressure, Request, Terminal, Ticket, Usage,
    Watermark,
};
use stratum_background::Background;
pub(crate) const OUTPUT_CAP: u64 = 16 * 1024 * 1024;
pub(crate) const DIRECTORY_ALLOWANCE: u64 = 512 * 1024 * 1024;
const RESERVE: u64 = 4 * 1024 * 1024;
const REQUEST_CHARGE: u64 = 256 * 1024;
// One HTTP reservation covers <=8 mutations. Each encoded WAL record is at
// most 256 + 65536 + 36 = 65828 bytes; 8*65828 = 526624 < 1 MiB.
// Two workers/two outstanding Background jobs each have a 16 MiB output cap;
// expected_outputs reserves both even before creation. The separate 4 MiB
// reserve covers active WAL growth (32*65828) plus catalog overlap (131408).
const DISK_CHARGE: u64 = 1024 * 1024;
const MAX_FILES: usize = 8192;

pub(crate) fn config() -> Config {
    let slot = Usage {
        count: 1,
        bytes: REQUEST_CHARGE,
    };
    let bytes = Watermark {
        recovery: 2 << 20,
        soft: 4 << 20,
        hard: 8 << 20,
    };
    Config {
        ingress: slot,
        connection: slot,
        shard: slot,
        storage: slot,
        maintenance: Usage {
            count: 2,
            bytes: 2 * OUTPUT_CAP,
        },
        max_connections: 1,
        shards: 1,
        watermarks: [
            bytes,
            bytes,
            Watermark {
                recovery: 0,
                soft: 1,
                hard: 3,
            },
            Watermark {
                recovery: 4,
                soft: 8,
                hard: 16,
            },
            Watermark {
                recovery: 64 << 20,
                soft: 128 << 20,
                hard: 256 << 20,
            },
        ],
        slowdown_ticks: 25,
        max_stats_age: 1000,
    }
}
struct Held {
    ticket: Ticket,
    terminal: Terminal,
}
pub(crate) struct Admission {
    pub(crate) controller: Controller,
    root: PathBuf,
    origin: Instant,
    held: Option<Held>,
    pub(crate) disk: Option<DiskStats>,
    pub(crate) rejected: u64,
    pub(crate) lost_responses: u64,
    pub(crate) storage_uncertain: u64,
    pub(crate) last_error: Option<Error>,
}
impl Admission {
    pub(crate) fn new(root: PathBuf, cfg: Config) -> Result<Self, Error> {
        let mut controller = Controller::new(cfg)?;
        controller.open_connection(1)?;
        Ok(Self {
            controller,
            root,
            origin: Instant::now(),
            held: None,
            disk: None,
            rejected: 0,
            lost_responses: 0,
            storage_uncertain: 0,
            last_error: None,
        })
    }
    fn now(&self) -> Result<u64, Error> {
        u64::try_from(self.origin.elapsed().as_millis()).map_err(|_| Error::Overflow)
    }
    pub(crate) fn refresh(&mut self, db: &Background) -> Result<(), Error> {
        // Invalidate FIRST: an error must never leave old complete inventory usable.
        let now = self.now()?;
        let mut disk = self.disk.unwrap_or(DiskStats {
            capacity: DIRECTORY_ALLOWANCE,
            live: DIRECTORY_ALLOWANCE,
            pinned_obsolete: DIRECTORY_ALLOWANCE,
            retained_wal: DIRECTORY_ALLOWANCE,
            expected_outputs: 2 * OUTPUT_CAP,
            reserve: RESERVE,
            complete: false,
        });
        disk.complete = false;
        self.disk = Some(disk);
        self.controller.observe_disk(now, disk)?;
        let u = db.usage();
        let tables = db.table_info();
        let l0 = tables.iter().filter(|t| t.level == 0).count();
        // Candidate debt for the current trigger, not all future compaction work.
        // Current Background selects all tables when two L0 tables trigger it.
        let table_bytes = if l0 >= 2 {
            tables.iter().try_fold(0_u64, |sum, t| {
                sum.checked_add(t.file_bytes).ok_or(Error::Overflow)
            })?
        } else {
            0
        };
        let immutable = u64::try_from(u.immutable_payload_bytes).map_err(|_| Error::Overflow)?;
        self.controller.observe_shard(
            0,
            now,
            Pressure {
                active_bytes: u64::try_from(u.active_payload_bytes).map_err(|_| Error::Overflow)?,
                immutable_bytes: immutable,
                pending_flushes: u64::try_from(u.pending).map_err(|_| Error::Overflow)?,
                l0_overlap: u64::try_from(l0).map_err(|_| Error::Overflow)?,
                debt_bytes: table_bytes.checked_add(immutable).ok_or(Error::Overflow)?,
            },
        )?;
        if db.outstanding() != 0 || u.pending != 0 || db.stats().counters_incomplete {
            return Err(Error::IncompleteStats);
        }
        let total = directory_bytes(&self.root)?;
        disk.live = total;
        disk.pinned_obsolete = total;
        disk.retained_wal = total;
        disk.complete = true;
        // A complete over-budget inventory stays truthful; headroom decides admission.
        self.disk = Some(disk);
        self.controller.observe_disk(now, disk)?;
        Ok(())
    }
    pub(crate) fn before(&mut self, db: &Background, deadline: Instant) -> Result<(), Error> {
        let result = self.before_inner(db, deadline);
        if let Err(e) = result {
            self.rejected = self.rejected.saturating_add(1);
            self.last_error = Some(e);
        }
        result
    }
    fn before_inner(&mut self, db: &Background, deadline: Instant) -> Result<(), Error> {
        if Instant::now() >= deadline {
            return Err(Error::Deadline);
        }
        self.refresh(db)?;
        let now = self.now()?;
        let deadline = u64::try_from(
            deadline
                .checked_duration_since(self.origin)
                .ok_or(Error::Deadline)?
                .as_millis(),
        )
        .map_err(|_| Error::Overflow)?;
        if now >= deadline {
            return Err(Error::Deadline);
        }
        if self.held.is_some() {
            // The batch reservation covers <=8 operations; recheck stop and disk
            // before each one. Previously completed members are never rolled back.
            if self.controller.shard_mode(0)? == Mode::Stopped {
                return Err(Error::Stopped);
            }
            self.disk
                .ok_or(Error::IncompleteStats)?
                .headroom(self.controller.snapshot().disk_reserved)?;
        } else {
            let ticket = self.controller.reserve(
                now,
                Request {
                    connection: 1,
                    shard: 0,
                    bytes: REQUEST_CHARGE,
                    disk_bytes: DISK_CHARGE,
                    deadline,
                },
            )?;
            self.controller.begin(now, &ticket)?;
            self.held = Some(Held {
                ticket,
                terminal: Terminal::Uncertain,
            });
        }
        self.last_error = None;
        Ok(())
    }
    pub(crate) fn terminal(&mut self, terminal: Terminal, db: &Background) {
        if let Some(held) = &mut self.held {
            held.terminal = terminal;
        }
        if terminal == Terminal::Uncertain {
            self.storage_uncertain = self.storage_uncertain.saturating_add(1);
        }
        // Busy/failed publication remains fail-closed for the NEXT mutation.
        if let Err(e) = self.refresh(db) {
            self.last_error = Some(e);
        }
    }
    /// Called after write_response drops buffers and the socket is closed. Storage
    /// already returned; lost transport does NOT mean storage is still in flight.
    pub(crate) fn response_finished(&mut self, delivered: bool) -> Result<(), Error> {
        if let Some(held) = self.held.take() {
            if !delivered {
                self.lost_responses = self.lost_responses.saturating_add(1);
            }
            self.controller.finish(&held.ticket, held.terminal)?;
            self.controller.close_connection(1)?;
            self.controller.open_connection(1)?;
        }
        Ok(())
    }
    pub(crate) fn json(&self) -> String {
        let s = self.controller.snapshot();
        let complete = self.disk.is_some_and(|d| d.complete);
        let headroom = self
            .disk
            .and_then(|d| d.headroom(s.disk_reserved).ok())
            .map_or_else(|| "null".into(), |n| n.to_string());
        format!(
            "{{\"scope\":\"serialized_mutation_slot\",\"accounting\":\"logical_not_rss_or_free_space\",\"reserved_requests\":{},\"reserved_bytes\":{},\"disk_reserved_bytes\":{},\"directory_allowance_bytes\":{},\"inventory_complete\":{complete},\"reservation_headroom_bytes\":{headroom},\"mode\":\"{:?}\",\"rejected_mutations\":{},\"lost_mutation_responses\":{},\"uncertain_storage_results\":{},\"last_rejection_or_inventory_error\":{},\"storage_calls_in_flight\":0,\"response_credit_held\":{}}}",
            s.ingress.count,
            s.ingress.bytes,
            s.disk_reserved,
            DIRECTORY_ALLOWANCE,
            self.controller.shard_mode(0).unwrap_or(Mode::Stopped),
            self.rejected,
            self.lost_responses,
            self.storage_uncertain,
            self.last_error
                .map_or_else(|| "null".into(), |e| format!("\"{e:?}\"")),
            self.held.is_some()
        )
    }
}
fn directory_bytes(root: &Path) -> Result<u64, Error> {
    let entries = fs::read_dir(root).map_err(|_| Error::IncompleteStats)?;
    let mut total = 0_u64;
    for (index, entry) in entries.enumerate() {
        if index >= MAX_FILES {
            return Err(Error::Capacity);
        }
        let entry = entry.map_err(|_| Error::IncompleteStats)?;
        let name = entry.file_name();
        let name = name.to_str().ok_or(Error::IncompleteStats)?;
        let numbered = name.split_once('.').is_some_and(|(n, ext)| {
            n.len() == 20
                && n.bytes().all(|c| c.is_ascii_digit())
                && n.parse::<u64>().is_ok()
                && matches!(ext, "wal" | "sst" | "tmp")
        });
        if !matches!(name, "OWNER" | "CATALOG") && !numbered {
            return Err(Error::IncompleteStats);
        }
        let meta = fs::symlink_metadata(entry.path()).map_err(|_| Error::IncompleteStats)?;
        if !meta.is_file() {
            return Err(Error::IncompleteStats);
        }
        total = total.checked_add(meta.len()).ok_or(Error::Overflow)?;
        if total > DIRECTORY_ALLOWANCE {
            return Err(Error::DiskFull);
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> PathBuf {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&scratch).unwrap();
        let root = scratch.join(format!(
            "admission-inventory-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&root).unwrap();
        root
    }
    #[test]
    fn inventory_rejects_unknown_nested_symlink_and_excess_bytes() {
        let root = fixture();
        fs::write(root.join("OWNER"), b"123").unwrap();
        assert_eq!(directory_bytes(&root).unwrap(), 3);
        fs::create_dir(root.join("00000000000000000001.tmp")).unwrap();
        assert_eq!(directory_bytes(&root), Err(Error::IncompleteStats));
        fs::remove_dir(root.join("00000000000000000001.tmp")).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(root.join("OWNER"), root.join("00000000000000000001.tmp"))
                .unwrap();
            assert_eq!(directory_bytes(&root), Err(Error::IncompleteStats));
            fs::remove_file(root.join("00000000000000000001.tmp")).unwrap();
        }
        let file = fs::File::create(root.join("00000000000000000001.tmp")).unwrap();
        file.set_len(DIRECTORY_ALLOWANCE + 1).unwrap();
        assert_eq!(directory_bytes(&root), Err(Error::DiskFull));
    }
    #[test]
    fn inventory_scan_cardinality_is_bounded() {
        let root = fixture();
        for id in 0..=MAX_FILES {
            fs::File::create(root.join(format!("{id:020}.tmp"))).unwrap();
        }
        assert_eq!(directory_bytes(&root), Err(Error::Capacity));
    }
}
