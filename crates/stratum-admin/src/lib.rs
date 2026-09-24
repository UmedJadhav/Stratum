//! Offline read-only integrity checks and quiesced catalog-consistent copies.
//! All operations hold the permanent OWNER lock. No source recovery or repair.
mod catalog;
mod manifest;
use catalog::Catalog;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use stratum_format::{Codec, Decode, HEADER_BYTES, RecordRef};

/// Administrative failures retain originals and any partial destination.
#[derive(Debug)]
pub enum Error {
    /// Filesystem operation failure.
    Io(std::io::Error),
    /// A cooperating engine or administrator owns the directory.
    Locked(PathBuf),
    /// Invalid bytes, unsupported format, or unsafe path.
    Invalid { file: String, detail: String },
    /// Configured resource ceiling exceeded.
    Limit(&'static str),
    /// Backup requires a clean frame boundary; inspection is still available.
    TornTail,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "admin: {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
/// Result of an administrative operation.
pub type Result<T> = std::result::Result<T, Error>;
fn invalid<T>(file: impl Into<String>, detail: impl Into<String>) -> Result<T> {
    Err(Error::Invalid {
        file: file.into(),
        detail: detail.into(),
    })
}

/// Input-work limits; format-specific allocation ceilings also apply.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_directory_entries: usize,
    pub max_file_bytes: u64,
    pub max_total_bytes: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_directory_entries: 16_384,
            max_file_bytes: 16 << 30,
            max_total_bytes: 64 << 30,
        }
    }
}
/// Validated whole-file identity (CRC32 is not an authentication mechanism).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileInfo {
    pub name: String,
    pub bytes: u64,
    pub crc32: u32,
}
/// A permitted short suffix is reported, never truncated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tail {
    pub file: String,
    pub valid_bytes: u64,
    pub trailing_bytes: u64,
}
/// Physical integrity and authority report, not an application-level key oracle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub catalog_version: u64,
    pub revision: u64,
    pub next_file_id: u64,
    pub last_sequence: u64,
    pub wal_records: u64,
    pub table_records: u64,
    pub excluded_entries: usize,
    pub files: Vec<FileInfo>,
    pub tails: Vec<Tail>,
}

fn checked_path(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        if fs::symlink_metadata(ancestor)?.file_type().is_symlink() {
            return invalid(
                path.display().to_string(),
                "symlink components are unsupported",
            );
        }
    }
    Ok(())
}
fn regular(path: &Path) -> Result<File> {
    if !fs::symlink_metadata(path)?.is_file() {
        return invalid(path.display().to_string(), "expected regular file");
    }
    Ok(File::open(path)?)
}
fn lease(path: &Path) -> Result<File> {
    checked_path(path)?;
    if !fs::metadata(path)?.is_dir() {
        return invalid(path.display().to_string(), "expected directory");
    }
    let mut owner = regular(&path.join("OWNER"))?;
    lock(&owner, path)?;
    let mut marker = [0; 8];
    if owner.metadata()?.len() != 8 {
        return invalid("OWNER", "expected initialized STRATUM1 marker");
    }
    owner.read_exact(&mut marker)?;
    if &marker != b"STRATUM1" {
        return invalid("OWNER", "unsupported initialization marker");
    }
    Ok(owner)
}
fn lock(file: &File, path: &Path) -> Result<()> {
    file.try_lock().map_err(|e| match e {
        TryLockError::WouldBlock => Error::Locked(path.into()),
        TryLockError::Error(e) => Error::Io(e),
    })
}
fn fill(file: &mut File, bytes: &mut [u8]) -> Result<usize> {
    let mut n = 0;
    while n < bytes.len() {
        match file.read(&mut bytes[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(n)
}
fn frames(
    path: &Path,
    cap: usize,
    mut consume: impl FnMut(RecordRef<'_>) -> Result<()>,
) -> Result<Option<Tail>> {
    let mut file = regular(path)?;
    let mut frame = Vec::with_capacity(cap);
    let mut valid = 0;
    loop {
        frame.resize(HEADER_BYTES, 0);
        let got = fill(&mut file, &mut frame)?;
        if got == 0 {
            return Ok(None);
        }
        let trailing = if got < HEADER_BYTES {
            Some(got)
        } else {
            let needed = match Codec::default().decode(&frame) {
                Decode::Incomplete { needed } if needed <= cap => needed,
                other => {
                    return invalid(
                        path.display().to_string(),
                        format!("header at {valid}: {other:?}"),
                    );
                }
            };
            frame.resize(needed, 0);
            let got = fill(&mut file, &mut frame[HEADER_BYTES..])?;
            if got < needed - HEADER_BYTES {
                Some(HEADER_BYTES + got)
            } else {
                match Codec::default().decode(&frame) {
                    Decode::Complete { record, .. } => consume(record)?,
                    other => {
                        return invalid(
                            path.display().to_string(),
                            format!("frame at {valid}: {other:?}"),
                        );
                    }
                }
                valid += needed as u64;
                None
            }
        };
        if let Some(trailing) = trailing {
            return Ok(Some(Tail {
                file: path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into(),
                valid_bytes: valid,
                trailing_bytes: trailing as u64,
            }));
        }
    }
}
/// Inspect without changing source bytes or directory entries. Busy ownership fails.
/// # Errors
/// Returns lock, path, I/O, format corruption or configured resource-limit errors.
pub fn inspect(path: impl AsRef<Path>, limits: Limits) -> Result<Report> {
    let path = path.as_ref();
    let _owner = lease(path)?;
    inspect_locked(path, limits)
}
fn inspect_locked(path: &Path, limits: Limits) -> Result<Report> {
    let mut entries = 0usize;
    for entry in fs::read_dir(path)? {
        entry?;
        entries += 1;
        if entries > limits.max_directory_entries {
            return Err(Error::Limit("directory entries"));
        }
    }
    let cat_len = regular(&path.join("CATALOG"))?.metadata()?.len();
    if cat_len > 64 << 20 || cat_len > limits.max_file_bytes {
        return Err(Error::Limit("catalog bytes"));
    }
    let mut state = Catalog::default();
    let mut tails = Vec::new();
    if let Some(tail) = frames(&path.join("CATALOG"), 40 + 16 * 4096 + 128, |r| {
        state.apply(r)
    })? {
        tails.push(tail);
    }
    if state.wals.is_empty() {
        return invalid("CATALOG", "initialized database has no live WAL");
    }
    let mut names = vec!["OWNER".to_string(), "CATALOG".to_string()];
    names.extend(state.wals.iter().map(|id| format!("{id:020}.wal")));
    names.extend(state.tables.iter().map(|id| format!("{id:020}.sst")));
    let mut total = 0u64;
    for name in &names {
        let len = regular(&path.join(name))?.metadata()?.len();
        total = total.checked_add(len).ok_or(Error::Limit("total bytes"))?;
        if len > limits.max_file_bytes || total > limits.max_total_bytes {
            return Err(Error::Limit("file/total bytes"));
        }
    }
    let mut report = Report {
        catalog_version: state.version,
        revision: state.revision,
        next_file_id: state.next,
        last_sequence: state.floor,
        wal_records: 0,
        table_records: 0,
        excluded_entries: entries.saturating_sub(names.len()),
        files: Vec::new(),
        tails,
    };
    for id in state.wals {
        let name = format!("{id:020}.wal");
        let mut sequence = 0;
        if let Some(tail) = frames(&path.join(&name), stratum_format::MAX_RECORD_BYTES, |r| {
            if r.sequence <= sequence {
                return invalid(&name, "WAL sequence regression");
            }
            sequence = r.sequence;
            report.wal_records += 1;
            report.last_sequence = report.last_sequence.max(sequence);
            Ok(())
        })? {
            report.tails.push(tail);
        }
    }
    for id in state.tables {
        let name = format!("{id:020}.sst");
        let mut table =
            stratum_table::Table::open(path.join(&name), stratum_table::Options::default())
                .map_err(|e| Error::Invalid {
                    file: name.clone(),
                    detail: e.to_string(),
                })?;
        for record in table.iter() {
            let record = record.map_err(|e| Error::Invalid {
                file: name.clone(),
                detail: e.to_string(),
            })?;
            report.table_records += 1;
            report.last_sequence = report.last_sequence.max(record.sequence);
        }
    }
    for name in names {
        report.files.push(digest(path, &name)?);
    }
    report.files.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(report)
}
// Incremental IEEE CRC32; same polynomial as stratum-format, fixed copy buffer.
struct Crc(u32);
impl Crc {
    fn new() -> Self {
        Self(!0)
    }
    fn update(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 ^= u32::from(byte);
            for _ in 0..8 {
                self.0 = (self.0 >> 1) ^ (0xedb8_8320 & (0u32.wrapping_sub(self.0 & 1)));
            }
        }
    }
    fn finish(self) -> u32 {
        !self.0
    }
}
fn stream(input: File, output: Option<&mut File>) -> Result<(u64, u32)> {
    stream_observed(input, output, || Ok(()))
}
fn stream_observed(
    mut input: File,
    mut output: Option<&mut File>,
    mut chunk: impl FnMut() -> Result<()>,
) -> Result<(u64, u32)> {
    let mut buffer = [0; 64 * 1024];
    let mut bytes = 0;
    let mut crc = Crc::new();
    loop {
        let n = match input.read(&mut buffer) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            break;
        }
        if let Some(file) = &mut output {
            file.write_all(&buffer[..n])?;
        }
        crc.update(&buffer[..n]);
        bytes += n as u64;
        chunk()?;
    }
    Ok((bytes, crc.finish()))
}
fn digest(path: &Path, name: &str) -> Result<FileInfo> {
    let (bytes, crc32) = stream(regular(&path.join(name))?, None)?;
    Ok(FileInfo {
        name: name.into(),
        bytes,
        crc32,
    })
}
/// Copy progress boundary used by deterministic interruption demonstrations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    DestinationLocked,
    CatalogChunkCopied,
    FileSynced,
    Validated,
    Published,
}
/// Create a verified offline backup at an absent destination.
/// # Errors
/// Rejects live ownership, torn tails, incompatible/corrupt files and existing destinations.
pub fn backup(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    limits: Limits,
) -> Result<Report> {
    backup_observed(source, destination, limits, |_| Ok(()))
}
/// Backup with fallible observations; an error leaves the partial destination intact.
/// # Errors
/// Same as backup, plus observer errors. Never retries or removes partial output.
pub fn backup_observed(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    limits: Limits,
    observe: impl FnMut(Boundary) -> Result<()>,
) -> Result<Report> {
    transfer(
        source.as_ref(),
        destination.as_ref(),
        limits,
        false,
        observe,
    )
}
/// Restore a checked backup into a fresh database directory.
/// # Errors
/// Rejects absent/invalid manifests, mismatched copies and all backup errors.
pub fn restore(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    limits: Limits,
) -> Result<Report> {
    restore_observed(source, destination, limits, |_| Ok(()))
}
/// Restore with fallible observations for interruption testing.
/// # Errors
/// Same as restore; partial destinations are retained and never overwritten.
pub fn restore_observed(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    limits: Limits,
    observe: impl FnMut(Boundary) -> Result<()>,
) -> Result<Report> {
    transfer(source.as_ref(), destination.as_ref(), limits, true, observe)
}
fn transfer(
    source: &Path,
    destination: &Path,
    limits: Limits,
    restoring: bool,
    mut observe: impl FnMut(Boundary) -> Result<()>,
) -> Result<Report> {
    let _source_owner = lease(source)?;
    // Parse compatibility before scanning potentially large input or creating output.
    let expected = if restoring {
        Some(manifest::read(source)?)
    } else {
        None
    };
    let report = inspect_locked(source, limits)?;
    if !report.tails.is_empty() {
        return Err(Error::TornTail);
    }
    if let Some(expected) = expected {
        expected.verify(&report)?;
    }
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    checked_path(parent)?;
    fs::create_dir(destination)?; // atomic refusal of every existing path, even empty
    File::open(parent)?.sync_all()?;
    let mut owner = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(destination.join("OWNER"))?;
    lock(&owner, destination)?;
    owner.write_all(b"STRATUM1")?;
    owner.sync_all()?;
    File::open(destination)?.sync_all()?;
    observe(Boundary::DestinationLocked)?;
    let mut files: Vec<_> = report.files.iter().filter(|f| f.name != "OWNER").collect();
    files.sort_by_key(|f| f.name == "CATALOG");
    for info in files {
        let input = regular(&source.join(&info.name))?;
        input.sync_all()?;
        let catalog = info.name == "CATALOG";
        let output_path = destination.join(if catalog {
            "CATALOG.pending"
        } else {
            &info.name
        });
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&output_path)?;
        let (bytes, crc32) = stream_observed(input, Some(&mut output), || {
            if catalog {
                observe(Boundary::CatalogChunkCopied)?;
            }
            Ok(())
        })?;
        if bytes != info.bytes || crc32 != info.crc32 {
            return invalid(&info.name, "source changed during copy");
        }
        output.sync_all()?;
        if catalog {
            fs::hard_link(&output_path, destination.join("CATALOG"))?;
            fs::remove_file(output_path)?;
        }
        File::open(destination)?.sync_all()?;
        observe(Boundary::FileSynced)?;
    }
    let copied = inspect_locked(destination, limits)?;
    if report.files != copied.files || report.last_sequence != copied.last_sequence {
        return invalid("copy", "destination verification mismatch");
    }
    observe(Boundary::Validated)?;
    if !restoring {
        manifest::publish(destination, &report)?;
    }
    File::open(destination)?.sync_all()?;
    File::open(parent)?.sync_all()?;
    observe(Boundary::Published)?;
    Ok(copied)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incremental_crc_matches_format_codec_and_standard_vector() {
        let mut crc = Crc::new();
        crc.update(b"1234");
        crc.update(b"56789");
        assert_eq!(crc.finish(), 0xcbf4_3926);
        let bytes: Vec<_> = (0..200_003).map(|n| (n % 251) as u8).collect();
        let mut crc = Crc::new();
        for chunk in bytes.chunks(64 * 1024) {
            crc.update(chunk);
        }
        assert_eq!(crc.finish(), stratum_format::crc32(&bytes));
    }
}
