use crate::{Error, FOOTER_BYTES, Options, Stats, format};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
};
use stratum_format::{Codec, RecordRef, crc32};

/// Create a new immutable table from strictly ascending, unique keys.
///
/// Validates sequences and record sizes with the record-v1 codec. Syncs the file,
/// but publication and parent-directory sync belong to the catalog layer. The
/// parent must be private: callers must not replace the path during creation.
///
/// # Errors
/// Returns ordering, admission, codec, write or sync errors. Existing files are
/// never overwritten. On failure after creation, removes only this newly created
/// path; cleanup failure retains both errors. Process death/panic can leave an
/// uncommitted partial file, which must never be treated as catalog authority.
pub fn write_table<'a>(
    path: impl AsRef<Path>,
    records: impl IntoIterator<Item = RecordRef<'a>>,
    options: Options,
) -> Result<Stats, Error> {
    create_with(path.as_ref(), records, options, std::fs::File::sync_all)
}

fn create_with<'a>(
    path: &Path,
    records: impl IntoIterator<Item = RecordRef<'a>>,
    options: Options,
    sync: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
) -> Result<Stats, Error> {
    let options = options.validate()?;
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let result = write_to(&mut file, records, options).and_then(|stats| {
        sync(&file)?;
        Ok(stats)
    });
    drop(file);
    match result {
        Ok(stats) => Ok(stats),
        Err(cause) => match fs::remove_file(path) {
            Ok(()) => Err(cause),
            Err(cleanup) => Err(Error::Cleanup {
                cause: Box::new(cause),
                cleanup,
            }),
        },
    }
}

struct Builder<'a, W> {
    output: &'a mut W,
    options: Options,
    stats: Stats,
    index: Vec<u8>,
    block: Vec<u8>,
    first: Vec<u8>,
    last: Vec<u8>,
    count: u32,
    work: WriterWork,
}
impl<W: Write> Builder<'_, W> {
    fn flush_block(&mut self) -> Result<(), Error> {
        if self.count == 0 {
            return Ok(());
        }
        let entry_len = 24 + self.first.len() + self.last.len();
        let index_len = self
            .index
            .len()
            .checked_add(entry_len)
            .ok_or(Error::Range)?;
        if index_len > self.options.max_index_bytes {
            return Err(Error::Limit("index bytes"));
        }
        if self.stats.blocks >= self.options.max_blocks {
            return Err(Error::Limit("blocks"));
        }
        let block_len = self.block.len() + 4;
        let end = self
            .stats
            .data_bytes
            .checked_add(block_len as u64)
            .ok_or(Error::Range)?;
        let total = end
            .checked_add(index_len as u64)
            .and_then(|n| n.checked_add(FOOTER_BYTES as u64))
            .ok_or(Error::Range)?;
        if total > self.options.max_file_bytes {
            return Err(Error::Limit("file bytes"));
        }
        self.output.write_all(&self.block)?;
        self.output.write_all(&crc32(&self.block).to_le_bytes())?;
        self.index
            .extend_from_slice(&self.stats.data_bytes.to_le_bytes());
        self.index
            .extend_from_slice(&(block_len as u32).to_le_bytes());
        self.index.extend_from_slice(&self.count.to_le_bytes());
        self.index
            .extend_from_slice(&(self.first.len() as u32).to_le_bytes());
        self.index
            .extend_from_slice(&(self.last.len() as u32).to_le_bytes());
        self.index.extend_from_slice(&self.first);
        self.index.extend_from_slice(&self.last);
        self.work.peak_index_bytes = self.work.peak_index_bytes.max(self.index.len());
        self.stats.data_bytes = end;
        self.stats.blocks += 1;
        self.block.clear();
        self.count = 0;
        Ok(())
    }
    fn push(&mut self, record: RecordRef<'_>) -> Result<(), Error> {
        if self.stats.records > 0 && self.last.as_slice() >= record.key {
            return Err(Error::Order);
        }
        let encoded = Codec::default().encode(record)?;
        self.work.peak_encoded_bytes = self.work.peak_encoded_bytes.max(encoded.len());
        if self.count > 0 && self.block.len() + encoded.len() + 4 > self.options.target_block_bytes
        {
            self.flush_block()?;
        }
        if self.count == 0 {
            self.first.clear();
            self.first.extend_from_slice(record.key);
        }
        self.last.clear();
        self.last.extend_from_slice(record.key);
        self.block.extend_from_slice(&encoded);
        self.work.peak_block_bytes = self.work.peak_block_bytes.max(self.block.len());
        self.count += 1; // block byte ceiling / record overhead < u32::MAX
        self.stats.records = self.stats.records.checked_add(1).ok_or(Error::Range)?;
        Ok(())
    }
    fn finish(
        mut self,
        filter: Option<(stratum_bloom::Filter, u64)>,
    ) -> Result<(Stats, WriterWork), Error> {
        self.flush_block()?;
        self.stats.index_bytes = self.index.len();
        self.stats.file_bytes =
            self.stats.data_bytes + self.index.len() as u64 + FOOTER_BYTES as u64;
        let filter_bytes = if let Some((filter, expected)) = filter {
            if self.stats.records != expected {
                return Err(Error::Boundary);
            }
            filter.encode()
        } else {
            Vec::new()
        };
        self.stats.file_bytes += filter_bytes.len() as u64;
        if self.stats.file_bytes > self.options.max_file_bytes {
            return Err(Error::Limit("file bytes"));
        }
        self.output.write_all(&self.index)?;
        self.output.write_all(&filter_bytes)?;
        let mut footer = format::footer(self.stats, crc32(&self.index));
        if !filter_bytes.is_empty() {
            footer[8..12].copy_from_slice(&2u32.to_le_bytes());
            footer[12..16].copy_from_slice(&(filter_bytes.len() as u32).to_le_bytes());
            let crc = crc32(&footer[..60]);
            footer[60..64].copy_from_slice(&crc.to_le_bytes());
        }
        self.output.write_all(&footer)?;
        Ok((self.stats, self.work))
    }
}

pub(crate) fn write_to<'a>(
    output: &mut impl Write,
    records: impl IntoIterator<Item = RecordRef<'a>>,
    options: Options,
) -> Result<Stats, Error> {
    write_to_filtered(output, records, options, None)
}

fn write_to_filtered<'a>(
    output: &mut impl Write,
    records: impl IntoIterator<Item = RecordRef<'a>>,
    options: Options,
    mut filter: Option<(stratum_bloom::Filter, u64)>,
) -> Result<Stats, Error> {
    let mut builder = Builder {
        output,
        options,
        stats: Stats::default(),
        index: Vec::new(),
        block: Vec::new(),
        first: Vec::new(),
        last: Vec::new(),
        count: 0,
        work: WriterWork::default(),
    };
    for record in records {
        if let Some((filter, expected)) = &mut filter {
            if builder.stats.records >= *expected {
                return Err(Error::Boundary);
            }
            filter.insert(record.key);
        }
        builder.push(record)?;
    }
    builder.finish(filter).map(|(stats, _)| stats)
}

/// Maximum logical buffer lengths observed by one incremental writer. Vec capacity,
/// allocator overhead and the two boundary-key copies are additional.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WriterWork {
    pub peak_index_bytes: usize,
    pub peak_block_bytes: usize,
    pub peak_encoded_bytes: usize,
}

/// Bounded incremental v1 encoder borrowing an output sink. Retains one data block,
/// one encoded record and the admitted index, never the complete input/output.
/// The caller owns file creation, sync, publication and failed-output cleanup.
/// After any push error the writer must be discarded; finish never grants catalog
/// authority. Existing write_table remains the file-owning convenience API.
pub struct TableWriter<'a, W> {
    builder: Builder<'a, W>,
    failed: bool,
}
impl<'a, W: Write> TableWriter<'a, W> {
    /// Validate admission before accepting any records or writing bytes.
    /// # Errors
    /// Invalid options are rejected without touching the sink.
    pub fn new(output: &'a mut W, options: Options) -> Result<Self, Error> {
        Ok(Self {
            builder: Builder {
                output,
                options: options.validate()?,
                stats: Stats::default(),
                index: Vec::new(),
                block: Vec::new(),
                first: Vec::new(),
                last: Vec::new(),
                count: 0,
                work: WriterWork::default(),
            },
            failed: false,
        })
    }
    /// Encode one strictly increasing key, preserving its original sequence.
    /// # Errors
    /// Ordering, codec, admission and sink errors permanently fail this writer.
    pub fn push(&mut self, record: RecordRef<'_>) -> Result<(), Error> {
        if self.failed {
            return Err(Error::Io(std::io::Error::other("failed table writer")));
        }
        let result = self.builder.push(record);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    /// Write the final block, index and v1 footer; does not sync the sink.
    /// # Errors
    /// Propagates earlier failure, admission failure and sink errors.
    pub fn finish(self) -> Result<Stats, Error> {
        self.finish_with_work().map(|(stats, _)| stats)
    }
    /// Inspect peaks so far, including a failed push's already allocated buffers.
    pub fn work(&self) -> WriterWork {
        self.builder.work
    }
    /// Finish and return both format accounting and observed logical buffer peaks.
    /// # Errors
    /// Same errors as finish; caller retains responsibility for incomplete output.
    pub fn finish_with_work(self) -> Result<(Stats, WriterWork), Error> {
        if self.failed {
            return Err(Error::Io(std::io::Error::other("failed table writer")));
        }
        self.builder.finish(None)
    }
}

/// Create a v2 table with a bounded filter sized for an exact unique record count.
/// Tombstones count and are inserted. Duplicate keys remain errors.
/// # Errors
/// Same creation/cleanup contract as write_table, plus filter sizing/count errors.
pub fn write_table_with_filter<'a>(
    path: impl AsRef<Path>,
    records: impl IntoIterator<Item = RecordRef<'a>>,
    options: Options,
    expected_keys: u64,
) -> Result<Stats, Error> {
    let options = options.validate()?;
    let filter = stratum_bloom::Filter::new(expected_keys)?;
    let path = path.as_ref();
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let result = write_to_filtered(&mut file, records, options, Some((filter, expected_keys)))
        .and_then(|stats| {
            file.sync_all()?;
            Ok(stats)
        });
    drop(file);
    match result {
        Ok(stats) => Ok(stats),
        Err(cause) => match fs::remove_file(path) {
            Ok(()) => Err(cause),
            Err(cleanup) => Err(Error::Cleanup {
                cause: Box::new(cause),
                cleanup,
            }),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    struct FailAfter {
        left: usize,
    }
    impl Write for FailAfter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.left == 0 {
                return Err(io::Error::other("injected write failure"));
            }
            let n = self.left.min(bytes.len());
            self.left -= n;
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn filtered_every_output_byte_failure_propagates() {
        let records = [RecordRef {
            sequence: 1,
            key: b"k",
            value: None,
        }];
        let mut valid = Vec::new();
        write_to_filtered(
            &mut valid,
            records,
            Options::default(),
            Some((stratum_bloom::Filter::new(1).unwrap(), 1)),
        )
        .unwrap();
        for left in 0..valid.len() {
            assert!(matches!(
                write_to_filtered(
                    &mut FailAfter { left },
                    records,
                    Options::default(),
                    Some((stratum_bloom::Filter::new(1).unwrap(), 1))
                ),
                Err(Error::Io(_))
            ));
        }
    }
    #[test]
    fn sync_failure_cleans_created_file_and_cleanup_failure_is_explicit() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&root).unwrap();
        let path = root.join(format!(
            "table-sync-fault-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&path).unwrap();
        let output = path.join("table.sst");
        let result = create_with(&output, [], Options::default(), |_| {
            Err(io::Error::other("injected sync failure"))
        });
        assert!(matches!(result, Err(Error::Io(_))));
        assert!(!output.exists());
        let result = create_with(&output, [], Options::default(), |_| {
            // Deliberately violate private-parent ownership to exercise reporting.
            fs::remove_file(&output).unwrap();
            fs::create_dir(&output).unwrap();
            Err(io::Error::other("injected sync failure"))
        });
        assert!(matches!(result, Err(Error::Cleanup { .. })));
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn every_output_byte_failure_propagates() {
        let records = [RecordRef {
            sequence: 1,
            key: b"k",
            value: Some(b"value"),
        }];
        let mut valid = Vec::new();
        write_to(&mut valid, records, Options::default()).unwrap();
        for left in 0..valid.len() {
            assert!(matches!(
                write_to(&mut FailAfter { left }, records, Options::default()),
                Err(Error::Io(_))
            ));
        }
        assert!(
            write_to(
                &mut FailAfter { left: valid.len() },
                records,
                Options::default()
            )
            .is_ok()
        );
    }
}
