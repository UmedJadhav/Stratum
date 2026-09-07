use crate::{Error, FOOTER_BYTES, MAX_BLOCK_BYTES, Options, Stats, VERSION};
use stratum_format::{Codec, Decode, MAX_KEY_BYTES, RecordRef, crc32};

pub(crate) const MAGIC: &[u8; 8] = b"STRATBL\0";

#[derive(Debug)]
pub(crate) struct Boundary {
    pub offset: u64,
    pub len: usize,
    pub count: u32,
    pub first: Vec<u8>,
    pub last: Vec<u8>,
}

pub(crate) fn u32_at(bytes: &[u8], at: usize) -> Result<u32, Error> {
    let raw = bytes
        .get(at..at.checked_add(4).ok_or(Error::Range)?)
        .ok_or(Error::Truncated("u32"))?;
    Ok(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
}
pub(crate) fn u64_at(bytes: &[u8], at: usize) -> Result<u64, Error> {
    let raw = bytes
        .get(at..at.checked_add(8).ok_or(Error::Range)?)
        .ok_or(Error::Truncated("u64"))?;
    let mut array = [0; 8];
    array.copy_from_slice(raw);
    Ok(u64::from_le_bytes(array))
}
pub(crate) fn usize_from(value: u64) -> Result<usize, Error> {
    usize::try_from(value).map_err(|_| Error::Range)
}
pub(crate) fn checksum(bytes: &[u8], expected: u32, part: &'static str) -> Result<(), Error> {
    if crc32(bytes) != expected {
        return Err(Error::Checksum(part));
    }
    Ok(())
}

pub(crate) fn footer(stats: Stats, index_crc: u32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(FOOTER_BYTES);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&stats.data_bytes.to_le_bytes());
    bytes.extend_from_slice(&(stats.index_bytes as u64).to_le_bytes());
    bytes.extend_from_slice(&(stats.blocks as u64).to_le_bytes());
    bytes.extend_from_slice(&stats.records.to_le_bytes());
    bytes.extend_from_slice(&stats.file_bytes.to_le_bytes());
    bytes.extend_from_slice(&index_crc.to_le_bytes());
    bytes.extend_from_slice(&crc32(&bytes).to_le_bytes());
    bytes
}

pub(crate) fn parse_footer(
    bytes: &[u8; FOOTER_BYTES],
    size: u64,
    options: Options,
) -> Result<(Stats, u32), Error> {
    checksum(&bytes[..60], u32_at(bytes, 60)?, "footer")?;
    if &bytes[..8] != MAGIC {
        return Err(Error::Magic);
    }
    let version = u32_at(bytes, 8)?;
    if version != VERSION && version != 2 {
        return Err(Error::Version(version));
    }
    if version == VERSION && u32_at(bytes, 12)? != 0 {
        return Err(Error::Reserved);
    }
    let filter_len = u32_at(bytes, 12)? as usize;
    if filter_len > crate::MAX_FILTER_BYTES {
        return Err(Error::Limit("filter bytes"));
    }
    let stats = Stats {
        data_bytes: u64_at(bytes, 16)?,
        index_bytes: usize_from(u64_at(bytes, 24)?)?,
        blocks: usize_from(u64_at(bytes, 32)?)?,
        records: u64_at(bytes, 40)?,
        file_bytes: u64_at(bytes, 48)?,
    };
    if stats.index_bytes > options.max_index_bytes {
        return Err(Error::Limit("index bytes"));
    }
    if stats.blocks > options.max_blocks {
        return Err(Error::Limit("blocks"));
    }
    if stats.file_bytes != size
        || stats
            .data_bytes
            .checked_add(stats.index_bytes as u64)
            .and_then(|n| n.checked_add(filter_len as u64))
            .and_then(|n| n.checked_add(FOOTER_BYTES as u64))
            != Some(size)
    {
        return Err(Error::Range);
    }
    if stats.blocks > stats.index_bytes / 24 {
        return Err(Error::Boundary);
    }
    if stats.blocks == 0 && (stats.data_bytes != 0 || stats.records != 0 || stats.index_bytes != 0)
    {
        return Err(Error::Boundary);
    }
    Ok((stats, u32_at(bytes, 56)?))
}

pub(crate) fn parse_index(bytes: &[u8], stats: Stats) -> Result<Vec<Boundary>, Error> {
    let mut entries: Vec<Boundary> = Vec::with_capacity(stats.blocks);
    let mut pos = 0usize;
    let mut end = 0u64;
    let mut records = 0u64;
    for _ in 0..stats.blocks {
        let offset = u64_at(bytes, pos)?;
        let len = usize_from(u32_at(bytes, pos + 8)? as u64)?;
        let count = u32_at(bytes, pos + 12)?;
        let first_len = usize_from(u32_at(bytes, pos + 16)? as u64)?;
        let last_len = usize_from(u32_at(bytes, pos + 20)? as u64)?;
        if first_len > MAX_KEY_BYTES || last_len > MAX_KEY_BYTES {
            return Err(Error::Limit("boundary key"));
        }
        if !(stratum_format::OVERHEAD_BYTES + 4..=MAX_BLOCK_BYTES).contains(&len) {
            return Err(Error::Limit("block bytes"));
        }
        if count == 0 || count as usize > (len - 4) / stratum_format::OVERHEAD_BYTES {
            return Err(Error::Boundary);
        }
        if offset != end {
            return Err(Error::Range);
        }
        end = offset.checked_add(len as u64).ok_or(Error::Range)?;
        if end > stats.data_bytes {
            return Err(Error::Range);
        }
        pos += 24; // metadata budget bounds pos well below usize::MAX
        let first_end = pos.checked_add(first_len).ok_or(Error::Range)?;
        let last_end = first_end.checked_add(last_len).ok_or(Error::Range)?;
        let first = bytes
            .get(pos..first_end)
            .ok_or(Error::Truncated("index key"))?;
        let last = bytes
            .get(first_end..last_end)
            .ok_or(Error::Truncated("index key"))?;
        if first > last
            || entries
                .last()
                .is_some_and(|prev| prev.last.as_slice() >= first)
        {
            return Err(Error::Order);
        }
        entries.push(Boundary {
            offset,
            len,
            count,
            first: first.to_vec(),
            last: last.to_vec(),
        });
        records = records.checked_add(count as u64).ok_or(Error::Range)?;
        pos = last_end;
    }
    if pos != bytes.len() || end != stats.data_bytes || records != stats.records {
        return Err(Error::Boundary);
    }
    Ok(entries)
}

pub(crate) fn decode(bytes: &[u8]) -> Result<(RecordRef<'_>, usize), Error> {
    match Codec::default().decode(bytes) {
        Decode::Complete { record, consumed } => Ok((record, consumed)),
        Decode::Incomplete { .. } => Err(Error::Truncated("record")),
        Decode::Invalid(error) => Err(Error::Record(error)),
    }
}

pub(crate) fn validate_block(bytes: &[u8], boundary: &Boundary) -> Result<(), Error> {
    let payload_len = bytes
        .len()
        .checked_sub(4)
        .ok_or(Error::Truncated("block"))?;
    checksum(&bytes[..payload_len], u32_at(bytes, payload_len)?, "block")?;
    let mut rest = &bytes[..payload_len];
    let mut previous: Option<&[u8]> = None;
    let mut count = 0u32;
    while !rest.is_empty() {
        let (record, consumed) = decode(rest)?;
        if previous.is_some_and(|key| key >= record.key) {
            return Err(Error::Order);
        }
        if count == 0 && record.key != boundary.first {
            return Err(Error::Boundary);
        }
        previous = Some(record.key);
        count = count.checked_add(1).ok_or(Error::Range)?;
        rest = &rest[consumed..];
    }
    if count != boundary.count || previous != Some(boundary.last.as_slice()) {
        return Err(Error::Boundary);
    }
    Ok(())
}
