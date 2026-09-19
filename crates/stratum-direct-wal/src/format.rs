use crate::{Aligned, Alignment, Error, MAX_GROUP};
use std::io::Read;
use stratum_format::{Codec, Decode, RecordRef, crc32};
pub const HEADER: usize = 64;
pub const OVERHEAD: usize = 80;
const MAGIC: &[u8; 8] = b"STGRP001";
const END: &[u8; 8] = b"STEND001";
fn u32_at(b: &[u8], p: usize) -> usize {
    u32::from_le_bytes(b[p..p + 4].try_into().expect("fixed field")) as usize
}
fn u64_at(b: &[u8], p: usize) -> u64 {
    u64::from_le_bytes(b[p..p + 8].try_into().expect("fixed field"))
}
fn put32(b: &mut [u8], p: usize, n: usize) {
    b[p..p + 4].copy_from_slice(&(n as u32).to_le_bytes());
}
fn put64(b: &mut [u8], p: usize, n: u64) {
    b[p..p + 8].copy_from_slice(&n.to_le_bytes());
}
pub(crate) fn padded(n: usize, a: usize) -> Result<usize, Error> {
    n.checked_add(a - 1)
        .map(|n| n / a * a)
        .filter(|&n| n <= MAX_GROUP)
        .ok_or(Error::Invalid("group ceiling"))
}
pub(crate) fn encode(
    records: &[Vec<u8>],
    alignment: Alignment,
    physical: u64,
    logical: u64,
    first: u64,
) -> Result<Aligned, Error> {
    let payload: usize = records.iter().map(Vec::len).sum();
    let total = padded(payload + OVERHEAD, alignment.offset)?;
    let mut owner = Aligned::new(total, alignment.memory)?;
    let b = owner.bytes_mut();
    b[..8].copy_from_slice(MAGIC);
    put32(b, 8, total);
    put32(b, 12, payload);
    put32(b, 16, records.len());
    put32(b, 20, alignment.offset);
    put64(b, 24, first);
    put64(
        b,
        32,
        first
            .checked_add(
                records
                    .len()
                    .checked_sub(1)
                    .ok_or(Error::Invalid("empty group"))? as u64,
            )
            .ok_or(Error::Invalid("sequence exhausted"))?,
    );
    put64(b, 40, logical);
    put64(b, 48, physical);
    put32(b, 60, crc32(&b[..60]) as usize);
    let mut pos = HEADER;
    for r in records {
        b[pos..pos + r.len()].copy_from_slice(r);
        pos += r.len();
    }
    b[total - 16..total - 8].copy_from_slice(END);
    let crc = crc32(&b[..total - 8]);
    put32(b, total - 8, crc as usize);
    put32(b, total - 4, (!crc) as usize);
    Ok(owner)
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Recovery {
    pub physical_bytes: u64,
    pub logical_bytes: u64,
    pub last_sequence: u64,
    pub groups: u64,
    pub torn_tail_bytes: u64,
    pub max_buffer_bytes: usize,
}
fn read_some(reader: &mut impl Read, b: &mut [u8]) -> Result<usize, Error> {
    let mut n = 0;
    while n < b.len() {
        match reader.read(&mut b[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(Error::Io(e)),
        }
    }
    Ok(n)
}
/// Bounded streaming inspection. A callback sees only fully validated groups.
/// Callback effects must be discarded if a later group fails validation.
pub fn inspect(
    reader: &mut impl Read,
    mut visit: impl FnMut(RecordRef<'_>) -> Result<(), Error>,
) -> Result<Recovery, Error> {
    let mut state = Recovery::default();
    loop {
        let mut header = [0; HEADER];
        let n = read_some(reader, &mut header)?;
        if n < HEADER {
            state.torn_tail_bytes = n as u64;
            return Ok(state);
        }
        if &header[..8] != MAGIC
            || crc32(&header[..60]) as usize != u32_at(&header, 60)
            || header[56..60] != [0; 4]
        {
            return Err(Error::Invalid("group header"));
        }
        let total = u32_at(&header, 8);
        let payload = u32_at(&header, 12);
        let count = u32_at(&header, 16);
        let align = u32_at(&header, 20);
        let first = u64_at(&header, 24);
        let last = u64_at(&header, 32);
        if !align.is_power_of_two()
            || align > MAX_GROUP
            || !(OVERHEAD..=MAX_GROUP).contains(&total)
            || !total.is_multiple_of(align)
            || payload > total - OVERHEAD
            || count == 0
            || count > payload / stratum_format::OVERHEAD_BYTES
            || state.last_sequence.checked_add(1) != Some(first)
            || first.checked_add(count as u64 - 1) != Some(last)
            || u64_at(&header, 40) != state.logical_bytes
            || u64_at(&header, 48) != state.physical_bytes
            || padded(payload + OVERHEAD, align)? != total
        {
            return Err(Error::Invalid("group fields"));
        }
        let mut b = Vec::new();
        b.try_reserve_exact(total).map_err(|_| Error::Allocation)?;
        b.resize(total, 0);
        b[..HEADER].copy_from_slice(&header);
        state.max_buffer_bytes = state.max_buffer_bytes.max(total);
        let got = read_some(reader, &mut b[HEADER..])?;
        if got < total - HEADER {
            state.torn_tail_bytes = (HEADER + got) as u64;
            return Ok(state);
        }
        let crc = crc32(&b[..total - 8]);
        if &b[total - 16..total - 8] != END
            || u32_at(&b, total - 8) != crc as usize
            || u32_at(&b, total - 4) != (!crc) as usize
            || b[HEADER + payload..total - 16].iter().any(|&v| v != 0)
        {
            return Err(Error::Invalid("group integrity"));
        }
        // First pass validates every inner frame before any callback for this group.
        let mut pos = HEADER;
        for sequence in first..=last {
            match Codec::default().decode(&b[pos..HEADER + payload]) {
                Decode::Complete { record, consumed } if record.sequence == sequence => {
                    pos += consumed
                }
                _ => return Err(Error::Invalid("group record")),
            }
        }
        if pos != HEADER + payload {
            return Err(Error::Invalid("record count"));
        }
        pos = HEADER;
        for _ in 0..count {
            if let Decode::Complete { record, consumed } =
                Codec::default().decode(&b[pos..HEADER + payload])
            {
                visit(record)?;
                pos += consumed;
            }
        }
        state.physical_bytes = state
            .physical_bytes
            .checked_add(total as u64)
            .ok_or(Error::Invalid("physical overflow"))?;
        state.logical_bytes = state
            .logical_bytes
            .checked_add(payload as u64)
            .ok_or(Error::Invalid("logical overflow"))?;
        state.last_sequence = last;
        state.groups += 1;
    }
}
