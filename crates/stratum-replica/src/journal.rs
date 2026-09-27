use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::{ClientId, Error, Operation, Record, RequestId, Sequence};

const MAGIC: [u8; 8] = *b"STRREP20";
const HEADER_LEN: usize = 28;
const MAX_PAYLOAD: usize = 1_048_576;
const MAX_JOURNAL_BYTES: u64 = 16 * 1_048_576;
const MAX_JOURNAL_RECORDS: usize = 65_536;

#[derive(Debug)]
pub(crate) struct Journal {
    file: File,
    records: Vec<Record>,
    bytes_len: u64,
    poisoned: bool,
}

impl Journal {
    pub(crate) fn open(directory: &Path, fresh: bool) -> Result<Self, Error> {
        if fresh {
            fs::create_dir(directory)?;
            File::open(
                directory
                    .parent()
                    .ok_or(Error::InvalidRoot("replica has no parent"))?,
            )?
            .sync_all()?;
        } else if !fs::symlink_metadata(directory)?.file_type().is_dir() {
            return Err(Error::InvalidRoot("replica path is not a directory"));
        }
        let path = directory.join("ordered.log");
        let mut file = if fresh {
            let file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&path)?;
            file.sync_all()?;
            File::open(directory)?.sync_all()?;
            file
        } else {
            if !fs::symlink_metadata(&path)?.file_type().is_file() {
                return Err(Error::InvalidRoot("ordered log is not a regular file"));
            }
            if fs::read_dir(directory)?.count() != 1 {
                return Err(Error::InvalidRoot("unknown or missing replica entries"));
            }
            OpenOptions::new().read(true).write(true).open(&path)?
        };
        let length = file.metadata()?.len();
        if length > MAX_JOURNAL_BYTES {
            return Err(Error::InvalidRoot("journal exceeds byte limit"));
        }
        let allocation =
            usize::try_from(length).map_err(|_| Error::InvalidRoot("journal length overflow"))?;
        let mut bytes = Vec::with_capacity(allocation);
        {
            let mut bounded = (&mut file).take(MAX_JOURNAL_BYTES + 1);
            bounded.read_to_end(&mut bytes)?;
        }
        if u64::try_from(bytes.len()).map_err(|_| Error::InvalidRoot("journal length overflow"))?
            > MAX_JOURNAL_BYTES
        {
            return Err(Error::InvalidRoot("journal exceeds byte limit"));
        }
        let (records, valid_len) = decode_all(&bytes)?;
        if valid_len != bytes.len() {
            file.set_len(
                u64::try_from(valid_len)
                    .map_err(|_| Error::CorruptJournal("journal length overflow"))?,
            )?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            file,
            records,
            bytes_len: u64::try_from(valid_len)
                .map_err(|_| Error::CorruptJournal("journal length overflow"))?,
            poisoned: false,
        })
    }

    pub(crate) fn append(&mut self, record: &Record) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::JournalPoisoned);
        }
        let encoded = encode(record)?;
        let encoded_len = u64::try_from(encoded.len()).map_err(|_| Error::RecordTooLarge)?;
        if self.records.len() >= MAX_JOURNAL_RECORDS
            || self
                .bytes_len
                .checked_add(encoded_len)
                .is_none_or(|length| length > MAX_JOURNAL_BYTES)
        {
            return Err(Error::RecordTooLarge);
        }
        if let Err(error) = self
            .file
            .write_all(&encoded)
            .and_then(|()| self.file.sync_data())
        {
            self.poisoned = true;
            return Err(Error::Io(error));
        }
        self.bytes_len = self
            .bytes_len
            .checked_add(encoded_len)
            .ok_or(Error::RecordTooLarge)?;
        self.records.push(record.clone());
        Ok(())
    }

    pub(crate) fn records(&self) -> &[Record] {
        &self.records
    }

    pub(crate) fn last_sequence(&self) -> Option<Sequence> {
        self.records.last().map(|record| record.sequence)
    }

    pub(crate) fn record(&self, sequence: Sequence) -> Option<&Record> {
        let index = usize::try_from(sequence.0.checked_sub(1)?).ok()?;
        self.records
            .get(index)
            .filter(|record| record.sequence == sequence)
    }
}

fn encode(record: &Record) -> Result<Vec<u8>, Error> {
    let payload = encode_record_payload(record)?;
    let payload_len = payload.len();
    let mut encoded = Vec::with_capacity(HEADER_LEN + payload_len);
    encoded.extend_from_slice(&MAGIC);
    let payload_len_bytes = u32::try_from(payload_len)
        .map_err(|_| Error::RecordTooLarge)?
        .to_le_bytes();
    encoded.extend_from_slice(&payload_len_bytes);
    encoded.extend_from_slice(&checksum(&encoded).to_le_bytes());
    encoded.extend_from_slice(&checksum(&payload).to_le_bytes());
    encoded.extend_from_slice(&payload);
    Ok(encoded)
}

pub(crate) fn encode_record_payload(record: &Record) -> Result<Vec<u8>, Error> {
    let (tag, key, value): (u8, &[u8], &[u8]) = match &record.operation {
        Operation::Put { key, value } => (1, key, value),
        Operation::Delete { key } => (2, key, &[]),
    };
    let key_len = u32::try_from(key.len()).map_err(|_| Error::RecordTooLarge)?;
    let value_len = u32::try_from(value.len()).map_err(|_| Error::RecordTooLarge)?;
    let payload_len = 8_usize
        .checked_mul(3)
        .and_then(|base| base.checked_add(1 + 4 + 4))
        .and_then(|base| base.checked_add(key.len()))
        .and_then(|base| base.checked_add(value.len()))
        .ok_or(Error::RecordTooLarge)?;
    if payload_len > MAX_PAYLOAD {
        return Err(Error::RecordTooLarge);
    }
    let mut payload = Vec::with_capacity(payload_len);
    payload.extend_from_slice(&record.sequence.0.to_le_bytes());
    payload.extend_from_slice(&record.request.client.0.to_le_bytes());
    payload.extend_from_slice(&record.request.serial.to_le_bytes());
    payload.push(tag);
    payload.extend_from_slice(&key_len.to_le_bytes());
    payload.extend_from_slice(&value_len.to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(value);
    Ok(payload)
}

fn decode_all(bytes: &[u8]) -> Result<(Vec<Record>, usize), Error> {
    let mut records = Vec::new();
    let mut offset = 0_usize;
    while offset < bytes.len() {
        if bytes.len() - offset < HEADER_LEN {
            break;
        }
        if bytes[offset..offset + 8] != MAGIC {
            return Err(Error::CorruptJournal("bad record magic"));
        }
        let expected_header = u64::from_le_bytes(
            bytes[offset + 12..offset + 20]
                .try_into()
                .map_err(|_| Error::CorruptJournal("bad header checksum"))?,
        );
        if checksum(&bytes[offset..offset + 12]) != expected_header {
            return Err(Error::CorruptJournal("header checksum mismatch"));
        }
        let payload_len = usize::try_from(u32::from_le_bytes(
            bytes[offset + 8..offset + 12]
                .try_into()
                .map_err(|_| Error::CorruptJournal("bad length"))?,
        ))
        .map_err(|_| Error::CorruptJournal("record length overflow"))?;
        if payload_len > MAX_PAYLOAD {
            return Err(Error::CorruptJournal("record exceeds maximum"));
        }
        let end = offset
            .checked_add(HEADER_LEN)
            .and_then(|value| value.checked_add(payload_len))
            .ok_or(Error::CorruptJournal("record length overflow"))?;
        if end > bytes.len() {
            break;
        }
        let expected = u64::from_le_bytes(
            bytes[offset + 20..offset + 28]
                .try_into()
                .map_err(|_| Error::CorruptJournal("bad checksum"))?,
        );
        let payload = &bytes[offset + HEADER_LEN..end];
        if checksum(payload) != expected {
            return Err(Error::CorruptJournal("checksum mismatch"));
        }
        let record = decode_record_payload(payload)?;
        if records.len() >= MAX_JOURNAL_RECORDS {
            return Err(Error::InvalidRoot("journal exceeds record limit"));
        }
        let expected_sequence = records.last().map_or(1, |prior: &Record| {
            prior.sequence.0.checked_add(1).unwrap_or(0)
        });
        if record.sequence.0 != expected_sequence {
            return Err(Error::CorruptJournal("non-consecutive sequence"));
        }
        records.push(record);
        offset = end;
    }
    Ok((records, offset))
}

pub(crate) fn decode_record_payload(payload: &[u8]) -> Result<Record, Error> {
    if payload.len() < 33 {
        return Err(Error::CorruptJournal("short payload"));
    }
    let sequence = read_u64(payload, 0)?;
    let client = read_u64(payload, 8)?;
    let serial = read_u64(payload, 16)?;
    if sequence == 0 || serial == 0 {
        return Err(Error::CorruptJournal("zero identity"));
    }
    let tag = payload[24];
    let key_len = usize::try_from(read_u32(payload, 25)?)
        .map_err(|_| Error::CorruptJournal("key length overflow"))?;
    let value_len = usize::try_from(read_u32(payload, 29)?)
        .map_err(|_| Error::CorruptJournal("value length overflow"))?;
    let data_len = key_len
        .checked_add(value_len)
        .ok_or(Error::CorruptJournal("data length overflow"))?;
    if payload.len()
        != 33_usize
            .checked_add(data_len)
            .ok_or(Error::CorruptJournal("payload length overflow"))?
    {
        return Err(Error::CorruptJournal("payload length mismatch"));
    }
    let key = payload[33..33 + key_len].to_vec();
    let value = payload[33 + key_len..].to_vec();
    let operation = match tag {
        1 => Operation::Put { key, value },
        2 if value.is_empty() => Operation::Delete { key },
        2 => return Err(Error::CorruptJournal("delete has value bytes")),
        _ => return Err(Error::CorruptJournal("unknown operation")),
    };
    Ok(Record {
        sequence: Sequence(sequence),
        request: RequestId {
            client: ClientId(client),
            serial,
        },
        operation,
    })
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64, Error> {
    Ok(u64::from_le_bytes(
        bytes
            .get(offset..offset + 8)
            .ok_or(Error::CorruptJournal("short u64"))?
            .try_into()
            .map_err(|_| Error::CorruptJournal("bad u64"))?,
    ))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, Error> {
    Ok(u32::from_le_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or(Error::CorruptJournal("short u32"))?
            .try_into()
            .map_err(|_| Error::CorruptJournal("bad u32"))?,
    ))
}

pub(crate) fn checksum(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}
