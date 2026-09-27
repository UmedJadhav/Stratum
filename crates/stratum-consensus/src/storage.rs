use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use crate::{
    Command, DurableState, Entry, Error, LogIndex, MAX_LOG_ENTRIES, MAX_SNAPSHOT_BYTES,
    MAX_VALUE_BYTES, NodeId, RequestId, Snapshot, Term, validate_durable,
};

const MAGIC: &[u8; 8] = b"STRRAFT1";
const OWNER_MARKER: &[u8] = b"STRRAFT1";
const IDENTITY_LIMIT: u64 = 128;
const MAX_FILE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_FIELD_BYTES: usize = MAX_VALUE_BYTES;
const MAX_ENTRIES: usize = MAX_LOG_ENTRIES;

/// Synchronous stable-state boundary used by the deterministic core.
pub trait Storage: std::fmt::Debug {
    /// Loads the most recently completed durable image.
    fn load(&mut self) -> Result<Option<DurableState>, Error>;
    /// Atomically replaces and syncs the durable image before returning.
    fn save(&mut self, state: &DurableState) -> Result<(), Error>;
}

/// Cloneable in-memory crash model: volatile nodes may be rebuilt from it.
#[derive(Clone, Debug, Default)]
pub struct MemoryStorage {
    image: Option<DurableState>,
    /// Number of completed durability boundaries, useful in focused tests.
    pub saves: u64,
}

impl MemoryStorage {
    /// Seeds a crash model with an already durable image.
    #[must_use]
    pub fn from_state(state: DurableState) -> Self {
        Self {
            image: Some(state),
            saves: 0,
        }
    }

    /// Returns the last completed durable image.
    #[must_use]
    pub const fn state(&self) -> Option<&DurableState> {
        self.image.as_ref()
    }
}

impl Storage for MemoryStorage {
    fn load(&mut self) -> Result<Option<DurableState>, Error> {
        if let Some(state) = &self.image {
            validate_durable(state)?;
        }
        Ok(self.image.clone())
    }

    fn save(&mut self, state: &DurableState) -> Result<(), Error> {
        validate_durable(state)?;
        self.image = Some(state.clone());
        self.saves = self.saves.saturating_add(1);
        Ok(())
    }
}

/// Native file adapter using write-sync-rename-directory-sync publication.
#[derive(Debug)]
pub struct FileStorage {
    root: PathBuf,
    state_path: PathBuf,
    _lock: File,
    poisoned: bool,
}

impl FileStorage {
    /// Creates or opens a private node root without deleting existing data.
    pub fn open(root: &Path, id: NodeId) -> Result<Self, Error> {
        let fresh = match fs::create_dir(root) {
            Ok(()) => true,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
            Err(error) => return Err(error.into()),
        };
        if !fresh && !fs::symlink_metadata(root)?.file_type().is_dir() {
            return Err(Error::Corrupt("node root is not a directory"));
        }
        if fresh {
            sync_parent(root)?;
        }

        let owner_path = root.join("OWNER");
        let mut owner = if fresh {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&owner_path)?
        } else {
            require_regular(&owner_path)?;
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&owner_path)?
        };
        owner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Corrupt("node root is already locked"),
            TryLockError::Error(error) => Error::Io(error),
        })?;
        if fresh {
            owner.write_all(OWNER_MARKER)?;
            owner.sync_all()?;
        } else {
            if owner.metadata()?.len() != OWNER_MARKER.len() as u64 {
                return Err(Error::Corrupt("invalid owner marker length"));
            }
            let mut marker = [0u8; OWNER_MARKER.len()];
            owner.read_exact(&mut marker)?;
            if marker != OWNER_MARKER {
                return Err(Error::Corrupt("unsupported owner marker"));
            }
        }

        let identity_path = root.join("IDENTITY");
        let expected = format!("STRATUM-CONSENSUS-v1\nnode={}\n", id.get());
        if fresh {
            let mut identity = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&identity_path)?;
            identity.write_all(expected.as_bytes())?;
            identity.sync_all()?;
            File::open(root)?.sync_all()?;
        } else {
            require_regular(&identity_path)?;
            let metadata = fs::metadata(&identity_path)?;
            if metadata.len() > IDENTITY_LIMIT {
                return Err(Error::Corrupt("identity exceeds limit"));
            }
            let identity = File::open(&identity_path)?;
            let mut bytes = Vec::new();
            identity
                .take(IDENTITY_LIMIT.saturating_add(1))
                .read_to_end(&mut bytes)?;
            let mut ready = expected.into_bytes();
            ready.extend_from_slice(b"READY\n");
            if bytes != ready {
                return Err(Error::Corrupt(
                    "identity mismatch or incomplete initialization",
                ));
            }
            recover_existing_root(root)?;
        }

        let mut storage = Self {
            root: root.to_path_buf(),
            state_path: root.join("raft-state.bin"),
            _lock: owner,
            poisoned: false,
        };
        if fresh {
            storage.save(&DurableState::default())?;
            let mut identity = OpenOptions::new().append(true).open(&identity_path)?;
            identity.write_all(b"READY\n")?;
            identity.sync_all()?;
            File::open(root)?.sync_all()?;
        }
        Ok(storage)
    }
}

impl Storage for FileStorage {
    fn load(&mut self) -> Result<Option<DurableState>, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        read_state_file(&self.state_path).map(Some)
    }

    fn save(&mut self, state: &DurableState) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        validate_durable(state)?;
        let bytes = encode_state(state)?;
        let temporary = self.root.join("raft-state.pending");
        if self.state_path.exists() {
            require_regular(&self.state_path)?;
        }
        let result = (|| -> Result<(), Error> {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, &self.state_path)?;
            File::open(&self.root)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }
}

fn recover_existing_root(root: &Path) -> Result<(), Error> {
    let mut saw_owner = false;
    let mut saw_identity = false;
    let mut saw_state = false;
    let mut saw_pending = false;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        match entry.file_name().to_str() {
            Some("OWNER") => saw_owner = true,
            Some("IDENTITY") => saw_identity = true,
            Some("raft-state.bin") => saw_state = true,
            Some("raft-state.pending") => saw_pending = true,
            _ => return Err(Error::Corrupt("unknown node-root entry")),
        }
    }
    if !saw_owner || !saw_identity || !saw_state {
        return Err(Error::Corrupt("missing node-root entry"));
    }
    let state_path = root.join("raft-state.bin");
    let _ = read_state_file(&state_path)?;
    if saw_pending {
        let pending = root.join("raft-state.pending");
        require_regular(&pending)?;
        if fs::metadata(&pending)?.len() > MAX_FILE_BYTES {
            return Err(Error::Corrupt("pending stable image exceeds limit"));
        }
        fs::remove_file(pending)?;
        File::open(root)?.sync_all()?;
    }
    Ok(())
}

fn read_state_file(path: &Path) -> Result<DurableState, Error> {
    require_regular(path)?;
    let file = File::open(path)?;
    let size = file.metadata()?.len();
    if size > MAX_FILE_BYTES {
        return Err(Error::Corrupt("stable image exceeds limit"));
    }
    let mut bytes = Vec::with_capacity(
        usize::try_from(size.min(MAX_FILE_BYTES))
            .map_err(|_| Error::Corrupt("stable image too large"))?,
    );
    file.take(MAX_FILE_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(Error::Corrupt("stable image exceeds limit"));
    }
    let state = decode_state(&bytes)?;
    validate_durable(&state)?;
    Ok(state)
}

fn require_regular(path: &Path) -> Result<(), Error> {
    if !fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(Error::Corrupt("expected regular managed file"));
    }
    Ok(())
}

fn sync_parent(path: &Path) -> Result<(), Error> {
    File::open(
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?
    .sync_all()?;
    Ok(())
}

pub(crate) fn encode_snapshot(snapshot: &Snapshot) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    put_u64(&mut out, snapshot.last_index.0);
    put_u64(&mut out, snapshot.last_term.0);
    put_u64(&mut out, snapshot.identity);
    put_len(&mut out, snapshot.state.len())?;
    for (key, value) in &snapshot.state {
        put_bytes(&mut out, key)?;
        put_bytes(&mut out, value)?;
    }
    put_len(&mut out, snapshot.dedup.len())?;
    for (request, (command, index)) in &snapshot.dedup {
        put_u64(&mut out, request.client);
        put_u64(&mut out, request.serial);
        put_u64(&mut out, index.0);
        put_command(&mut out, command)?;
    }
    Ok(out)
}

pub(crate) fn decode_snapshot(bytes: &[u8]) -> Result<Snapshot, Error> {
    let mut input = Input::new(bytes);
    let snapshot = decode_snapshot_from(&mut input)?;
    input.finish()?;
    Ok(snapshot)
}

fn encode_state(state: &DurableState) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    put_u64(&mut out, state.current_term.0);
    match state.voted_for {
        Some(id) => {
            out.push(1);
            out.push(id.get());
        }
        None => out.push(0),
    }
    let snapshot = encode_snapshot(&state.snapshot)?;
    if snapshot.len() > MAX_SNAPSHOT_BYTES {
        return Err(Error::LimitExceeded("encoded snapshot bytes"));
    }
    put_len(&mut out, snapshot.len())?;
    out.extend_from_slice(&snapshot);
    put_len(&mut out, state.log.len())?;
    for entry in &state.log {
        put_u64(&mut out, entry.term.0);
        match entry.request {
            Some(request) => {
                out.push(1);
                put_u64(&mut out, request.client);
                put_u64(&mut out, request.serial);
            }
            None => out.push(0),
        }
        put_command(&mut out, &entry.command)?;
    }
    let stable_checksum = checksum(&out);
    put_u64(&mut out, stable_checksum);
    if out.len() > usize::try_from(MAX_FILE_BYTES).unwrap_or(usize::MAX) {
        return Err(Error::Corrupt("stable image exceeds limit"));
    }
    Ok(out)
}

fn decode_state(bytes: &[u8]) -> Result<DurableState, Error> {
    let payload_len = bytes
        .len()
        .checked_sub(8)
        .ok_or(Error::Corrupt("stable image lacks checksum"))?;
    let (payload, checksum_bytes) = bytes.split_at(payload_len);
    let expected = u64::from_le_bytes(
        checksum_bytes
            .try_into()
            .map_err(|_| Error::Corrupt("invalid stable checksum"))?,
    );
    if checksum(payload) != expected {
        return Err(Error::Corrupt("stable image checksum mismatch"));
    }
    let mut input = Input::new(payload);
    if input.take(MAGIC.len())? != MAGIC {
        return Err(Error::Corrupt("stable image magic"));
    }
    let current_term = Term(input.u64()?);
    let voted_for = match input.byte()? {
        0 => None,
        1 => Some(NodeId::new(input.byte()?)?),
        _ => return Err(Error::Corrupt("invalid vote tag")),
    };
    let snapshot_bytes = input.blob(MAX_SNAPSHOT_BYTES)?;
    let snapshot = decode_snapshot(snapshot_bytes)?;
    let count = input.len()?;
    if count > MAX_ENTRIES {
        return Err(Error::Corrupt("too many log entries"));
    }
    let mut log = Vec::with_capacity(count);
    for _ in 0..count {
        let term = Term(input.u64()?);
        let request = match input.byte()? {
            0 => None,
            1 => Some(RequestId {
                client: input.u64()?,
                serial: input.u64()?,
            }),
            _ => return Err(Error::Corrupt("invalid request tag")),
        };
        log.push(Entry {
            term,
            request,
            command: input.command()?,
        });
    }
    input.finish()?;
    Ok(DurableState {
        current_term,
        voted_for,
        snapshot,
        log,
    })
}

fn checksum(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn decode_snapshot_from(input: &mut Input<'_>) -> Result<Snapshot, Error> {
    let last_index = LogIndex(input.u64()?);
    let last_term = Term(input.u64()?);
    let identity = input.u64()?;
    let state_count = input.len()?;
    if state_count > MAX_ENTRIES {
        return Err(Error::Corrupt("too many snapshot keys"));
    }
    let mut state = BTreeMap::new();
    for _ in 0..state_count {
        let key = input.bytes()?.to_vec();
        let value = input.bytes()?.to_vec();
        if state.insert(key, value).is_some() {
            return Err(Error::Corrupt("duplicate snapshot key"));
        }
    }
    let dedup_count = input.len()?;
    if dedup_count > MAX_ENTRIES {
        return Err(Error::Corrupt("too many snapshot request IDs"));
    }
    let mut dedup = BTreeMap::new();
    for _ in 0..dedup_count {
        let request = RequestId {
            client: input.u64()?,
            serial: input.u64()?,
        };
        let index = LogIndex(input.u64()?);
        let command = input.command()?;
        if dedup.insert(request, (command, index)).is_some() {
            return Err(Error::Corrupt("duplicate snapshot request ID"));
        }
    }
    Ok(Snapshot {
        last_index,
        last_term,
        identity,
        state,
        dedup,
    })
}

fn put_command(out: &mut Vec<u8>, command: &Command) -> Result<(), Error> {
    match command {
        Command::Put(key, value) => {
            out.push(1);
            put_bytes(out, key)?;
            put_bytes(out, value)?;
        }
        Command::Delete(key) => {
            out.push(2);
            put_bytes(out, key)?;
        }
        Command::Noop => out.push(3),
    }
    Ok(())
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_len(out: &mut Vec<u8>, value: usize) -> Result<(), Error> {
    let value = u64::try_from(value).map_err(|_| Error::Corrupt("length too large"))?;
    put_u64(out, value);
    Ok(())
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> {
    if bytes.len() > MAX_FIELD_BYTES {
        return Err(Error::Corrupt("field exceeds limit"));
    }
    put_len(out, bytes.len())?;
    out.extend_from_slice(bytes);
    Ok(())
}

struct Input<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Input<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or(Error::Corrupt("offset overflow"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or(Error::Corrupt("truncated stable image"))?;
        self.offset = end;
        Ok(value)
    }

    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }

    fn u64(&mut self) -> Result<u64, Error> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| Error::Corrupt("invalid integer"))?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn len(&mut self) -> Result<usize, Error> {
        let value = usize::try_from(self.u64()?).map_err(|_| Error::Corrupt("length too large"))?;
        if value > MAX_FIELD_BYTES {
            return Err(Error::Corrupt("length exceeds limit"));
        }
        Ok(value)
    }

    fn bytes(&mut self) -> Result<&'a [u8], Error> {
        self.blob(MAX_FIELD_BYTES)
    }

    fn blob(&mut self, maximum: usize) -> Result<&'a [u8], Error> {
        let len = usize::try_from(self.u64()?).map_err(|_| Error::Corrupt("length too large"))?;
        if len > maximum {
            return Err(Error::Corrupt("length exceeds limit"));
        }
        self.take(len)
    }

    fn command(&mut self) -> Result<Command, Error> {
        match self.byte()? {
            1 => Ok(Command::Put(self.bytes()?.to_vec(), self.bytes()?.to_vec())),
            2 => Ok(Command::Delete(self.bytes()?.to_vec())),
            3 => Ok(Command::Noop),
            _ => Err(Error::Corrupt("invalid command tag")),
        }
    }

    fn finish(self) -> Result<(), Error> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(Error::Corrupt("trailing stable bytes"))
        }
    }
}
