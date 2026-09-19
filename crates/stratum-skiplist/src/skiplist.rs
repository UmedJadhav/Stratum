//! Atomic-link skiplist implementation; all raw pointer access is isolated here.
use crate::platform::{Arc, AtomicPtr, AtomicUsize, Ordering, UnsafeCell};
use std::{cmp::Ordering as Cmp, marker::PhantomData, mem::size_of, ptr};
const LEVELS: usize = 12;
const ALLOCATION_ALLOWANCE: usize = 32;

/// Inclusive input and reserved-node byte ceilings; fixed table cost is separate.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_key: usize,
    pub max_value: usize,
    pub max_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_key: 4096,
            max_value: 1 << 20,
            max_bytes: 32 << 20,
        }
    }
}
/// A definite rejection before level-zero publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    KeyTooLarge,
    ValueTooLarge,
    ZeroSequence,
    InvalidHeight,
    Capacity,
    Overflow,
    Conflict,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
/// Winning version or an all-version iterator item. None is an explicit tombstone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    pub key: &'a [u8],
    pub sequence: u64,
    pub value: Option<&'a [u8]>,
}
struct Entry {
    key: Box<[u8]>,
    sequence: u64,
    value: Option<Box<[u8]>>,
}
struct Node {
    entry: UnsafeCell<Entry>,
    next: Box<[AtomicPtr<Node>]>,
    stats: Arc<Counters>,
}
struct Counters {
    allocated: AtomicUsize,
    dropped: AtomicUsize,
    retries: AtomicUsize,
}
/// A diagnostic handle remains usable after the table is destroyed.
#[derive(Clone)]
pub struct Statistics(Arc<Counters>);
impl Statistics {
    pub fn allocated(&self) -> usize {
        self.0.allocated.load(Ordering::Relaxed)
    }
    pub fn dropped(&self) -> usize {
        self.0.dropped.load(Ordering::Relaxed)
    }
    pub fn retries(&self) -> usize {
        self.0.retries.load(Ordering::Relaxed)
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.stats.dropped.fetch_add(1, Ordering::Relaxed);
    }
}
impl Node {
    fn record(&self) -> Record<'_> {
        self.entry.with(|p| {
            // SAFETY: only initialization writes this cell, before release publication.
            // The acquire traversal and table borrow keep this immutable entry alive.
            let e = unsafe { &*p };
            Record {
                key: &e.key,
                sequence: e.sequence,
                value: e.value.as_deref(),
            }
        })
    }
}
fn compare(r: Record<'_>, key: &[u8], sequence: u64) -> Cmp {
    r.key.cmp(key).then_with(|| sequence.cmp(&r.sequence))
}
/// Deterministic geometric-ish height, 1..=12. No global random state.
pub fn deterministic_height(key: &[u8], sequence: u64) -> usize {
    let mut h = sequence ^ 0x9e37_79b9_7f4a_7c15;
    for &b in key {
        h = (h ^ u64::from(b)).wrapping_mul(0x100000001b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58476d1ce4e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d049bb133111eb);
    h ^= h >> 31;
    (h.trailing_zeros() as usize + 1).min(LEVELS)
}
/// Atomic-link table with bulk reclamation. The caller owns sequence assignment.
pub struct SkipList {
    head: [AtomicPtr<Node>; LEVELS],
    limits: Limits,
    bytes: AtomicUsize,
    stats: Arc<Counters>,
}
// SAFETY: ownership can move without moving heap nodes. All shared mutable state
// is atomic. Entry bytes are immutable after release publication, read via acquire.
// Drop requires exclusive ownership, so no reader or writer can overlap freeing.
unsafe impl Send for SkipList {}
// SAFETY: identical invariant to Send; returned references borrow the table and
// cannot outlive it. There is no live removal, mutable payload access or reuse.
unsafe impl Sync for SkipList {}
struct Reservation<'a> {
    list: &'a SkipList,
    charge: usize,
    committed: bool,
}
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.list.bytes.fetch_sub(self.charge, Ordering::Relaxed);
        }
    }
}
struct Pending(*mut Node);
impl Drop for Pending {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: this exact Box pointer is still unpublished and uniquely owned.
            drop(unsafe { Box::from_raw(self.0) });
        }
    }
}
impl SkipList {
    pub fn new(limits: Limits) -> Self {
        Self {
            head: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
            limits,
            bytes: AtomicUsize::new(0),
            stats: Arc::new(Counters {
                allocated: AtomicUsize::new(0),
                dropped: AtomicUsize::new(0),
                retries: AtomicUsize::new(0),
            }),
        }
    }
    /// Fixed modeled storage, excluding caller's optional Arc<SkipList> allocation.
    pub fn base_charge() -> usize {
        size_of::<Self>() + size_of::<Counters>() + 2 * size_of::<usize>() + ALLOCATION_ALLOWANCE
    }
    /// Layout plus allocation allowance for a node. Does not allocate.
    pub fn node_charge(key_len: usize, value_len: usize, height: usize) -> Result<usize, Error> {
        if !(1..=LEVELS).contains(&height) {
            return Err(Error::InvalidHeight);
        }
        let fixed = size_of::<Node>()
            + height * size_of::<AtomicPtr<Node>>()
            + (2 + usize::from(key_len != 0) + usize::from(value_len != 0)) * ALLOCATION_ALLOWANCE;
        fixed
            .checked_add(key_len)
            .and_then(|n| n.checked_add(value_len))
            .ok_or(Error::Overflow)
    }
    pub fn reserved_bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
    pub fn statistics(&self) -> Statistics {
        Statistics(self.stats.clone())
    }
    /// Insert a version, with reproducible height derived from its internal key.
    /// # Errors
    /// Invalid inputs, byte capacity/overflow, or an existing identical internal key.
    pub fn insert(&self, key: &[u8], sequence: u64, value: Option<&[u8]>) -> Result<(), Error> {
        self.insert_with_height(key, sequence, value, deterministic_height(key, sequence))
    }
    /// Explicit height for deterministic teaching fixtures, 1..=12.
    /// # Errors
    /// Same rejections as insert, plus InvalidHeight.
    pub fn insert_with_height(
        &self,
        key: &[u8],
        sequence: u64,
        value: Option<&[u8]>,
        height: usize,
    ) -> Result<(), Error> {
        self.insert_inner(key, sequence, value, height, |_, _| {}, || {})
    }
    fn insert_inner(
        &self,
        key: &[u8],
        sequence: u64,
        value: Option<&[u8]>,
        height: usize,
        mut before_cas: impl FnMut(usize, usize),
        after_zero: impl FnOnce(),
    ) -> Result<(), Error> {
        if key.len() > self.limits.max_key {
            return Err(Error::KeyTooLarge);
        }
        let value_len = value.map_or(0, <[u8]>::len);
        if value_len > self.limits.max_value {
            return Err(Error::ValueTooLarge);
        }
        if sequence == 0 {
            return Err(Error::ZeroSequence);
        }
        let charge = Self::node_charge(key.len(), value_len, height)?;
        let mut used = self.bytes.load(Ordering::Relaxed);
        loop {
            if charge > self.limits.max_bytes.saturating_sub(used) {
                return Err(Error::Capacity);
            }
            match self.bytes.compare_exchange_weak(
                used,
                used + charge,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(now) => used = now,
            }
        }
        let mut reservation = Reservation {
            list: self,
            charge,
            committed: false,
        };
        let node = Box::new(Node {
            entry: UnsafeCell::new(Entry {
                key: Box::default(),
                sequence: 0,
                value: None,
            }),
            next: (0..height)
                .map(|_| AtomicPtr::new(ptr::null_mut()))
                .collect(),
            stats: self.stats.clone(),
        });
        self.stats.allocated.fetch_add(1, Ordering::Relaxed);
        node.entry.with_mut(|p| {
            // SAFETY: node is exclusively owned and has never been published. This
            // tracked write lets Loom check initialization's happens-before edge.
            unsafe {
                *p = Entry {
                    key: key.into(),
                    sequence,
                    value: value.map(Into::into),
                };
            }
        });
        let mut pending = Pending(Box::into_raw(node));
        let raw = pending.0;
        // SAFETY: Pending owns stable allocation; after publication self owns it.
        let node = unsafe { &*raw };
        let mut after_zero = Some(after_zero);
        for level in 0..height {
            let mut attempts = 0;
            loop {
                let (link, next) = self.position(key, sequence, level);
                if level == 0 && !next.is_null() {
                    // SAFETY: acquire-loaded live node protected by self borrow.
                    if compare(unsafe { &*next }.record(), key, sequence) == Cmp::Equal {
                        return Err(Error::Conflict);
                    }
                }
                node.next[level].store(next, Ordering::Relaxed);
                before_cas(level, attempts);
                if link
                    .compare_exchange(next, raw, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    if level == 0 {
                        pending.0 = ptr::null_mut();
                        reservation.committed = true;
                        if let Some(hook) = after_zero.take() {
                            hook();
                        }
                    }
                    break;
                }
                self.stats.retries.fetch_add(1, Ordering::Relaxed);
                attempts = attempts.wrapping_add(1);
            }
        }
        Ok(())
    }
    // Descend to requested level with a strict full-internal-key predecessor.
    fn position(&self, key: &[u8], sequence: u64, bottom: usize) -> (&AtomicPtr<Node>, *mut Node) {
        let mut previous: *mut Node = ptr::null_mut();
        for level in (bottom..LEVELS).rev() {
            loop {
                let link = if previous.is_null() {
                    &self.head[level]
                } else {
                    // SAFETY: only traversed a node present at this or a higher
                    // level. Its tower includes level; table borrow prevents Drop.
                    &unsafe { &*previous }.next[level]
                };
                let next = link.load(Ordering::Acquire);
                if next.is_null() {
                    if level == bottom {
                        return (link, next);
                    }
                    break;
                }
                // SAFETY: acquired published pointer; immutable cell, live table.
                if compare(unsafe { &*next }.record(), key, sequence) != Cmp::Less {
                    if level == bottom {
                        return (link, next);
                    }
                    break;
                }
                previous = next;
            }
        }
        unreachable!("bottom is a valid level")
    }
    /// Returns greatest published sequence, retaining the absence/tombstone distinction.
    /// # Errors
    /// KeyTooLarge if the query exceeds the configured key ceiling.
    pub fn get(&self, key: &[u8]) -> Result<Option<Record<'_>>, Error> {
        if key.len() > self.limits.max_key {
            return Err(Error::KeyTooLarge);
        }
        let (_, raw) = self.position(key, u64::MAX, 0);
        if raw.is_null() {
            return Ok(None);
        }
        // SAFETY: acquire search and self borrow protect immutable node payload.
        let record = unsafe { &*raw }.record();
        Ok((record.key == key).then_some(record))
    }
    /// Owned visible bytes. Tombstone and missing key return None.
    /// # Errors
    /// KeyTooLarge if the query exceeds the configured ceiling.
    pub fn get_owned(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.get(key)?.and_then(|r| r.value.map(<[u8]>::to_vec)))
    }
    /// All versions, including tombstones; sorted but not a concurrent snapshot.
    /// ```compile_fail
    /// use stratum_skiplist::{SkipList, Limits};
    /// let iter = { let table = SkipList::new(Limits::default()); table.iter() };
    /// for record in iter { println!("{}", record.sequence); }
    /// ```
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            next: self.head[0].load(Ordering::Acquire),
            owner: PhantomData,
        }
    }
    /// Consuming handoff. Stop writers and recover unique ownership before calling.
    /// ```compile_fail
    /// use stratum_skiplist::{SkipList, Limits};
    /// let table = SkipList::new(Limits::default());
    /// let iter = table.iter();
    /// let frozen = table.freeze();
    /// for item in iter { println!("{}", item.sequence); }
    /// ```
    pub fn freeze(self) -> Frozen {
        Frozen(self)
    }
    #[cfg(test)]
    pub(crate) fn hooked_insert(
        &self,
        key: &[u8],
        sequence: u64,
        height: usize,
        before: impl FnMut(usize, usize),
        after: impl FnOnce(),
    ) -> Result<(), Error> {
        self.insert_inner(key, sequence, Some(b"value"), height, before, after)
    }
}
impl Drop for SkipList {
    fn drop(&mut self) {
        let mut raw = self.head[0].load(Ordering::Acquire);
        while !raw.is_null() {
            // SAFETY: exclusive destruction, no readers/writers; level zero owns
            // every published Box once. Save successor before freeing the node.
            let node = unsafe { Box::from_raw(raw) };
            raw = node.next[0].load(Ordering::Acquire);
            drop(node);
        }
    }
}
/// Borrowed traversal; the owner lifetime prohibits reclamation during use.
pub struct Iter<'a> {
    next: *mut Node,
    owner: PhantomData<&'a SkipList>,
}
impl<'a> Iterator for Iter<'a> {
    type Item = Record<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.next.is_null() {
            return None;
        }
        // SAFETY: initial pointer and successor are acquire loaded. PhantomData
        // retains the owner borrow; nodes are never removed while it is live.
        let node = unsafe { &*self.next };
        self.next = node.next[0].load(Ordering::Acquire);
        Some(node.record())
    }
}
/// Owned immutable handoff. Deliberately exposes no insertion method or Deref.
pub struct Frozen(SkipList);
impl Frozen {
    pub fn get(&self, key: &[u8]) -> Result<Option<Record<'_>>, Error> {
        self.0.get(key)
    }
    pub fn iter(&self) -> Iter<'_> {
        self.0.iter()
    }
    pub fn reserved_bytes(&self) -> usize {
        self.0.reserved_bytes()
    }
}
