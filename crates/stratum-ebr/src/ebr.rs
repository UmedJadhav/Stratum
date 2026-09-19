use crate::platform::{AtomicPtr, ConstPtr, Mutex, Ordering, UnsafeCell};
use std::{marker::PhantomData, mem::ManuallyDrop, ops::Deref, ptr, rc::Rc};

struct Node<T> {
    value: UnsafeCell<ManuallyDrop<T>>,
}
impl<T> Node<T> {
    fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(ManuallyDrop::new(value)),
        }
    }
}
// A private owning raw pointer, never reconstructed as Box while readers borrow
// the node. Only eligible bag sweep or exclusive collector teardown may drop it.
struct Retired<T>(ptr::NonNull<Node<T>>);
// SAFETY: ownership moves with this unique token; destruction happens only after
// reader quiescence. T: Send permits destruction on a different thread. Shared
// payload access additionally requires T: Sync at the public Collector boundary.
unsafe impl<T: Send> Send for Retired<T> {}
impl<T> Drop for Retired<T> {
    fn drop(&mut self) {
        // SAFETY: token was created from the unique serialized unlink. Every
        // token is removed once, after two validated advances or exclusive
        // collector teardown. Only now may an exclusive Box be reconstructed.
        drop(unsafe { Box::from_raw(self.0.as_ptr()) });
    }
}
impl<T> Drop for Node<T> {
    fn drop(&mut self) {
        self.value.with_mut(|value| {
            // SAFETY: sole owning Box is destroyed once after quiescence; the
            // ManuallyDrop field is initialized and never moved out otherwise.
            unsafe { ManuallyDrop::drop(&mut *value) };
        });
    }
}
#[derive(Clone, Copy)]
struct Slot {
    registered: bool,
    pinned: Option<usize>,
}
type Bag<T> = Box<[Option<Retired<T>>]>;
struct State<T> {
    epoch: usize,
    slots: Box<[Slot]>,
    bags: [Bag<T>; 3],
    retired: usize,
    peak: usize,
    rejected: usize,
    closed: bool,
}
/// Bounded single-pointer epoch-based reclamation laboratory.
///
/// This implementation takes locks and makes no lock-free or fairness guarantee.
pub struct Collector<T: Send + Sync> {
    current: AtomicPtr<Node<T>>,
    state: Mutex<State<T>>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidCapacity,
    ParticipantsFull,
    Closed,
    AlreadyPinned,
    Busy,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub epoch: usize,
    pub registered: usize,
    pub pinned: usize,
    pub retained_nodes: usize,
    pub retained_bytes: usize,
    pub peak_retained_nodes: usize,
    pub backpressure: usize,
}
/// Thread-owned registration. Cannot move or be shared across threads.
/// ```compile_fail
/// use stratum_ebr::Collector;
/// let c = Collector::new(1, 1, Some(7)).unwrap();
/// let p = c.register().unwrap();
/// std::thread::scope(|s| { s.spawn(move || drop(p)); });
/// ```
pub struct Participant<'d, T: Send + Sync> {
    collector: &'d Collector<T>,
    slot: usize,
    _thread: PhantomData<Rc<()>>,
}
/// Pin lifetime. Mutable participant borrow prohibits ordinary nested pins.
pub struct Guard<'p, 'd, T: Send + Sync> {
    participant: &'p mut Participant<'d, T>,
}
/// Shared immutable access which cannot outlive its pin guard.
/// ```compile_fail
/// use stratum_ebr::Collector;
/// let c = Collector::new(1, 1, Some(7)).unwrap();
/// let mut p = c.register().unwrap();
/// let g = p.pin().unwrap();
/// let v = g.load().unwrap();
/// drop(g);
/// assert_eq!(*v, 7);
/// ```
/// ```compile_fail
/// use stratum_ebr::Collector;
/// let c = Collector::new(1, 1, Some(7)).unwrap();
/// let mut p = c.register().unwrap();
/// let g = p.pin().unwrap();
/// std::thread::scope(|s| { s.spawn(move || drop(g)); });
/// ```
pub struct Value<'g, T> {
    pointer: ConstPtr<ManuallyDrop<T>>,
    _guard: PhantomData<&'g T>,
    _thread: PhantomData<Rc<()>>,
}
impl<T> Deref for Value<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.pointer.with(|p| {
            // SAFETY: private construction ties this pointer to a live guard.
            // Retirement cannot destroy the immutable initialized node until
            // that guard unpins; alignment derives from Box<Node<T>>.
            unsafe { &*p }
        })
    }
}
impl<T: Send + Sync> Collector<T> {
    /// Fixed slot and per-epoch bag capacities, both nonzero.
    /// Rejects invalid array layouts and aggregate size arithmetic overflow.
    /// Allocation failure for otherwise valid layouts follows std OOM behavior.
    pub fn new(
        participants: usize,
        bag_capacity: usize,
        initial: Option<T>,
    ) -> Result<Self, Error> {
        let slots_layout =
            std::alloc::Layout::array::<Slot>(participants).map_err(|_| Error::InvalidCapacity)?;
        let bag_layout = std::alloc::Layout::array::<Option<Retired<T>>>(bag_capacity)
            .map_err(|_| Error::InvalidCapacity)?;
        let storage_bytes = bag_capacity
            .checked_mul(3)
            .and_then(|n| n.checked_add(1))
            .and_then(|n| n.checked_mul(std::mem::size_of::<Node<T>>()))
            .and_then(|n| {
                bag_layout
                    .size()
                    .checked_mul(3)
                    .and_then(|b| n.checked_add(b))
            })
            .and_then(|n| n.checked_add(slots_layout.size()));
        if participants == 0 || bag_capacity == 0 || storage_bytes.is_none() {
            return Err(Error::InvalidCapacity);
        }
        let bags = std::array::from_fn(|_| (0..bag_capacity).map(|_| None).collect());
        let state = State {
            epoch: 0,
            slots: vec![
                Slot {
                    registered: false,
                    pinned: None
                };
                participants
            ]
            .into_boxed_slice(),
            bags,
            retired: 0,
            peak: 0,
            rejected: 0,
            closed: false,
        };
        Ok(Self {
            current: AtomicPtr::new(
                initial.map_or(ptr::null_mut(), |t| Box::into_raw(Box::new(Node::new(t)))),
            ),
            state: Mutex::new(state),
        })
    }
    pub fn register(&self) -> Result<Participant<'_, T>, Error> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.closed {
            return Err(Error::Closed);
        }
        let slot = s
            .slots
            .iter()
            .position(|p| !p.registered)
            .ok_or(Error::ParticipantsFull)?;
        s.slots[slot] = Slot {
            registered: true,
            pinned: None,
        };
        Ok(Participant {
            collector: self,
            slot,
            _thread: PhantomData,
        })
    }
    /// Atomically unlink the old node and retire it; publish `new` if present.
    /// On a full current bag or closed collector, return the untouched input.
    pub fn replace(&self, new: Option<T>) -> Result<(), Option<T>> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.closed {
            return Err(new);
        }
        let epoch = s.epoch;
        let old_present = !self.current.load(Ordering::Acquire).is_null();
        let vacant = s.bags[epoch].iter().position(Option::is_none);
        if old_present && vacant.is_none() {
            s.rejected = s.rejected.saturating_add(1);
            return Err(new);
        }
        let new_ptr = new.map_or(ptr::null_mut(), |t| Box::into_raw(Box::new(Node::new(t))));
        let old = self.current.swap(new_ptr, Ordering::AcqRel);
        if let Some(old) = ptr::NonNull::new(old) {
            // Transfer raw ownership, without creating an exclusive Box yet.
            // Reservation above guarantees a slot before ownership moves.
            s.bags[epoch][vacant.expect("reserved retirement slot")] = Some(Retired(old));
            s.retired += 1;
            s.peak = s.peak.max(s.retired);
        }
        Ok(())
    }
    /// Validate and advance exactly one epoch; return false for a stalled reader.
    pub fn advance(&self) -> bool {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.closed
            || s.slots
                .iter()
                .any(|p| p.pinned.is_some_and(|e| e != s.epoch))
        {
            return false;
        }
        s.epoch = (s.epoch + 1) % 3;
        let reclaim = (s.epoch + 1) % 3;
        for i in 0..s.bags[reclaim].len() {
            if let Some(node) = s.bags[reclaim][i].take() {
                s.retired -= 1;
                drop(node);
            }
        }
        true
    }
    pub fn stats(&self) -> Stats {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Stats {
            epoch: s.epoch,
            registered: s.slots.iter().filter(|p| p.registered).count(),
            pinned: s.slots.iter().filter(|p| p.pinned.is_some()).count(),
            retained_nodes: s.retired,
            retained_bytes: s.retired * std::mem::size_of::<Node<T>>(),
            peak_retained_nodes: s.peak,
            backpressure: s.rejected,
        }
    }
    /// Close only with no registered participants, then destroy all owned nodes.
    pub fn shutdown(&mut self) -> Result<(), Error> {
        {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.slots.iter().any(|p| p.registered) {
                return Err(Error::Busy);
            }
            s.closed = true;
        }
        self.destroy_all();
        Ok(())
    }
    fn destroy_all(&mut self) {
        let old = self.current.swap(ptr::null_mut(), Ordering::AcqRel);
        if !old.is_null() {
            // SAFETY: exclusive collector borrow excludes all accessible guards
            // and operations. Swapping null prevents a second reconstruction.
            drop(unsafe { Box::from_raw(old) });
        }
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for bag in 0..3 {
            for i in 0..s.bags[bag].len() {
                if let Some(node) = s.bags[bag][i].take() {
                    s.retired -= 1;
                    drop(node);
                }
            }
        }
    }
}
impl<T: Send + Sync> Drop for Collector<T> {
    fn drop(&mut self) {
        self.destroy_all();
    }
}
impl<'d, T: Send + Sync> Participant<'d, T> {
    /// Nested guards are rejected statically:
    /// ```compile_fail
    /// use stratum_ebr::Collector;
    /// let c = Collector::new(1, 1, Some(7)).unwrap();
    /// let mut p = c.register().unwrap();
    /// let first = p.pin().unwrap();
    /// let second = p.pin().unwrap();
    /// assert_eq!(*first.load().unwrap(), 7);
    /// ```
    pub fn pin(&mut self) -> Result<Guard<'_, 'd, T>, Error> {
        let mut s = self
            .collector
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if s.slots[self.slot].pinned.is_some() {
            return Err(Error::AlreadyPinned);
        }
        s.slots[self.slot].pinned = Some(s.epoch);
        drop(s);
        Ok(Guard { participant: self })
    }
}
impl<T: Send + Sync> Drop for Participant<'_, T> {
    fn drop(&mut self) {
        let mut s = self
            .collector
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        s.slots[self.slot] = Slot {
            registered: false,
            pinned: None,
        };
    }
}
impl<T: Send + Sync> Guard<'_, '_, T> {
    pub fn load(&self) -> Option<Value<'_, T>> {
        let p = self.participant.collector.current.load(Ordering::Acquire);
        if p.is_null() {
            return None;
        }
        // SAFETY: pin preceded this load and remains live through Value's
        // borrow of self. Release publication initializes the Node; grace period
        // prevents destroying it even if replacement races this load.
        let pointer = unsafe { (*p).value.get() };
        Some(Value {
            pointer,
            _guard: PhantomData,
            _thread: PhantomData,
        })
    }
}
impl<T: Send + Sync> Drop for Guard<'_, '_, T> {
    fn drop(&mut self) {
        let mut s = self
            .participant
            .collector
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        s.slots[self.participant.slot].pinned = None;
    }
}
