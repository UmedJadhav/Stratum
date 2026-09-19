#![cfg_attr(not(target_os = "linux"), allow(dead_code))]
use std::io;

/// Slot plus generation, never a descriptor number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Token(pub(crate) u64);
impl Token {
    pub fn value(self) -> u64 {
        self.0
    }
}
struct Slot<T> {
    generation: u32,
    owner: Option<T>,
}
pub(crate) struct Slots<T> {
    slots: Vec<Slot<T>>,
    live: usize,
}
impl<T> Slots<T> {
    pub fn new(count: usize) -> Self {
        Self {
            slots: (0..count)
                .map(|_| Slot {
                    generation: 0,
                    owner: None,
                })
                .collect(),
            live: 0,
        }
    }
    pub fn insert(&mut self, owner: T) -> Result<Token, T> {
        for (i, slot) in self.slots.iter_mut().enumerate() {
            if slot.owner.is_none() && slot.generation != u32::MAX {
                slot.generation += 1;
                slot.owner = Some(owner);
                self.live += 1;
                return Ok(Token((u64::from(slot.generation) << 32) | i as u64));
            }
        }
        Err(owner)
    }
    pub fn remove(&mut self, token: Token) -> io::Result<T> {
        let i = (token.0 & 0xffff_ffff) as usize;
        let generation = (token.0 >> 32) as u32;
        let slot = self.slots.get_mut(i).ok_or_else(stale)?;
        if slot.generation != generation {
            return Err(stale());
        }
        let owner = slot.owner.take().ok_or_else(stale)?;
        self.live -= 1;
        Ok(owner)
    }
    pub fn contains(&self, token: Token) -> bool {
        self.slots
            .get((token.0 & 0xffff_ffff) as usize)
            .is_some_and(|s| s.generation == (token.0 >> 32) as u32 && s.owner.is_some())
    }
    pub fn tokens(&self) -> Vec<Token> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| {
                s.owner
                    .as_ref()
                    .map(|_| Token((u64::from(s.generation) << 32) | i as u64))
            })
            .collect()
    }
    pub fn get(&self, token: Token) -> Option<&T> {
        if !self.contains(token) {
            return None;
        }
        self.slots[(token.0 & 0xffff_ffff) as usize].owner.as_ref()
    }
    pub fn live(&self) -> usize {
        self.live
    }
}
fn stale() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "unknown or duplicate completion token",
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reversed_completion_and_reuse() {
        let mut slots = Slots::new(2);
        let a = slots.insert("a").unwrap();
        let b = slots.insert("b").unwrap();
        assert!(slots.insert("full").is_err());
        assert_eq!(slots.remove(b).unwrap(), "b");
        let c = slots.insert("c").unwrap();
        assert_ne!(b, c);
        assert!(slots.remove(b).is_err());
        assert_eq!(slots.remove(a).unwrap(), "a");
        assert_eq!(slots.remove(c).unwrap(), "c");
        assert_eq!(slots.live(), 0);
    }
    #[test]
    fn exhausted_generation_is_retired() {
        let mut slots = Slots::new(1);
        slots.slots[0].generation = u32::MAX - 1;
        let t = slots.insert(1).unwrap();
        slots.remove(t).unwrap();
        assert!(slots.insert(2).is_err());
    }
    #[test]
    fn submission_and_cancel_ack_do_not_release_target() {
        let mut slots = Slots::new(2);
        let target = slots.insert(vec![1; 8]).unwrap();
        let cancel = slots.insert(vec![]).unwrap();
        slots.remove(cancel).unwrap();
        assert!(slots.contains(target));
        assert_eq!(slots.live(), 1);
        assert_eq!(slots.remove(target).unwrap().len(), 8);
    }
}
