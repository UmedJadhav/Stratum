//! Portable whole-buffer ownership ledger. No pointers or kernel calls.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]
use std::io;

pub(crate) const BUFFER: u32 = 1;
pub(crate) const MORE: u32 = 2;
const NONEMPTY: u32 = 4;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner {
    Application,
    Kernel,
    #[allow(dead_code)]
    Transmit,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BufferLedger {
    owners: Vec<Owner>,
    size: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Selected {
    pub id: Option<u16>,
    pub bytes: usize,
    pub more: bool,
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid provided-buffer transition or CQE",
    )
}
impl BufferLedger {
    pub fn new(count: u16, size: usize) -> io::Result<Self> {
        if count == 0 || count > 256 || !count.is_power_of_two() || !(1..=65536).contains(&size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid pool geometry",
            ));
        }
        Ok(Self {
            owners: vec![Owner::Application; usize::from(count)],
            size,
        })
    }
    pub fn publish(&mut self, id: u16) -> io::Result<()> {
        self.transition(id, Owner::Application, Owner::Kernel)
    }
    #[allow(dead_code)] // Withheld-buffer laboratory; current transport copies TX.
    pub fn begin_tx(&mut self, id: u16) -> io::Result<()> {
        self.transition(id, Owner::Application, Owner::Transmit)
    }
    #[allow(dead_code)]
    pub fn finish_tx(&mut self, id: u16) -> io::Result<()> {
        self.transition(id, Owner::Transmit, Owner::Application)
    }
    fn transition(&mut self, id: u16, from: Owner, to: Owner) -> io::Result<()> {
        let owner = self.owners.get_mut(usize::from(id)).ok_or_else(invalid)?;
        if *owner != from {
            return Err(invalid());
        }
        *owner = to;
        Ok(())
    }
    pub fn selected(&mut self, result: i32, flags: u32) -> io::Result<Selected> {
        let has_buffer = flags & BUFFER != 0;
        if flags & 0xffff & !(BUFFER | MORE | NONEMPTY) != 0
            || (!has_buffer && (flags >> 16 != 0 || result > 0))
            || result > self.size as i32
        {
            return Err(invalid());
        }
        let id = has_buffer.then_some((flags >> 16) as u16);
        if let Some(id) = id {
            self.transition(id, Owner::Kernel, Owner::Application)?;
        }
        Ok(Selected {
            id,
            bytes: result.max(0) as usize,
            more: flags & MORE != 0,
        })
    }
    pub fn available(&self) -> usize {
        self.owners.iter().filter(|o| **o == Owner::Kernel).count()
    }
    /// Only call after successful unregister and terminal drain.
    pub fn unregistered(&mut self) {
        for owner in &mut self.owners {
            if *owner == Owner::Kernel {
                *owner = Owner::Application;
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_data_and_negative_selected_buffer() {
        let mut l = BufferLedger::new(2, 8).unwrap();
        l.publish(0).unwrap();
        let c = l.selected(8, BUFFER).unwrap();
        assert_eq!(
            c,
            Selected {
                id: Some(0),
                bytes: 8,
                more: false
            }
        );
        l.publish(1).unwrap();
        assert_eq!(l.selected(-125, BUFFER | (1 << 16)).unwrap().id, Some(1));
        assert_eq!(l.available(), 0);
        assert!(!l.selected(-105, 0).unwrap().more);
    }
    #[test]
    fn invalid_completions_leave_ledger_unchanged() {
        let mut l = BufferLedger::new(2, 8).unwrap();
        l.publish(0).unwrap();
        for (res, flags) in [
            (9, BUFFER),
            (1, 0),
            (0, 1 << 16),
            (1, BUFFER | (2 << 16)),
            (1, BUFFER | 16),
            (1, BUFFER | (1 << 16)),
        ] {
            let before = l.clone();
            assert!(l.selected(res, flags).is_err());
            assert_eq!(l, before);
        }
    }
    #[test]
    fn exhaustive_two_buffer_transitions() {
        // Visit every reachable state (3^2), checking all operations and rejected
        // transitions against an independent array oracle. This is a finite ledger
        // exploration, not a kernel concurrency or memory-ordering model.
        let mut work = vec![(BufferLedger::new(2, 8).unwrap(), [0u8; 2])];
        let mut seen = std::collections::BTreeSet::new();
        while let Some((ledger, oracle)) = work.pop() {
            if !seen.insert(oracle) {
                continue;
            }
            let mut unregistered = ledger.clone();
            unregistered.unregistered();
            let expected = oracle.map(|v| if v == 1 { 0 } else { v });
            assert_eq!(
                unregistered
                    .owners
                    .iter()
                    .map(|o| match o {
                        Owner::Application => 0,
                        Owner::Kernel => 1,
                        Owner::Transmit => 2,
                    })
                    .collect::<Vec<_>>(),
                expected
            );
            work.push((unregistered, expected));
            for id in 0..3u16 {
                for op in 0..4 {
                    let mut actual = ledger.clone();
                    let mut expected = oracle;
                    let (from, to) = [(0, 1), (1, 0), (0, 2), (2, 0)][op];
                    let valid = usize::from(id) < 2 && oracle[usize::from(id)] == from;
                    let result = match op {
                        0 => actual.publish(id),
                        1 => actual
                            .selected(1, BUFFER | MORE | (u32::from(id) << 16))
                            .map(|_| ()),
                        2 => actual.begin_tx(id),
                        _ => actual.finish_tx(id),
                    };
                    assert_eq!(result.is_ok(), valid);
                    if valid {
                        expected[usize::from(id)] = to;
                        assert_eq!(
                            actual
                                .owners
                                .iter()
                                .map(|o| match o {
                                    Owner::Application => 0,
                                    Owner::Kernel => 1,
                                    Owner::Transmit => 2,
                                })
                                .collect::<Vec<_>>(),
                            expected
                        );
                        work.push((actual, expected));
                    } else {
                        assert_eq!(actual, ledger);
                    }
                }
            }
        }
        assert_eq!(seen.len(), 9);
    }
    #[test]
    fn delayed_tx_withholds_buffer_and_copies_survive_poison() {
        let mut l = BufferLedger::new(2, 8).unwrap();
        let mut bytes = [0x35; 8];
        l.publish(0).unwrap();
        l.selected(8, BUFFER | MORE).unwrap();
        let fragment = bytes.to_vec();
        l.begin_tx(0).unwrap();
        assert!(l.publish(0).is_err()); // short send is not full TX completion
        l.publish(1).unwrap();
        for _ in 0..32 {
            l.selected(8, BUFFER | MORE | (1 << 16)).unwrap();
            l.publish(1).unwrap();
        }
        l.finish_tx(0).unwrap();
        bytes.fill(0xa7);
        l.publish(0).unwrap();
        assert_eq!(fragment, [0x35; 8]);
        assert_eq!(bytes, [0xa7; 8]);
    }
}

#[cfg(test)]
mod completion_matrix {
    use super::*;
    #[test]
    fn zero_negative_more_and_buffer_matrix() {
        for result in [i32::MIN, -125, -105, -11, 0, 1, 8] {
            for more in [0, MORE] {
                for selected in [0, BUFFER] {
                    let mut l = BufferLedger::new(1, 8).unwrap();
                    l.publish(0).unwrap();
                    let before = l.clone();
                    let outcome = l.selected(result, selected | more);
                    if result > 0 && selected == 0 {
                        assert!(outcome.is_err());
                        assert_eq!(before, l);
                    } else {
                        let c = outcome.unwrap();
                        assert_eq!(c.more, more != 0);
                        assert_eq!(c.bytes, result.max(0) as usize);
                        assert_eq!(c.id, (selected != 0).then_some(0));
                        assert_eq!(
                            l.owners[0],
                            if selected != 0 {
                                Owner::Application
                            } else {
                                Owner::Kernel
                            }
                        );
                    }
                }
            }
        }
    }
}
