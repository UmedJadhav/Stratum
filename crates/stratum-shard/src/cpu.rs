//! CPU selection is separate from persistent shard identity.
use std::{collections::BTreeSet, io};

/// Parse Linux CPU lists, preserving holes and rejecting unbounded input.
pub fn parse_cpu_list(text: &str) -> io::Result<Vec<u32>> {
    let bad = || io::Error::new(io::ErrorKind::InvalidInput, "invalid allowed CPU list");
    let mut cpus = BTreeSet::new();
    for part in text.trim().split(',') {
        let mut range = part.split('-');
        let first: u32 = range.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
        let last: u32 = range
            .next()
            .map_or(Ok(first), str::parse)
            .map_err(|_| bad())?;
        if range.next().is_some() || first > last || last >= 1_048_576 {
            return Err(bad());
        }
        cpus.extend(first..=last);
    }
    if cpus.is_empty() {
        return Err(bad());
    }
    Ok(cpus.into_iter().collect())
}

/// Observe the calling Linux thread's actual allowed CPUs, not CPU count.
/// Placement must revalidate this list when enforcing affinity.
pub fn allowed_cpus() -> io::Result<Vec<u32>> {
    let status = std::fs::read_to_string("/proc/thread-self/status")?;
    let list = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing allowed CPU list"))?;
    parse_cpu_list(list)
}

/// Explicit topology input for optional physical-core selection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cpu {
    pub logical: u32,
    pub package: u32,
    pub core: u32,
}

/// Select ascending allowed logical CPUs; optionally one per (package, core).
/// Missing/duplicate topology is rejected; physical topology is never guessed.
pub fn select(allowed: &[u32], count: usize, physical: Option<&[Cpu]>) -> io::Result<Vec<u32>> {
    let bad = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "CPU selection cannot be satisfied",
        )
    };
    if count == 0 {
        return Err(bad());
    }
    let allowed: BTreeSet<_> = allowed.iter().copied().collect();
    let mut cores = BTreeSet::new();
    let mut chosen = Vec::new();
    for logical in allowed {
        if let Some(topology) = physical {
            let mut entries = topology.iter().filter(|cpu| cpu.logical == logical);
            let cpu = entries.next().ok_or_else(bad)?;
            if entries.next().is_some() {
                return Err(bad());
            }
            if !cores.insert((cpu.package, cpu.core)) {
                continue;
            }
        }
        chosen.push(logical);
    }
    if chosen.len() < count {
        return Err(bad());
    }
    chosen.truncate(count);
    Ok(chosen)
}
