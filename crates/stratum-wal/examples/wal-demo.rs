//! Equal-durability comparison: retained owner versus reopen after every mutation.
use std::{collections::BTreeMap, error::Error, path::Path, time::Instant};
use stratum_storage::Limits;
use stratum_wal::{Engine, Stage};
fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().collect();
    let root = Path::new(
        args.get(1)
            .ok_or("usage: wal-demo <fresh-directory> [operations]")?,
    );
    let operations: u64 = args.get(2).map(|s| s.parse()).transpose()?.unwrap_or(256);
    std::fs::create_dir(root)?;
    println!(
        "mode,operation,sequence,key_bytes,value_bytes,frame_bytes,total_ns,prepare_ns,append_ns,sync_ns,publish_ns,reopen_ns"
    );
    for mode in ["retained", "reopen"] {
        let path = root.join(mode);
        let mut engine = Engine::open_or_recover(&path, Limits::default())?;
        let mut oracle = BTreeMap::new();
        for n in 1..=operations {
            let key = (n % 31).to_be_bytes();
            let value = n.to_be_bytes();
            let value = if n % 5 == 0 {
                None
            } else {
                Some(value.as_slice())
            };
            match value {
                Some(v) => {
                    oracle.insert(key.to_vec(), v.to_vec());
                }
                None => {
                    oracle.remove(key.as_slice());
                }
            }
            let started = Instant::now();
            let mut prepared = 0;
            let mut appended = 0;
            let mut synced = 0;
            let mut published = 0;
            let sequence = engine.mutate_observed(&key, value, |stage| {
                let ns = started.elapsed().as_nanos();
                match stage {
                    Stage::Prepared => prepared = ns,
                    Stage::AppendComplete => appended = ns,
                    Stage::SyncComplete => synced = ns,
                    Stage::Published => published = ns,
                    _ => {}
                }
            })?;
            let reopen_start = Instant::now();
            let reopen = if mode == "reopen" {
                drop(engine);
                engine = Engine::open_or_recover(&path, Limits::default())?;
                reopen_start.elapsed().as_nanos()
            } else {
                0
            };
            let total = started.elapsed().as_nanos();
            assert_eq!(sequence.as_u64(), n);
            assert_eq!(engine.get(&key)?, oracle.get(key.as_slice()).cloned());
            println!(
                "{mode},{n},{},{},{},{},{total},{prepared},{},{},{},{reopen}",
                sequence.as_u64(),
                key.len(),
                value.map_or(0, <[u8]>::len),
                stratum_format::OVERHEAD_BYTES + key.len() + value.map_or(0, <[u8]>::len),
                appended - prepared,
                synced - appended,
                published - synced
            );
        }
        drop(engine);
        let engine = Engine::open_or_recover(&path, Limits::default())?;
        assert_eq!(
            engine
                .live_iter()?
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect::<BTreeMap<_, _>>(),
            oracle
        );
        eprintln!(
            "mode={mode} acknowledged={operations} errors=0 recovered={} valid_bytes={} frame_peak={} logical_bytes={} retained_keys={}",
            engine.recovery().records,
            engine.recovery().valid_bytes,
            engine.recovery().max_frame_bytes,
            engine.usage().payload_bytes,
            engine.usage().entries
        );
    }
    Ok(())
}
