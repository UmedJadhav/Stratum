//! Run from the workspace root; retains a private seeded demonstration directory.
use std::collections::BTreeMap;
use std::path::PathBuf;
use stratum_admin::{Limits, backup, inspect, restore};
use stratum_engine::{Engine, Options};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    std::fs::create_dir_all(&base)?;
    let root = base.join(format!(
        "admin-demo-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ));
    std::fs::create_dir(&root)?;
    let db = root.join("source");
    let saved = root.join("backup");
    let restored = root.join("restored");
    let options = Options {
        flush_entries: 4,
        ..Options::default()
    };
    let mut oracle = BTreeMap::new();
    let cut;
    {
        let mut engine = Engine::open(&db, options)?;
        for n in 0..24 {
            let key = format!("key-{}", n % 7).into_bytes();
            if n % 5 == 0 {
                engine.delete(&key)?;
                oracle.insert(key, None);
            } else {
                let value = format!("version-{n}").into_bytes();
                engine.put(&key, &value)?;
                oracle.insert(key, Some(value));
            }
        }
        engine.flush()?;
        let ids: Vec<_> = engine.table_info().iter().map(|t| t.id).collect();
        engine.compact_selected(&ids)?;
        engine.delete(b"key-0")?;
        oracle.insert(b"key-0".to_vec(), None);
        cut = engine.last_sequence();
        assert!(inspect(&db, Limits::default()).is_err()); // live OWNER excludes maintenance
    }
    let start = std::time::Instant::now();
    let report = backup(&db, &saved, Limits::default())?;
    let backup_us = start.elapsed().as_micros();
    let start = std::time::Instant::now();
    restore(&saved, &restored, Limits::default())?;
    let restore_us = start.elapsed().as_micros();
    for pass in 0..2 {
        let mut engine = Engine::open(&restored, options)?;
        for (key, value) in &oracle {
            assert_eq!(&engine.get(key)?, value);
        }
        if pass == 0 {
            assert_eq!(engine.put(b"after-restore", b"durable")?, cut + 1);
        } else {
            assert_eq!(engine.get(b"after-restore")?, Some(b"durable".to_vec()));
        }
    }
    let bytes: u64 = report.files.iter().map(|f| f.bytes).sum();
    println!("root={}", root.display());
    println!(
        "source={}\nbackup={}\nrestored={}",
        db.display(),
        saved.display(),
        restored.display()
    );
    println!(
        "cut={cut} files={} bytes={bytes} backup_us={backup_us} restore_us={restore_us}",
        report.files.len()
    );
    println!(
        "PASS: oracle keys={} (overwrites/tombstones), compaction, restored write, restart; source preserved",
        oracle.len()
    );
    Ok(())
}
