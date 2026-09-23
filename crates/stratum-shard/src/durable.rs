//! Actual background storage owners. This portable fixture does not pin CPUs or open rings.
use crate::routing::{Config, Operation, Outcome, Router};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
    sync::Arc,
    thread::{self, JoinHandle},
};
use stratum_background::{Background, Options, Shutdown};

/// One foreground thread per shard, separately counted maintenance threads.
pub struct Durable {
    router: Router,
    workers: Vec<JoinHandle<OwnerReport>>,
    // Last field: no root ownership gap while threads or storage are alive.
    _lease: Arc<File>,
}
/// A successful join is distinct from successful maintenance shutdown.
#[derive(Debug)]
pub struct OwnerReport {
    pub shard: usize,
    pub healthy: bool,
    pub storage: Shutdown,
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn identity(count: usize) -> Vec<u8> {
    format!("STRATUM-SHARDS-v1\nfnv1a64-v1\n{count}\n").into_bytes()
}
fn read_small(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(129).read_to_end(&mut bytes)?;
    if bytes.len() > 128 {
        return Err(invalid("oversized shard identity"));
    }
    Ok(bytes)
}
/// Leased initialized stores, movable to foreground ring owners without forwarding threads.
pub struct Prepared {
    stores: Vec<Background>,
    lease: Arc<File>,
}
/// One storage authority retains the root lease through its own destruction.
pub struct ShardStore {
    storage: Background,
    _lease: Arc<File>,
}
impl ShardStore {
    pub fn execute(&mut self, operation: Operation) -> Outcome {
        execute(&mut self.storage, operation)
    }
    pub fn shutdown(self) -> Shutdown {
        self.storage.shutdown()
    }
}
impl Prepared {
    pub fn open(
        path: impl AsRef<Path>,
        config: Config,
        cpus: &[u32],
        flush_entries: usize,
    ) -> io::Result<Self> {
        config
            .validate()
            .map_err(|_| invalid("routing configuration"))?;
        if cpus.len() != config.shards || cpus.windows(2).any(|w| w[0] >= w[1]) {
            return Err(invalid(
                "selected CPUs must be sorted, unique and match shard count",
            ));
        }
        let mut options = Options {
            workers: 1,
            outstanding: 2,
            ..Options::default()
        };
        if flush_entries == 0 || flush_entries > options.engine.memory.max_entries {
            return Err(invalid("flush threshold"));
        }
        options.engine.flush_entries = flush_entries;
        let path = path.as_ref();
        let fresh = match fs::create_dir(path) {
            Ok(()) => true,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
            Err(error) => return Err(error),
        };
        // Never add files to an existing unidentified directory.
        if !fresh && !path.join("IDENTITY").is_file() {
            return Err(invalid("existing directory has no shard identity"));
        }
        let lease = Arc::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path.join("OWNER"))?,
        );
        lease.try_lock().map_err(io::Error::other)?;
        let expected = identity(config.shards);
        let mut ready_identity = expected.clone();
        ready_identity.extend_from_slice(b"READY\n");
        let initialized;
        if fresh {
            initialized = false;
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path.join("IDENTITY"))?;
            file.write_all(&expected)?;
            file.sync_all()?;
            File::open(path)?.sync_all()?;
            File::open(
                path.parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new(".")),
            )?
            .sync_all()?;
        } else {
            let existing = read_small(&path.join("IDENTITY"))?;
            initialized = existing == ready_identity;
            if !initialized && existing != expected {
                return Err(invalid(
                    "incompatible fixed shard count, hash or identity version",
                ));
            }
        }
        if initialized {
            // Preflight ALL shards before opening any. Never recreate missing history.
            for shard in 0..config.shards {
                let directory = path.join(format!("shard-{shard}"));
                if !directory.is_dir()
                    || !directory.join("CATALOG").is_file()
                    || !directory.join("OWNER").is_file()
                {
                    return Err(invalid("previously initialized shard is missing"));
                }
            }
        }
        let mut stores = Vec::with_capacity(config.shards);
        for shard in 0..config.shards {
            stores.push(
                Background::open(path.join(format!("shard-{shard}")), options)
                    .map_err(io::Error::other)?,
            );
        }
        if !initialized {
            // No request can be admitted until this durable all-shards-ready record.
            let mut file = OpenOptions::new()
                .append(true)
                .open(path.join("IDENTITY"))?;
            file.write_all(b"READY\n")?;
            file.sync_all()?;
            File::open(path)?.sync_all()?;
        }
        Ok(Self { stores, lease })
    }
    pub fn into_shards(self) -> Vec<ShardStore> {
        self.stores
            .into_iter()
            .map(|storage| ShardStore {
                storage,
                _lease: Arc::clone(&self.lease),
            })
            .collect()
    }
}
impl Durable {
    /// Validate all exposed configuration before touching the database. Defaults
    /// freeze the remaining accepted engine options. CPU IDs only label intended
    /// placement in this portable fixture; native affinity is not claimed.
    pub fn open(
        path: impl AsRef<Path>,
        config: Config,
        cpus: &[u32],
        flush_entries: usize,
    ) -> io::Result<Self> {
        Self::open_with_start_hook(path, config, cpus, flush_entries, |_| Ok(()))
    }
    fn open_with_start_hook(
        path: impl AsRef<Path>,
        config: Config,
        cpus: &[u32],
        flush_entries: usize,
        mut before_spawn: impl FnMut(usize) -> io::Result<()>,
    ) -> io::Result<Self> {
        let Prepared { stores, lease } = Prepared::open(path, config, cpus, flush_entries)?;
        let (router, owners) = Router::new(config).map_err(|_| invalid("routing configuration"))?;
        let mut result = Self {
            router,
            workers: Vec::with_capacity(config.shards),
            _lease: lease,
        };
        for ((owner, mut storage), cpu) in owners.into_iter().zip(stores).zip(cpus) {
            let shard = owner.shard();
            let lease = Arc::clone(&result._lease);
            before_spawn(shard)?;
            let spawned = thread::Builder::new()
                .name(format!("shard-{shard}-cpu-{cpu}-unpinned"))
                .spawn(move || {
                    let _lease = lease;
                    let healthy = owner.run(|operation| execute(&mut storage, operation));
                    OwnerReport {
                        shard,
                        healthy,
                        storage: storage.shutdown(),
                    }
                });
            // On error Drop joins earlier workers while retaining the root lease.
            result.workers.push(spawned?);
        }
        Ok(result)
    }
    pub fn router(&self) -> Router {
        self.router.clone()
    }
    pub fn foreground_threads(&self) -> usize {
        self.workers.len()
    }
    pub fn background_threads(&self) -> usize {
        self.workers.len()
    }
    /// Stop/join every owner without waiting for reply consumption. Router clones
    /// retain replies after join. A panicked owner is reported as an error.
    pub fn shutdown(mut self) -> io::Result<Vec<OwnerReport>> {
        self.router.stop();
        let mut reports = Vec::new();
        let mut failed = false;
        for worker in self.workers.drain(..) {
            match worker.join() {
                Ok(report) => reports.push(report),
                Err(_) => failed = true,
            }
        }
        if failed {
            Err(io::Error::other("shard owner panicked"))
        } else {
            Ok(reports)
        }
    }
}
impl Drop for Durable {
    fn drop(&mut self) {
        self.router.stop();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}
/// Direct execution oracle uses exactly the same background storage operations as routing.
pub fn execute(storage: &mut Background, operation: Operation) -> Outcome {
    let result = match operation {
        Operation::Get(key) => {
            return match storage.get(&key) {
                Ok(value) => Outcome::Value(value.map(Vec::into_boxed_slice)),
                Err(error) => Outcome::Storage(error),
            };
        }
        Operation::Put(key, value) => storage.put(&key, &value),
        Operation::Delete(key) => storage.delete(&key),
    };
    match result {
        Ok(sequence) => Outcome::Written(sequence),
        Err(error) => Outcome::Storage(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn second_foreground_creation_failure_joins_first_and_releases_root_lease() {
        let parent = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&parent).unwrap();
        let path = parent.join(format!(
            "shard-spawn-failure-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let config = Config {
            shards: 2,
            ingresses: 2,
            inbox: 2,
            credits: 2,
            connections: 2,
        };
        let mut attempted = Vec::new();
        let result = Durable::open_with_start_hook(&path, config, &[2, 7], 32, |shard| {
            attempted.push(shard);
            if shard == 1 {
                Err(io::Error::other("injected thread creation failure"))
            } else {
                Ok(())
            }
        });
        assert!(result.is_err());
        assert_eq!(attempted, [0, 1]);
        let service = Durable::open(&path, config, &[2, 7], 32).unwrap();
        assert!(
            service
                .shutdown()
                .unwrap()
                .iter()
                .all(|r| r.healthy && r.storage.failures.is_empty())
        );
    }
}
