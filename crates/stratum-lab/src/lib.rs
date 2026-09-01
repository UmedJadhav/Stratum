//! Environment laboratory probes. No database or durability guarantee is implemented.

use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_SCRATCH: AtomicU64 = AtomicU64::new(0);
const PAYLOAD: &[u8] = b"stratum env lab\0buffered probe\xff";

/// A report distinguishes observed success, failure, and operations never tested.
#[derive(Debug)]
pub struct Report {
    text: String,
    capabilities: Vec<(&'static str, bool, String)>,
}

impl Report {
    /// Human-readable inventory; diagnostic command output is evidence, not a guarantee.
    #[must_use]
    pub fn as_text(&self) -> &str {
        &self.text
    }

    /// Require an actually observed capability; unknown names are errors too.
    ///
    /// # Errors
    /// Returns an actionable explanation when the probe did not establish support.
    pub fn require(&self, name: &str) -> Result<(), String> {
        match self.capabilities.iter().find(|(key, _, _)| *key == name) {
            Some((_, true, _)) => Ok(()),
            Some((_, false, reason)) => Err(format!("unsupported feature '{name}': {reason}")),
            None => Err(format!(
                "unknown capability '{name}'; choose buffered-file, directory-sync, avx2, direct-io, or io-uring"
            )),
        }
    }
}

// Owns only an atomically created directory and its two known probe filenames.
// No recursive deletion: unexpected contents remain for inspection.
struct Scratch(PathBuf);

impl Scratch {
    fn create(parent: &Path) -> io::Result<Self> {
        for _ in 0..128 {
            let id = NEXT_SCRATCH.fetch_add(1, Ordering::Relaxed);
            let path = parent.join(format!("stratum-env-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "128 scratch names occupied; choose another existing scratch parent",
        ))
    }

    fn cleanup(&self) -> io::Result<()> {
        for name in ["probe.tmp", "probe.renamed"] {
            match fs::remove_file(self.0.join(name)) {
                Ok(()) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
        }
        fs::remove_dir(&self.0)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        // Best effort on an early error. Successful reports use explicit cleanup.
        let _ = self.cleanup();
    }
}

fn buffered_probe(dir: &Path) -> io::Result<()> {
    let initial = dir.join("probe.tmp");
    let renamed = dir.join("probe.renamed");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&initial)?;
    file.write_all(PAYLOAD)?;
    file.sync_all()?;
    drop(file);
    fs::rename(initial, &renamed)?;
    let mut readback = Vec::new();
    File::open(renamed)?.take(1024).read_to_end(&mut readback)?;
    if readback != PAYLOAD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "probe readback mismatch",
        ));
    }
    Ok(())
}

fn command(program: &str, args: &[&str]) -> String {
    match Command::new(program).args(args).output() {
        Ok(output) if output.status.success() => {
            String::from_utf8_lossy(&output.stdout).trim().to_owned()
        }
        Ok(output) => format!(
            "unknown: {program} {args:?} returned {}; {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ),
        Err(error) => format!("unknown: cannot run {program} {args:?}: {error}"),
    }
}

fn inventory(text: &mut String, parent: &Path) {
    let path = parent.to_string_lossy();
    let _ = writeln!(text, "kernel: {}", command("uname", &["-srvm"]));
    let _ = writeln!(
        text,
        "page-size-bytes: {}",
        command("getconf", &["PAGESIZE"])
    );
    let _ = writeln!(text, "filesystem-path: {}", parent.display());
    let _ = writeln!(text, "filesystem-usage:\n{}", command("df", &["-P", &path]));
    #[cfg(target_os = "macos")]
    {
        let _ = writeln!(text, "os-version:\n{}", command("sw_vers", &[]));
        let _ = writeln!(
            text,
            "cpu-memory-virtualization:\n{}",
            command(
                "sysctl",
                &[
                    "machdep.cpu.brand_string",
                    "hw.physicalcpu",
                    "hw.logicalcpu",
                    "hw.memsize",
                    "kern.hv_vmm_present",
                ]
            )
        );
        let _ = writeln!(text, "affinity: unknown; std has no macOS affinity query");
        let _ = writeln!(text, "mounts:\n{}", command("mount", &[]));
        // df resolves the actual volume rather than assuming / or an APFS mount.
        let df = command("df", &["-P", &path]);
        if let Some(device) = df
            .lines()
            .nth(1)
            .and_then(|line| line.split_whitespace().next())
        {
            let _ = writeln!(text, "volume:\n{}", command("diskutil", &["info", device]));
        }
        let _ = writeln!(
            text,
            "physical-devices:\n{}",
            command("system_profiler", &["SPNVMeDataType"])
        );
    }
    #[cfg(target_os = "linux")]
    {
        let _ = writeln!(text, "cpu-topology:\n{}", command("lscpu", &[]));
        let pid = std::process::id().to_string();
        let _ = writeln!(text, "affinity:\n{}", command("taskset", &["-pc", &pid]));
        let _ = writeln!(
            text,
            "filesystem-mount:\n{}",
            command("findmnt", &["-T", &path, "-o", "SOURCE,FSTYPE,OPTIONS"])
        );
        let _ = writeln!(
            text,
            "devices:\n{}",
            command("lsblk", &["-o", "NAME,MODEL,TRAN,ROTA,TYPE,MOUNTPOINTS"])
        );
        let _ = writeln!(
            text,
            "virtualization:\n{}",
            command("systemd-detect-virt", &[])
        );
        let _ = writeln!(
            text,
            "memory:\n{}",
            command("head", &["-n", "5", "/proc/meminfo"])
        );
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let _ = writeln!(
        text,
        "topology/affinity/filesystem/mount/device/virtualization: unknown; no inventory adapter for this OS"
    );
}

fn linux_capability(feature: &str) -> String {
    if cfg!(target_os = "linux") {
        format!(
            "not probed: {feature} wrapper is not implemented; run operation-level probes on the actual Linux filesystem and container policy"
        )
    } else {
        format!(
            "unsupported platform {}; use the planned Linux x86_64 host and implement an operation-level {feature} probe; kernel version alone is insufficient",
            std::env::consts::OS
        )
    }
}

/// Collect host diagnostics and exercise small file operations in a unique directory.
/// The parent must already exist and be private to the caller. No database is opened.
///
/// # Errors
/// Fails if scratch creation or cleanup fails. Operation failures are retained in
/// the report and make `Report::require` fail for that capability.
pub fn environment_report(scratch_parent: &Path) -> io::Result<Report> {
    let parent = scratch_parent.canonicalize()?;
    let scratch = Scratch::create(&parent)?;
    let mut text = format!(
        "Stratum environment report\nbuild-target: {}\nbuild-rustc: {}\nruntime-os: {}\nruntime-arch: {}\nstatus: laboratory only; no database, no durable acknowledgements\nscratch: {}\n",
        env!("STRATUM_BUILD_TARGET"),
        env!("STRATUM_BUILD_RUSTC"),
        std::env::consts::OS,
        std::env::consts::ARCH,
        scratch.0.display(),
    );
    let parallelism = std::thread::available_parallelism()
        .map_or_else(|error| format!("unknown: {error}"), |n| n.to_string());
    let _ = writeln!(
        text,
        "available-parallelism-hint: {parallelism} (not physical topology or affinity)"
    );
    inventory(&mut text, &parent);
    let mut capabilities = Vec::new();
    for (name, result, success) in [
        (
            "buffered-file",
            buffered_probe(&scratch.0),
            "observed create/write/sync_all/close/rename/reopen/read equality; not crash or power-loss proof",
        ),
        (
            "directory-sync",
            File::open(&scratch.0).and_then(|file| file.sync_all()),
            "observed directory open and sync_all success; not a persistent catalog proof",
        ),
    ] {
        capabilities.push((name, result.is_ok(), result.map_or_else(|error| format!("operation failed: {error}; inspect permissions/filesystem and retry in a private writable scratch parent"), |()| success.to_owned())));
    }
    #[cfg(target_arch = "x86_64")]
    let avx2 = std::is_x86_feature_detected!("avx2");
    #[cfg(not(target_arch = "x86_64"))]
    let avx2 = false;
    capabilities.push(("avx2", avx2, if avx2 {
        "runtime feature detection succeeded; SIMD implementation and equivalence tests still pending".to_owned()
    } else {
        "AVX2 unavailable for this process; use scalar code or a native x86_64 AVX2 host".to_owned()
    }));
    capabilities.push(("direct-io", false, linux_capability("direct I/O")));
    capabilities.push(("io-uring", false, linux_capability("io_uring")));
    for (name, supported, detail) in &capabilities {
        let _ = writeln!(
            text,
            "capability.{name}: {} — {detail}",
            if *supported {
                "available"
            } else {
                "unavailable"
            }
        );
    }
    scratch.cleanup()?;
    let _ = writeln!(text, "scratch-cleanup: complete");
    Ok(Report { text, capabilities })
}

#[cfg(test)]
mod tests {
    use super::*;

    // All test files stay in Stratum's ignored scratch directory.
    fn parent() -> PathBuf {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn scratch_is_unique_and_preserves_existing_files() {
        let outer = Scratch::create(&parent()).unwrap();
        let sentinel = outer.0.join("keep");
        fs::write(&sentinel, b"existing data").unwrap();
        let first = Scratch::create(&outer.0).unwrap();
        let second = Scratch::create(&outer.0).unwrap();
        assert_ne!(first.0, second.0);
        assert_eq!(fs::read(&sentinel).unwrap(), b"existing data");
        drop(first);
        drop(second);
        fs::remove_file(sentinel).unwrap();
        outer.cleanup().unwrap();
    }

    #[test]
    fn buffered_probe_checks_binary_readback_and_cleans_up() {
        let scratch = Scratch::create(&parent()).unwrap();
        buffered_probe(&scratch.0).unwrap();
        assert_eq!(fs::read(scratch.0.join("probe.renamed")).unwrap(), PAYLOAD);
        let path = scratch.0.clone();
        drop(scratch);
        assert!(!path.exists());
    }

    #[test]
    fn file_cannot_be_used_as_scratch_parent() {
        let scratch = Scratch::create(&parent()).unwrap();
        let file = scratch.0.join("probe.tmp");
        fs::write(&file, b"keep").unwrap();
        assert!(environment_report(&file).is_err());
        assert_eq!(fs::read(file).unwrap(), b"keep");
    }

    #[test]
    fn unknown_or_unprobed_capability_never_becomes_success() {
        let report = Report {
            text: String::new(),
            capabilities: vec![("io-uring", false, linux_capability("io_uring"))],
        };
        assert!(report.require("io-uring").unwrap_err().contains("probe"));
        assert!(
            report
                .require("made-up")
                .unwrap_err()
                .contains("unknown capability")
        );
    }
}
