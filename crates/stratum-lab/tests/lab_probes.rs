use std::{collections::BTreeMap, fs, path::PathBuf, process::Command};

fn scratch_parent() -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn report_observes_buffered_io_and_rejects_unprobed_linux_feature() {
    let output = Command::new(env!("CARGO_BIN_EXE_env-report"))
        .args(["--scratch-parent"])
        .arg(scratch_parent())
        .args(["--require", "io-uring"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stdout.contains("build-rustc: rustc 1.98.0"));
    assert!(stdout.contains("build-target:"));
    assert!(stdout.contains("capability.buffered-file: available"));
    assert!(stdout.contains("scratch-cleanup: complete"));
    assert!(stderr.contains("unsupported feature 'io-uring'"));
    assert!(stderr.contains("probe"));
    let scratch = stdout
        .lines()
        .find_map(|line| line.strip_prefix("scratch: "))
        .unwrap();
    assert!(!PathBuf::from(scratch).exists());
}

#[test]
fn buffered_capability_is_usable_through_public_api() {
    let report = stratum_lab::environment_report(&scratch_parent()).unwrap();
    assert!(report.require("buffered-file").is_ok());
    assert!(report.require("direct-io").is_err());
    assert!(report.require("imaginary").is_err());
}

#[test]
fn cli_rejects_bad_arguments_before_creating_scratch() {
    for args in [
        vec!["--require"],
        vec!["--scratch-parent"],
        vec!["--invalid"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_env-report"))
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn frozen_workload_has_valid_ratios_limits_and_exact_bytes() {
    let fixture = include_str!("../fixtures/lab-workload.conf");
    let mut values = BTreeMap::new();
    for line in fixture
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let (key, value) = line.split_once('=').unwrap();
        assert!(
            values.insert(key, value.parse::<u64>().unwrap()).is_none(),
            "duplicate field {key}"
        );
    }
    assert_eq!(
        values["get_percent"] + values["put_percent"] + values["delete_percent"],
        100
    );
    assert_eq!(
        values["put_percent"] * (100 - values["put_overwrite_percent"]),
        values["delete_percent"] * 100
    );
    let bytes = values["key_bytes"] + values["value_bytes"];
    assert!(values["warm_records"] * bytes < values["server_memory_limit_bytes"]);
    assert!(values["cold_records"] * bytes > values["server_memory_limit_bytes"]);
    assert!(values["steady_disk_occupancy_percent"] < values["maximum_disk_occupancy_percent"]);
    assert_eq!(values["seed"], 424242);
    let digest = fixture
        .bytes()
        .fold(14695981039346656037_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(1099511628211)
        });
    assert_eq!(
        digest, 0xaab814de4a3a5bf8,
        "version and justify a workload change before updating this fixture digest"
    );
}
