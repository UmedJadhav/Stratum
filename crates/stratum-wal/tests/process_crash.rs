#[test]
fn killed_subprocesses_preserve_external_acknowledgment_ledger() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(format!(
        "crash-matrix-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_restart-harness"))
        .arg("matrix")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&result.stdout).lines().count(), 9);
    std::fs::remove_dir_all(path).unwrap();
}
