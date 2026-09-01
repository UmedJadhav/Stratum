use std::{env, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let target = env::var("TARGET").expect("Cargo provides TARGET");
    let rustc = env::var_os("RUSTC").expect("Cargo provides RUSTC");
    let output = Command::new(rustc)
        .arg("--version")
        .output()
        .expect("build compiler must report its version");
    assert!(output.status.success(), "rustc --version failed");
    let version = String::from_utf8(output.stdout).expect("rustc version is UTF-8");
    println!("cargo:rustc-env=STRATUM_BUILD_TARGET={target}");
    println!("cargo:rustc-env=STRATUM_BUILD_RUSTC={}", version.trim());
}
