//! Records the compiler that actually builds the benchmark.
//!
//! The manifest's declared minimum (CARGO_PKG_RUST_VERSION) says nothing
//! about which toolchain produced a given report, so the build script asks
//! rustc directly and hands the full --version line to the binary.

use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let version = Command::new(rustc)
        .arg("--version")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
        .filter(|version| !version.is_empty())
        .unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=SANDCAT_BENCH_RUSTC_VERSION={version}");
}
