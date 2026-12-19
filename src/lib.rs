//! Codex Harness Nexus tests: scenarios of the Codex Harness Nexus's crates
//! working together, each in a sandbox of its own, through their public
//! surface.
//!
//! A scenario that touches the filesystem holds a [`Sandbox`], a directory of
//! its own under the system's temporary directory, removed when the scenario
//! ends, whether it passes or fails.
//!
//! Some scenarios run a process of the Codex Harness package, built from the
//! pinned revision. That package's directory is named by
//! `CODEX_HARNESS_NEXUS_PACKAGE`; the flake sets it for each check, and a run
//! by hand sets it from `nix build --no-link --print-out-paths .#codex-harness`.

use std::path::{Path, PathBuf};

/// The environment variable that names the Codex Harness package's directory.
pub const PACKAGE_VARIABLE: &str = "CODEX_HARNESS_NEXUS_PACKAGE";

/// A binary of the Codex Harness package, `bin/<name>` under the directory
/// the environment names. A test that runs one is refused without that
/// directory.
pub fn package_binary(name: &str) -> PathBuf {
    let package = std::env::var_os(PACKAGE_VARIABLE).unwrap_or_else(|| {
        panic!("{PACKAGE_VARIABLE} names the directory of the Codex Harness package built from the pinned revision")
    });
    PathBuf::from(package).join("bin").join(name)
}

/// One scenario's directory: made empty when the scenario begins, and removed
/// with everything in it when the sandbox is dropped. Its name holds the
/// scenario's label and the test process's id, so no two scenarios, and no
/// two runs at once, share one.
pub struct Sandbox {
    path: PathBuf,
}

impl Sandbox {
    pub fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "codex-harness-nexus-tests-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("a sandbox directory");
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
