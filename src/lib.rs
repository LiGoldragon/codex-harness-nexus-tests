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

/// The Notice a test sends: its text in a Letter from the thread
/// `{ Test Somatic.Code }`, answering the request `r1`.
pub fn notice(text: &str) -> message::signal::Message {
    use loom::{Aspect, Domain, Faculty, ThreadName};
    use message::signal::{Letter, Message, RequestId, Sender};
    Message::Notice(Letter {
        sender: Sender(ThreadName {
            domain: Domain("Test".into()),
            aspect: Aspect::Somatic(Faculty("Code".into())),
        }),
        request_id: RequestId("r1".into()),
        string: text.into(),
    })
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

/// A fake app-server's framing: a WebSocket frame as a server writes it,
/// unmasked, which the translator's reader reads. The translator writes
/// only a client's frames; a server's are the tests' alone.
#[cfg(feature = "text")]
pub mod app_server {
    use codex_harness::codex::framing::{FINAL, TEXT};

    /// A frame as a server writes it, unmasked: its first byte as given
    /// (the opcode, with `FINAL` where it ends its message), then its
    /// length and its payload.
    pub fn server_frame(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![first];
        match payload.len() {
            length if length < 126 => frame.push(length as u8),
            length if length <= usize::from(u16::MAX) => {
                frame.push(126);
                frame.extend_from_slice(&(length as u16).to_be_bytes());
            }
            length => {
                frame.push(127);
                frame.extend_from_slice(&(length as u64).to_be_bytes());
            }
        }
        frame.extend_from_slice(payload);
        frame
    }

    /// A whole message of text, in one frame, as a server writes it.
    pub fn server_text(text: &str) -> Vec<u8> {
        server_frame(FINAL | TEXT, text.as_bytes())
    }
}
