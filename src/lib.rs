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
    use super::Sandbox;
    use capsule::signal::Milliseconds;
    use codex_harness::codex::framing::{self, Received, FINAL, TEXT};
    use codex_harness::signal::{Server, Socket};
    use serde_json::{json, Value};
    use std::io::Write;
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    static NEXT: AtomicU64 = AtomicU64::new(0);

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

    /// How a fake app-server fails to open a connection: its handshake, as a
    /// socket that is reached but is slow or refuses.
    #[derive(Clone, Copy, Debug)]
    pub enum Handshake {
        /// The upgrade is refused, with a status that is not 101.
        UpgradeRefused,
        /// The upgrade is answered, properly, only after this long.
        UpgradeLate(std::time::Duration),
        /// The upgrade is answered at once and the `initialize` only after
        /// this long, properly.
        InitializeLate(std::time::Duration),
        /// The upgrade is answered at once and the `initialize` refused with
        /// a JSON-RPC error of this code.
        InitializeRefused(i64),
    }

    /// A fake app-server whose every connection fails as `Handshake` tells,
    /// so no call is ever answered.
    pub struct FailingServer {
        sandbox: Sandbox,
    }

    impl FailingServer {
        pub fn new(handshake: Handshake) -> Self {
            let sandbox = Sandbox::new(&format!(
                "failing-app-server-{}",
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let listener = UnixListener::bind(sandbox.path().join("codex.sock")).expect("socket");
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(stream) = stream else { return };
                    std::thread::spawn(move || fail(stream, handshake));
                }
            });
            Self { sandbox }
        }

        /// The path of the server's socket.
        pub fn socket_path(&self) -> std::path::PathBuf {
            self.sandbox.path().join("codex.sock")
        }

        /// The server, called within the time given.
        pub fn server_within(&self, milliseconds: Milliseconds) -> Server {
            Server {
                socket: Socket(self.socket_path().to_string_lossy().into_owned()),
                milliseconds,
            }
        }
    }

    /// One connection's request head, read to its end; false where the
    /// client went away first.
    fn head_read(stream: &mut UnixStream) -> bool {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if std::io::Read::read(stream, &mut byte).unwrap_or(0) == 0 {
                return false;
            }
            head.push(byte[0]);
        }
        true
    }

    const UPGRADED: &[u8] = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n";

    fn fail(mut stream: UnixStream, handshake: Handshake) {
        if !head_read(&mut stream) {
            return;
        }
        match handshake {
            Handshake::UpgradeRefused => {
                let _ = stream.write_all(b"HTTP/1.1 403 Forbidden\r\n\r\n");
                return;
            }
            Handshake::UpgradeLate(late) => std::thread::sleep(late),
            Handshake::InitializeLate(_) | Handshake::InitializeRefused(_) => {}
        }
        if stream.write_all(UPGRADED).is_err() {
            return;
        }
        // The `initialize` request is read; a `Late` one is answered after
        // its time, a refused one at once.
        let Ok(Received::Text(text)) = framing::receive(&mut stream, signal::MAXIMUM_SIGNAL_BYTES)
        else {
            return;
        };
        let message: Value = serde_json::from_str(&text).expect("json");
        let id = message["id"].clone();
        let reply = match handshake {
            Handshake::InitializeRefused(code) => {
                json!({ "id": id, "error": { "code": code, "message": "refused" } })
            }
            Handshake::InitializeLate(late) => {
                std::thread::sleep(late);
                json!({ "id": id, "result": { "userAgent": "fake", "codexHome": "/fake" } })
            }
            Handshake::UpgradeRefused | Handshake::UpgradeLate(_) => {
                json!({ "id": id, "result": { "userAgent": "fake", "codexHome": "/fake" } })
            }
        };
        let _ = stream.write_all(&server_text(&reply.to_string()));
        // Held open until the client goes away, as a server that is reached.
        while framing::receive(&mut stream, signal::MAXIMUM_SIGNAL_BYTES).is_ok() {}
    }

    pub type Answer = Box<dyn Fn(&str, &Value) -> Result<Value, i64> + Send + Sync>;

    /// A fake app-server: every connection is upgraded, each request answered by
    /// `answer`, and a notification and a request of the server's sent before
    /// each answer: the client must drop the one and decline the other.
    pub struct FakeServer {
        pub sandbox: Sandbox,
        pub asked: Arc<Mutex<Vec<(String, Value)>>>,
        /// What the client answered the server's requests with.
        pub declined: Arc<Mutex<Vec<Value>>>,
        pub connections: Arc<AtomicU64>,
    }

    impl FakeServer {
        /// A server that closes each connection after it has answered `lifetime`
        /// requests, when it is given one.
        pub fn new(answer: Answer, lifetime: Option<usize>) -> Self {
            let sandbox = Sandbox::new(&format!(
                "fake-app-server-{}",
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let listener = UnixListener::bind(sandbox.path().join("codex.sock")).expect("socket");
            let asked = Arc::new(Mutex::new(Vec::new()));
            let declined = Arc::new(Mutex::new(Vec::new()));
            let connections = Arc::new(AtomicU64::new(0));
            let answer = Arc::new(answer);
            {
                let asked = Arc::clone(&asked);
                let declined = Arc::clone(&declined);
                let connections = Arc::clone(&connections);
                std::thread::spawn(move || {
                    for stream in listener.incoming() {
                        let Ok(stream) = stream else { return };
                        connections.fetch_add(1, Ordering::Relaxed);
                        let heard = Heard {
                            asked: Arc::clone(&asked),
                            declined: Arc::clone(&declined),
                        };
                        let answer = Arc::clone(&answer);
                        std::thread::spawn(move || serve(stream, heard, answer, lifetime));
                    }
                });
            }
            Self {
                sandbox,
                asked,
                declined,
                connections,
            }
        }

        /// The path of the server's socket.
        pub fn socket_path(&self) -> std::path::PathBuf {
            self.sandbox.path().join("codex.sock")
        }

        /// The server, called within the time given.
        pub fn server_within(&self, milliseconds: Milliseconds) -> Server {
            Server {
                socket: Socket(self.socket_path().to_string_lossy().into_owned()),
                milliseconds,
            }
        }

        /// The requests made, without the handshake's.
        pub fn requests(&self) -> Vec<(String, Value)> {
            self.asked
                .lock()
                .unwrap()
                .iter()
                .filter(|(method, _)| method != "initialize" && method != "initialized")
                .cloned()
                .collect()
        }
    }

    /// What a fake server's connection keeps of what the client sent.
    struct Heard {
        asked: Arc<Mutex<Vec<(String, Value)>>>,
        declined: Arc<Mutex<Vec<Value>>>,
    }

    fn serve(mut stream: UnixStream, heard: Heard, answer: Arc<Answer>, lifetime: Option<usize>) {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if std::io::Read::read(&mut stream, &mut byte).unwrap_or(0) == 0 {
                return;
            }
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head);
        assert!(head.starts_with("GET / HTTP/1.1"), "{head}");
        assert!(head.contains("Upgrade: websocket"), "{head}");
        stream
            .write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n")
            .expect("upgrade");
        let mut answered = 0;
        while let Ok(Received::Text(text)) =
            framing::receive(&mut stream, signal::MAXIMUM_SIGNAL_BYTES)
        {
            let message: Value = serde_json::from_str(&text).expect("json");
            // The client's answer to a request of the server's.
            let Some(method) = message["method"].as_str().map(str::to_owned) else {
                heard.declined.lock().unwrap().push(message);
                continue;
            };
            let params = message.get("params").cloned().unwrap_or(Value::Null);
            heard
                .asked
                .lock()
                .unwrap()
                .push((method.clone(), params.clone()));
            let Some(id) = message.get("id") else {
                continue;
            };
            let reply = if method == "initialize" {
                Ok(json!({ "userAgent": "fake", "codexHome": "/fake" }))
            } else {
                answer(&method, &params)
            };
            // A notification, and a request of the server's whose id the client
            // must not take for an answer, and must decline.
            let notification = json!({ "method": "thread/started", "params": {} });
            let request = json!({ "id": id, "method": "item/commandExecution/requestApproval",
                                  "params": { "threadId": "019b2f6e", "turnId": "t", "itemId": "i" } });
            let reply = match reply {
                Ok(result) => json!({ "id": id, "result": result }),
                Err(code) => json!({ "id": id, "error": { "code": code, "message": "refused" } }),
            };
            for message in [notification, request, reply] {
                if stream
                    .write_all(&server_text(&message.to_string()))
                    .is_err()
                {
                    return;
                }
            }
            answered += 1;
            if lifetime.is_some_and(|lifetime| answered >= lifetime) {
                return;
            }
        }
    }
}
