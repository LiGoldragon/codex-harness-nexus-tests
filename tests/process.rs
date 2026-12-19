//! The Codex Harness package run as the pair it is: its Nexus and its
//! translator started together in a place of their own, a fake app-server on
//! a Unix socket as Codex, and the package's own client asking. What the
//! Nexus does at its start, before and while its sockets open, is seen from
//! outside: its public socket, what the processes say, and when an input is
//! answered. Each scenario's place, sockets and file are in a sandbox of its
//! own, and its processes are ended with it.

use capsule::signal::{Latests, Milliseconds};
use codex_harness::matrix::{Configuration, Kept};
use codex_harness::signal::{Observed, Presence, Server, Socket};
use codex_harness_nexus_tests::app_server::FakeServer;
use codex_harness_nexus_tests::{package_binary, Sandbox};
use codex_harness_nexus_wire::matrix_file::{Matrix, MatrixFile};
use harness::{Flow, Offset, SessionId, State, Tokens, Transcripts};
use loom::{Aspect, Domain, Faculty, ThreadName};
use serde_json::json;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a scenario waits for what its processes do.
const WAIT: Duration = Duration::from_secs(30);

/// One place of the pair: its runtime and state directories, and the
/// directories the package's commands look for it in, in a sandbox. Its
/// names are short, as a Unix socket's path is.
struct Place {
    sandbox: Sandbox,
    name: &'static str,
}

impl Place {
    fn new(label: &str) -> Self {
        let place = Self {
            sandbox: Sandbox::new(label),
            name: "p",
        };
        for directory in [place.runtime(), place.state(), place.configuration()] {
            std::fs::create_dir_all(directory).expect("a place's directory");
        }
        std::fs::write(
            place.configuration().join("codex-harness.datom"),
            format!("{{ {} }}\n", place.name),
        )
        .expect("the place's name");
        place
    }

    fn runtime(&self) -> PathBuf {
        self.sandbox.path().join("run/nexus").join(self.name)
    }

    fn state(&self) -> PathBuf {
        self.sandbox.path().join("state/nexus").join(self.name)
    }

    /// Where the package's commands read the place's name.
    fn configuration(&self) -> PathBuf {
        self.sandbox.path().join("config/nexus")
    }

    fn matrix_file(&self) -> MatrixFile {
        MatrixFile::in_state(&self.state())
    }

    /// The public socket the Nexus opens when it has read its Matrix and
    /// asked each socket what it holds.
    fn public_socket(&self) -> PathBuf {
        self.runtime().join(
            &codex_harness_nexus_wire::socket_names()
                .public_nexus_socket
                .0,
        )
    }

    fn command(&self, binary: &str) -> Command {
        let mut command = Command::new(package_binary(binary));
        command
            .env("XDG_RUNTIME_DIR", self.sandbox.path().join("run"))
            .env("XDG_STATE_HOME", self.sandbox.path().join("state"))
            .env("XDG_CONFIG_HOME", self.sandbox.path().join("config"));
        command
    }

    /// The pair, started: both its processes are ended with it.
    fn pair(&self) -> Pair {
        let log = self.sandbox.path().join("pair.log");
        let file = std::fs::File::create(&log).expect("a log");
        let child = self
            .command("codex-harness-pair")
            .arg(format!(
                "{{ {} {} {} }}",
                self.name,
                self.runtime().display(),
                self.state().display()
            ))
            .stdin(Stdio::null())
            // A group of its own, so that its Nexus and its translator are
            // ended with it.
            .process_group(0)
            .stdout(file.try_clone().expect("a log"))
            .stderr(file)
            .spawn()
            .expect("start the pair");
        Pair { child, log }
    }
}

struct Pair {
    child: Child,
    log: PathBuf,
}

impl Pair {
    /// What the pair said, standard output and error together.
    fn said(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        let group = format!("-{}", self.child.id());
        let _ = Command::new("kill")
            .args(["-KILL", "--", &group])
            .stderr(Stdio::null())
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Waits until `condition` holds, and says whether it did within `WAIT`.
fn waited(mut condition: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + WAIT;
    while Instant::now() < end {
        if condition() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

fn configuration(socket: &Path, transcripts: &Path, follow: Milliseconds) -> Configuration {
    Configuration {
        server: Server {
            socket: Socket(socket.to_string_lossy().into_owned()),
            milliseconds: Milliseconds(10_000),
        },
        transcripts: Transcripts(transcripts.to_string_lossy().into_owned()),
        milliseconds: follow,
        latests: Latests(Vec::new()),
    }
}

/// A session a Matrix kept when its Nexus last ran: up, on the socket.
fn kept(id: &str, socket: &Path) -> Kept {
    Kept {
        observed: Observed {
            session_id: SessionId(id.into()),
            thread_name: ThreadName {
                domain: Domain("Test".into()),
                aspect: Aspect::Somatic(Faculty("Code".into())),
            },
            model: capsule::signal::Model::Astra(capsule::signal::SextupleEffort::Medium),
            state: State::Flowing(Flow::Rested),
            tokens: Tokens(0),
            presence: Presence::Up,
        },
        socket: Socket(socket.to_string_lossy().into_owned()),
        directory: capsule::signal::Directory("/work".into()),
        offset: Offset(0),
        work_id_vector: Vec::new(),
    }
}

#[test]
fn the_nexus_does_not_start_on_a_matrix_whose_follow_time_is_zero_or_less() {
    for milliseconds in [0, -1, i64::MIN] {
        let place = Place::new("pu");
        let socket = place.sandbox.path().join("codex.sock");
        let transcripts = place.sandbox.path().join("sessions");
        // Written as a Nexus of an earlier version, or a hand, could have.
        let unkept = Matrix::of(configuration(
            &socket,
            &transcripts,
            Milliseconds(milliseconds),
        ));
        place.matrix_file().write(&unkept).expect("a Matrix file");
        let before = std::fs::read(
            place
                .state()
                .join(codex_harness_nexus_wire::MATRIX_FILE_NAME),
        )
        .expect("the file");
        let mut pair = place.pair();
        // The Nexus ends, and with it the pair, saying why.
        assert!(
            waited(|| pair.child.try_wait().expect("the pair").is_some()),
            "{milliseconds}: {}",
            pair.said()
        );
        assert!(
            !pair.child.try_wait().expect("the pair").unwrap().success(),
            "{milliseconds}"
        );
        let said = pair.said();
        assert!(
            said.contains("no Matrix to start from") && said.contains("zero or less"),
            "{milliseconds}: {said}"
        );
        // No socket was opened, and the file is left as it was.
        assert!(!place.public_socket().exists(), "{milliseconds}");
        assert_eq!(
            std::fs::read(
                place
                    .state()
                    .join(codex_harness_nexus_wire::MATRIX_FILE_NAME)
            )
            .expect("the file"),
            before,
            "{milliseconds}"
        );
    }
    // The least time above zero starts it.
    let place = Place::new("pk");
    let socket = place.sandbox.path().join("codex.sock");
    let transcripts = place.sandbox.path().join("sessions");
    place
        .matrix_file()
        .write(&Matrix::of(configuration(
            &socket,
            &transcripts,
            Milliseconds(1),
        )))
        .expect("a Matrix file");
    let pair = place.pair();
    assert!(waited(|| place.public_socket().exists()), "{}", pair.said());
}

#[test]
fn the_nexus_does_not_start_on_a_matrix_whose_server_time_is_zero_or_less() {
    for milliseconds in [0, -1, i64::MIN] {
        let place = Place::new("ps");
        let socket = place.sandbox.path().join("codex.sock");
        let transcripts = place.sandbox.path().join("sessions");
        // Written as a Nexus of 1.2.6, which kept such a time, or a hand,
        // could have.
        let mut unkept = Matrix::of(configuration(&socket, &transcripts, Milliseconds(10_000)));
        unkept.configuration.server.milliseconds = Milliseconds(milliseconds);
        place.matrix_file().write(&unkept).expect("a Matrix file");
        let path = place
            .state()
            .join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
        let before = std::fs::read(&path).expect("the file");
        let mut pair = place.pair();
        // The Nexus ends, and with it the pair, saying why.
        assert!(
            waited(|| pair.child.try_wait().expect("the pair").is_some()),
            "{milliseconds}: {}",
            pair.said()
        );
        assert!(
            !pair.child.try_wait().expect("the pair").unwrap().success(),
            "{milliseconds}"
        );
        let said = pair.said();
        assert!(
            said.contains("no Matrix to start from")
                && said.contains("Server time")
                && said.contains("zero or less"),
            "{milliseconds}: {said}"
        );
        // No socket was opened, and the file is left as it was.
        assert!(!place.public_socket().exists(), "{milliseconds}");
        assert_eq!(
            std::fs::read(&path).expect("the file"),
            before,
            "{milliseconds}"
        );
    }
    // The least time above zero starts it.
    let place = Place::new("pj");
    let socket = place.sandbox.path().join("codex.sock");
    let transcripts = place.sandbox.path().join("sessions");
    let mut kept_time = Matrix::of(configuration(&socket, &transcripts, Milliseconds(10_000)));
    kept_time.configuration.server.milliseconds = Milliseconds(1);
    place
        .matrix_file()
        .write(&kept_time)
        .expect("a Matrix file");
    let pair = place.pair();
    assert!(waited(|| place.public_socket().exists()), "{}", pair.said());
}

#[test]
fn no_input_is_answered_before_the_nexus_has_asked_each_socket_what_it_holds() {
    let place = Place::new("pb");
    let transcripts = place.sandbox.path().join("sessions");
    std::fs::create_dir_all(&transcripts).expect("transcripts");
    // Codex lists its loaded threads the first time once the test lets it.
    let (release, released) = channel::<()>();
    let released = Mutex::new(Some(released));
    let codex = FakeServer::new(
        Box::new(move |method, _| match method {
            "thread/loaded/list" => {
                if let Some(held) = released.lock().unwrap().take() {
                    let _ = held.recv();
                }
                Ok(json!({ "data": ["s1"], "nextCursor": null }))
            }
            _ => Ok(json!({})),
        }),
        None,
    );
    let mut matrix = Matrix::of(configuration(
        &codex.socket_path(),
        &transcripts,
        Milliseconds(600_000),
    ));
    matrix.sessions.0 = vec![kept("s1", &codex.socket_path())];
    place.matrix_file().write(&matrix).expect("a Matrix file");
    let pair = place.pair();
    assert!(
        waited(|| codex
            .requests()
            .iter()
            .any(|(method, _)| method == "thread/loaded/list")),
        "{}",
        pair.said()
    );
    // The Nexus waits for Codex's answer. Its public socket is not open yet:
    // an input made there now finds none, and is answered nothing. Its meta
    // socket is bound but not accepted on: an input made there now waits.
    assert!(!place.public_socket().exists());
    let public = place
        .command("codex-harness")
        .arg("List")
        .output()
        .expect("the public client");
    assert!(!public.status.success(), "{public:?}");
    assert!(!String::from_utf8_lossy(&public.stdout).contains("Listed"));
    let answered = Arc::new(Mutex::new(None::<(Instant, String)>));
    let asking = {
        let answered = Arc::clone(&answered);
        let client = place
            .command("codex-harness-meta")
            .arg("Configure.FollowTime.600000")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start the meta client");
        std::thread::spawn(move || {
            let output = client.said();
            *answered.lock().unwrap() = Some((Instant::now(), output));
        })
    };
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        answered.lock().unwrap().is_none(),
        "{:?}",
        answered.lock().unwrap()
    );
    assert!(!place.public_socket().exists());
    // Codex answers: only now is the input answered, and the public socket
    // opens.
    let letting = Instant::now();
    release.send(()).expect("Codex answers");
    asking.join().expect("the meta client");
    let (at, reply) = answered.lock().unwrap().clone().expect("an answer");
    assert!(at >= letting, "{reply}");
    assert!(reply.starts_with("Configured"), "{reply}\n{}", pair.said());
    assert!(waited(|| place.public_socket().exists()), "{}", pair.said());
    let listed = place
        .command("codex-harness")
        .arg("List")
        .output()
        .expect("the public client");
    let listed = String::from_utf8_lossy(&listed.stdout).into_owned();
    // The session Codex lists loaded is Up.
    assert!(listed.contains("s1") && listed.contains("Up"), "{listed}");
}

/// What a client that was started says, to its end.
trait OfClient {
    fn said(self) -> String;
}

impl OfClient for Child {
    fn said(self) -> String {
        let output = self.wait_with_output().expect("the client's end");
        String::from_utf8_lossy(&output.stdout).into_owned()
            + &String::from_utf8_lossy(&output.stderr)
    }
}
