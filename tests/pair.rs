//! The Codex Harness Nexus as it is deployed: its pair launcher starts the
//! daemon and its translator in a scratch place whose runtime and state are
//! the test's own, and every exchange goes through the two CLIs,
//! `codex-harness` and `codex-harness-meta`, each given its datom alone, or
//! through the hook client `codex-harness-hook`, given Codex's hook payload
//! on its standard input. Each reads its place from the configuration file
//! the shared client names, `nexus/codex-harness.datom` under the scratch
//! configuration home. The package is the one the `CODEX_HARNESS_NEXUS`
//! variable names; its `bin` holds `codex-harness-pair`, both CLIs and the
//! hook client. The hook installation tests also run the real Codex, the
//! executable the `CODEX_EXECUTABLE` variable names, as a client of its own
//! app server beside the pair, to put a foreign hook's trust in a scratch
//! Codex home and to read back what the pair installed there.
//!
//! Every wait is on an event: a socket appearing, an answer, a process
//! ending. Each has a deadline, past which the test fails. A subscription,
//! public or meta, stays open, and its answers are read one by one as the
//! CLI writes them.

use std::fs;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output as ProcessOutput, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use codex_harness_nexus::CodexHarness;
use flow::FlowId;
use harness::{Event, FilePath, Flow, Observed, State, Tokens};
use meta_signal_codex_harness_nexus as meta;
use nexus_exchange::{ExchangeError, MemoryPlacing as _, Named as _, SocketPaths};
use nexus_querying::{ExchangeFollowing as _, Patience, Querying as _, QueryingConnection};
use nix::sys::signal::{Signal as ProcessSignal, kill};
use nix::unistd::Pid;
use notify::{RecursiveMode, Watcher as _};
use serde_json::{Value, json};
use shared_translator::{Place, PlaceName, Runtime, State as PlaceState};
use signal::{Frame, FrameCapacity};
use signal_codex_harness_nexus::{
    Changed, Hook, Input, Observations, Output, ReportFailure, SessionStart_Data,
};
use translator_client::{
    ClientConfiguration, ConfigurationFile, ConfigurationLocating as _, ConfigurationPath,
    ConfigurationRefusal,
};
use translator_serving::{Budgeting as _, ValidTextBudget};

/// The variable naming the package the pair is started from.
const PACKAGE: &str = "CODEX_HARNESS_NEXUS";
/// The variable naming the Codex executable whose app server the hook tests
/// speak to, and which the pair is given to install hooks through.
const CODEX: &str = "CODEX_EXECUTABLE";
/// The name of the scratch place, as the CLIs' configuration names it.
const PLACE_NAME: &str = "alpha";
/// The longest any one event is waited for.
const DEADLINE: Duration = Duration::from_secs(60);

const SESSION: &str = "01a1e4cb-c2d2-7d91-86ea-0b4c85ce34be";
const FLOW: &str = "4c85ce";
const SESSION_META: &str =
    "{\"type\":\"session_meta\",\"payload\":{\"id\":\"01a1e4cb-c2d2-7d91-86ea-0b4c85ce34be\"}}\n";
const TASK_STARTED: &str = include_str!("../fixtures/task-started.jsonl");
const TOKEN_COUNT: &str = include_str!("../fixtures/token-count.jsonl");
const TASK_COMPLETE: &str = include_str!("../fixtures/task-complete-response-synthetic.jsonl");
/// The identity producer: it answers the one flow id only when it is asked
/// as the translator asks it, for this session.
const PRODUCER: &str = "#!/bin/sh\n[ \"$1\" = codex ] && [ \"$2\" = --flows-root ] && [ \"$CODEX_SESSION_ID\" = 01a1e4cb-c2d2-7d91-86ea-0b4c85ce34be ] || exit 2\necho 4c85ce\n";

/// An answer read back from a CLI's text.
trait Decoded: Sized + Send + 'static {
    fn decoded(text: &str) -> Option<Self>;
}

impl Decoded for meta::Output {
    fn decoded(text: &str) -> Option<Self> {
        shared_translator::decode(text, &mut ValidTextBudget::MAXIMUM.budget()).ok()
    }
}

impl Decoded for Output {
    fn decoded(text: &str) -> Option<Self> {
        shared_translator::decode(text, &mut ValidTextBudget::MAXIMUM.budget()).ok()
    }
}

impl Decoded for ConfigurationRefusal {
    fn decoded(text: &str) -> Option<Self> {
        shared_translator::decode(text.trim(), &mut ValidTextBudget::MAXIMUM.budget()).ok()
    }
}

/// The test's own directory: the place's runtime and state, the private
/// home the processes see, the configuration home whose file names the
/// place to the CLIs, the flows root, the sessions directory, the identity
/// producer, and a staging directory beside the sessions.
struct Scratch {
    directory: tempfile::TempDir,
}

trait Scratching: Sized {
    fn made() -> Self;
    fn path(&self, relative: &str) -> PathBuf;
    fn text(&self, relative: &str) -> String;
    fn place(&self) -> Place;
    /// The file the CLIs read their place from, as the shared client names
    /// it under the scratch configuration home.
    fn configuration_file(&self) -> ConfigurationFile;
    /// The variables every process of the pair and every CLI is run with,
    /// so the place's name resolves inside the scratch directory.
    fn environment(&self) -> Vec<(&'static str, PathBuf)>;
    /// The Nexus's own settings, each valid, in the order they are set; the
    /// last makes the configuration ready.
    fn settings(&self) -> Vec<meta::Set>;
    /// Writes a rollout whole beside the sessions directory, then moves it
    /// in, so the kernel's word names it once it holds every row.
    fn placed(&self, name: &str, rows: &[&str]);
    /// Runs the hook client as Codex runs it, the payload on its standard
    /// input, and what it did once it ended.
    fn hooked(&self, payload: &str) -> ProcessOutput;
}

impl Scratching for Scratch {
    fn made() -> Self {
        let scratch = Self {
            directory: tempfile::tempdir().expect("scratch directory"),
        };
        let place = scratch.place();
        for directory in [
            place.runtime.0.as_str(),
            place.state.0.as_str(),
            &scratch.text("home"),
            &scratch.text("flows"),
            &scratch.text("sessions"),
            &scratch.text("staging"),
        ] {
            fs::create_dir_all(directory).expect("scratch subdirectory");
        }
        let configuration = scratch.configuration_file();
        fs::create_dir_all(
            configuration
                .path
                .parent()
                .expect("the configuration's directory"),
        )
        .expect("the configuration directory");
        fs::write(
            &configuration.path,
            shared_translator::encode(&ClientConfiguration {
                place_name: PlaceName(PLACE_NAME.into()),
            }),
        )
        .expect("the CLIs' configuration names the scratch place");
        let producer = scratch.path("flow-id");
        fs::write(&producer, PRODUCER).expect("identity producer");
        fs::set_permissions(&producer, fs::Permissions::from_mode(0o755))
            .expect("identity producer is executable");
        scratch
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.directory.path().join(relative)
    }

    fn text(&self, relative: &str) -> String {
        self.path(relative).to_string_lossy().into_owned()
    }

    fn place(&self) -> Place {
        Place {
            place_name: PlaceName(PLACE_NAME.into()),
            runtime: Runtime(self.text(&format!("run/nexus/{PLACE_NAME}"))),
            state: PlaceState(self.text(&format!("state/nexus/{PLACE_NAME}"))),
        }
    }

    fn configuration_file(&self) -> ConfigurationFile {
        ConfigurationFile::under::<CodexHarness>(Some(self.path("config").as_os_str()), None)
            .expect("the scratch configuration home is absolute")
    }

    fn environment(&self) -> Vec<(&'static str, PathBuf)> {
        vec![
            ("XDG_CONFIG_HOME", self.path("config")),
            ("XDG_RUNTIME_DIR", self.path("run")),
            ("XDG_STATE_HOME", self.path("state")),
            ("HOME", self.path("home")),
        ]
    }

    fn settings(&self) -> Vec<meta::Set> {
        vec![
            meta::Set::FlowsRoot(meta::FlowsRoot(self.text("flows"))),
            meta::Set::IdentityProducer(meta::IdentityProducer(self.text("flow-id"))),
            meta::Set::SessionsDirectories(meta::SessionsDirectories(vec![FilePath(
                self.text("sessions"),
            )])),
            meta::Set::ThreadDatabases(meta::ThreadDatabases(vec![])),
            meta::Set::SubscriberCapacity(signal_codex_harness_nexus::SubscriberCapacity(16)),
        ]
    }

    fn placed(&self, name: &str, rows: &[&str]) {
        let staged = self.path("staging").join(name);
        fs::write(&staged, rows.concat()).expect("staged rollout");
        fs::rename(&staged, self.path("sessions").join(name)).expect("rollout moved in");
    }

    fn hooked(&self, payload: &str) -> ProcessOutput {
        let mut child = Command::new(Pair::executable("codex-harness-hook"))
            .envs(self.environment())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the hook client starts");
        child
            .stdin
            .take()
            .expect("the hook client's input")
            .write_all(payload.as_bytes())
            .expect("the payload is written");
        child.wait_with_output().expect("the hook client ends")
    }
}

/// The pair as its launcher runs it: the launcher, the daemon and the
/// translator it started, and the scratch they run in.
struct Pair {
    scratch: Scratch,
    launcher: Child,
    nexus: Pid,
    translator: Pid,
    ended: bool,
}

/// One of the pair's two processes, to end it by.
#[derive(Clone, Copy, Debug)]
enum Member {
    Nexus,
    Translator,
}

trait Pairing: Sized {
    /// Starts the pair and waits for the daemon's meta socket and both of
    /// the translator's sockets to appear.
    fn started() -> Self;
    fn sockets(&self) -> SocketPaths<CodexHarness>;
    fn executable(name: &str) -> PathBuf;
    fn meta(&self, input: meta::Input) -> meta::Output;
    /// A public request answered once, or the CLI's error when it is not
    /// answered.
    fn ask(&self, input: Input) -> Result<Output, String>;
    /// A subscription through the CLI `executable`, given `input` as its
    /// datom, and its answers as they come.
    fn following<Answer: Decoded>(&self, executable: &str, input: String) -> Subscription<Answer>;
    fn subscribe(&self) -> Subscription<Output>;
    /// The configuration's meta subscription, which stays open.
    fn meta_subscribe(&self) -> Subscription<meta::Output>;
    /// The configuration as the meta socket opens a subscription on it.
    fn readout(&self) -> meta::ConfigurationReadout;
    /// Sets each of the Nexus's settings, checking each answer.
    fn configured(&self);
    /// Ends one member and waits for the launcher: it ends the other and
    /// fails, and neither process is left.
    fn end(self, member: Member);
}

impl Pairing for Pair {
    fn started() -> Self {
        let scratch = Scratch::made();
        let place = scratch.place();
        let sockets = SocketPaths::<CodexHarness>::from(&place);
        let (appeared, appearances) = channel();
        let mut watcher = notify::recommended_watcher(move |event| {
            let _ = appeared.send(event);
        })
        .expect("a watch on the runtime directory");
        watcher
            .watch(Path::new(&place.runtime.0), RecursiveMode::NonRecursive)
            .expect("the runtime directory is watched");
        let launcher = Command::new(Self::executable("codex-harness-pair"))
            .arg(shared_translator::encode(&place))
            .envs(scratch.environment())
            .stdin(Stdio::null())
            .spawn()
            .expect("the pair launcher starts");
        for socket in [&sockets.meta, &sockets.translator, &sockets.meta_translator] {
            while !socket.exists() {
                appearances
                    .recv_timeout(DEADLINE)
                    .unwrap_or_else(|_| panic!("{} appears", socket.display()))
                    .expect("the runtime directory's watch reports");
            }
        }
        let children = fs::read_to_string(format!("/proc/{0}/task/{0}/children", launcher.id()))
            .expect("the launcher's children");
        let mut nexus = None;
        let mut translator = None;
        for child in children.split_whitespace() {
            let pid = Pid::from_raw(child.parse().expect("a process id"));
            let executable = fs::read_link(format!("/proc/{child}/exe")).expect("its executable");
            match executable.file_name().and_then(|name| name.to_str()) {
                Some("codex-harness-nexus") => nexus = Some(pid),
                Some("codex-harness-translator") => translator = Some(pid),
                other => panic!("the launcher started {other:?}"),
            }
        }
        Self {
            scratch,
            launcher,
            nexus: nexus.expect("the launcher started the daemon"),
            translator: translator.expect("the launcher started the translator"),
            ended: false,
        }
    }

    fn sockets(&self) -> SocketPaths<CodexHarness> {
        SocketPaths::<CodexHarness>::from(&self.scratch.place())
    }

    fn executable(name: &str) -> PathBuf {
        let package = std::env::var_os(PACKAGE)
            .unwrap_or_else(|| panic!("{PACKAGE} names the Codex Harness Nexus package"));
        Path::new(&package).join("bin").join(name)
    }

    fn meta(&self, input: meta::Input) -> meta::Output {
        let output = Command::new(Self::executable("codex-harness-meta"))
            .arg(shared_translator::encode(&input))
            .envs(self.scratch.environment())
            .output()
            .expect("the meta CLI runs");
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{input:?} is answered: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        meta::Output::decoded(&text).unwrap_or_else(|| panic!("a meta answer: {text}"))
    }

    fn ask(&self, input: Input) -> Result<Output, String> {
        let output = Command::new(Self::executable("codex-harness"))
            .arg(shared_translator::encode(&input))
            .envs(self.scratch.environment())
            .output()
            .expect("the public CLI runs");
        let text = String::from_utf8_lossy(&output.stdout);
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        Ok(Output::decoded(&text).unwrap_or_else(|| panic!("a public answer: {text}")))
    }

    fn following<Answer: Decoded>(&self, executable: &str, input: String) -> Subscription<Answer> {
        let mut child = Command::new(Self::executable(executable))
            .arg(input)
            .envs(self.scratch.environment())
            .stdout(Stdio::piped())
            .spawn()
            .expect("the CLI subscribes");
        let stdout = child.stdout.take().expect("the subscription's output");
        let (answered, answers) = channel();
        // An answer may span lines; the lines read since the last answer
        // are one answer once they decode as one.
        std::thread::spawn(move || {
            let mut text = String::new();
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { return };
                text.push_str(&line);
                text.push('\n');
                if let Some(answer) = Answer::decoded(&text) {
                    text.clear();
                    if answered.send(answer).is_err() {
                        return;
                    }
                }
            }
        });
        Subscription { child, answers }
    }

    fn subscribe(&self) -> Subscription<Output> {
        self.following(
            "codex-harness",
            shared_translator::encode(&Input::Subscribe),
        )
    }

    fn meta_subscribe(&self) -> Subscription<meta::Output> {
        self.following(
            "codex-harness-meta",
            shared_translator::encode(&meta::Input::Subscribe),
        )
    }

    fn readout(&self) -> meta::ConfigurationReadout {
        match self.meta_subscribe().next() {
            meta::Output::Subscribed(Frame::Opened(readout)) => readout,
            other => panic!("the configuration is read back: {other:?}"),
        }
    }

    fn configured(&self) {
        for set in self.scratch.settings() {
            assert_eq!(
                self.meta(meta::Input::Configure(set.clone())),
                meta::Output::Configured(set)
            );
        }
    }

    fn end(mut self, member: Member) {
        let pid = match member {
            Member::Nexus => self.nexus,
            Member::Translator => self.translator,
        };
        kill(pid, ProcessSignal::SIGTERM).expect("the member is signalled");
        let status = self.launcher.wait().expect("the launcher ends");
        self.ended = true;
        assert!(
            !status.success(),
            "the launcher fails when a member ends: {status:?}"
        );
        for (name, pid) in [("daemon", self.nexus), ("translator", self.translator)] {
            assert!(
                !Path::new(&format!("/proc/{pid}")).exists(),
                "the {name} is ended and reaped once {member:?} ended"
            );
        }
    }
}

/// Whatever a failed test left running is killed.
impl Drop for Pair {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        let _ = kill(self.nexus, ProcessSignal::SIGKILL);
        let _ = kill(self.translator, ProcessSignal::SIGKILL);
        let _ = self.launcher.kill();
        let _ = self.launcher.wait();
    }
}

/// A subscription through a CLI, and its answers as they come.
struct Subscription<Answer> {
    child: Child,
    answers: Receiver<Answer>,
}

trait Following<Answer> {
    fn next(&self) -> Answer;
}

impl<Answer> Following<Answer> for Subscription<Answer> {
    fn next(&self) -> Answer {
        self.answers
            .recv_timeout(DEADLINE)
            .expect("the subscription answers")
    }
}

impl<Answer> Drop for Subscription<Answer> {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn session_start() -> Input {
    session_start_at(None)
}

/// The session's start, naming the rollout it will write, if it names one.
fn session_start_at(rollout: Option<&Path>) -> Input {
    Input::Report(Hook::SessionStart(SessionStart_Data {
        session_id: harness::SessionId(SESSION.into()),
        file_path_option: rollout.map(|path| FilePath(path.to_string_lossy().into_owned())),
    }))
}

/// Codex's payload at the session's start, as its hook gives it, synthetic:
/// it names the thread, no rollout yet, and fields the client leaves unread.
fn session_start_payload() -> String {
    serde_json::json!({
        "hook_event_name": "SessionStart",
        "session_id": SESSION,
        "transcript_path": null,
        "cwd": "/home/codex",
        "source": "startup",
    })
    .to_string()
}

/// The hook client ended as a hook of ours must, whatever happened: with 0,
/// having printed nothing.
fn ended_silently(hooked: &ProcessOutput, payload: &str) {
    assert_eq!(
        hooked.status.code(),
        Some(0),
        "the hook client ends with 0 at {payload}"
    );
    assert!(
        hooked.stdout.is_empty() && hooked.stderr.is_empty(),
        "the hook client prints nothing at {payload}: {} {}",
        String::from_utf8_lossy(&hooked.stdout),
        String::from_utf8_lossy(&hooked.stderr)
    );
}

/// A thread database as Codex keeps one, synthetic: its `threads` table with
/// the two columns the translator reads, holding each thread's id and the
/// rollout it writes.
fn thread_database(path: &Path, threads: &[(&str, &Path)]) {
    let database = rusqlite::Connection::open(path).expect("a thread database");
    database
        .execute(
            "CREATE TABLE threads (id TEXT PRIMARY KEY, rollout_path TEXT NOT NULL)",
            [],
        )
        .expect("its threads table");
    for (id, rollout) in threads {
        database
            .execute(
                "INSERT INTO threads (id, rollout_path) VALUES (?1, ?2)",
                rusqlite::params![id, rollout.to_string_lossy().into_owned()],
            )
            .expect("a thread");
    }
}

/// The session as it starts, before its rollout is read.
fn dry() -> Observed {
    Observed {
        flow_id: FlowId(FLOW.into()),
        state: State::Dry,
        tokens: Tokens(0),
        background_work_vector: vec![],
    }
}

/// Follows a subscription until the turn ends, and answers each transition.
trait Turning {
    fn turn(&self) -> Vec<(Event, State)>;
}

impl Turning for Subscription<Output> {
    fn turn(&self) -> Vec<(Event, State)> {
        let mut transitions = vec![];
        while !matches!(transitions.last(), Some((Event::TurnEnded, _))) {
            match self.next() {
                Output::Subscribed(Frame::Changed(Changed::Transition(transition))) => {
                    assert_eq!(transition.flow_id, FlowId(FLOW.into()));
                    transitions.push((transition.event, transition.state));
                }
                other => panic!("the subscriber follows each transition: {other:?}"),
            }
        }
        transitions
    }
}

/// A sessions directory made whole beside the scratch, holding one rollout
/// of a whole turn, then moved to `directory`, so it appears with its
/// rollout already inside.
fn made_with_rollout(scratch: &Scratch, directory: &Path, rollout: &str) {
    let staged = scratch.path("staging").join("sessions");
    fs::create_dir(&staged).expect("a staged sessions directory");
    fs::write(
        staged.join(rollout),
        [SESSION_META, TASK_STARTED, TOKEN_COUNT, TASK_COMPLETE].concat(),
    )
    .expect("a staged rollout");
    fs::rename(&staged, directory).expect("the sessions directory moved in");
}

#[test]
fn the_public_socket_opens_only_once_the_configuration_is_ready() {
    let pair = Pair::started();
    let sockets = pair.sockets();
    let settings = pair.scratch.settings();
    let (last, before) = settings.split_last().expect("settings");
    for set in before {
        assert!(!sockets.public.exists(), "not ready before {set:?}");
        assert_eq!(
            pair.meta(meta::Input::Configure(set.clone())),
            meta::Output::Configured(set.clone())
        );
    }
    assert!(!sockets.public.exists(), "not ready before {last:?}");
    // The daemon has answered, so it has opened its Memory.
    assert!(
        pair.scratch
            .place()
            .memory_path(CodexHarness::name())
            .exists(),
        "the Memory is named after the Nexus, in the place's state"
    );
    assert_eq!(
        pair.meta(meta::Input::Configure(last.clone())),
        meta::Output::Configured(last.clone())
    );
    assert!(
        sockets.public.exists(),
        "the public socket is open once the configuration is ready"
    );
    let readout = pair.readout();
    assert_eq!(
        readout.awaited_directories,
        meta::AwaitedDirectories(vec![]),
        "a sessions directory there is not awaited"
    );
    let configuration = readout.configuration;
    assert_eq!(
        configuration,
        meta::Configuration {
            // The text budget is the Nexus's, shown once set, as a later
            // test reads it back.
            text_budget_option: None,
            flows_root_option: Some(meta::FlowsRoot(pair.scratch.text("flows"))),
            identity_producer_option: Some(meta::IdentityProducer(pair.scratch.text("flow-id"))),
            sessions_directories_option: Some(meta::SessionsDirectories(vec![FilePath(
                pair.scratch.text("sessions")
            )])),
            thread_databases_option: Some(meta::ThreadDatabases(vec![])),
            subscriber_capacity_option: Some(signal_codex_harness_nexus::SubscriberCapacity(16)),
        }
    );
    pair.end(Member::Nexus);
}

/// Why a direct subscription stops being followed: its first answer came,
/// or the exchange failed before it.
#[derive(Debug)]
enum FirstAnswer {
    Read(Output),
    Failed(ExchangeError),
}

impl From<ExchangeError> for FirstAnswer {
    fn from(error: ExchangeError) -> Self {
        Self::Failed(error)
    }
}

#[test]
fn a_caller_that_dials_the_public_socket_itself_is_answered_as_the_translator_is() {
    let pair = Pair::started();
    pair.configured();
    // This process is not the paired translator: it dials the public socket
    // itself and greets it. The Nexus keeps nobody out, so its report is
    // admitted and answered once, then the exchange ends.
    let dialed = || {
        QueryingConnection::<Input, Output>::greeted(
            UnixStream::connect(pair.sockets().public).expect("the public socket is dialed"),
            Patience::Progress(DEADLINE),
            FrameCapacity::from(1 << 20),
        )
        .expect("the contract is greeted")
    };
    let mut reporting = dialed();
    reporting.open(session_start()).expect("the report is sent");
    let mut answers = vec![];
    reporting
        .follow::<ExchangeError>(|answer| {
            answers.push(answer);
            Ok(())
        })
        .expect("the exchange ends once answered");
    assert_eq!(
        answers,
        vec![Output::Reported],
        "a direct caller's report is admitted"
    );
    // Its subscription is carried too, and opens on the session its own
    // report started.
    let mut subscribing = dialed();
    subscribing
        .open(Input::Subscribe)
        .expect("the subscription is asked");
    match subscribing.follow(|answer| Err(FirstAnswer::Read(answer))) {
        Err(FirstAnswer::Read(answer)) => assert_eq!(
            answer,
            Output::Subscribed(Frame::Opened(Observations(vec![dry()]))),
            "a direct caller's subscription opens on the session it reported"
        ),
        Err(FirstAnswer::Failed(error)) => panic!("the direct subscription failed: {error:?}"),
        Ok(()) => panic!("the direct subscription ended before it opened"),
    }
    pair.end(Member::Nexus);
}

#[test]
fn the_hook_client_reports_codexs_session_start_through_the_pair() {
    let pair = Pair::started();
    pair.configured();
    let payload = session_start_payload();
    ended_silently(&pair.scratch.hooked(&payload), &payload);
    let subscription = pair.subscribe();
    assert_eq!(
        subscription.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![dry()]))),
        "the session the hook started is followed"
    );
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn the_hook_client_ends_with_0_and_prints_nothing_at_a_payload_it_cannot_report() {
    let pair = Pair::started();
    pair.configured();
    let unstarted = serde_json::json!({
        "hook_event_name": "PostToolUse",
        "session_id": SESSION,
    })
    .to_string();
    let unknown = serde_json::json!({
        "hook_event_name": "PreToolUse",
        "session_id": SESSION,
    })
    .to_string();
    // Not JSON, an event the reader does not know, and a tool used in a
    // session never started, which is read and sent, and refused.
    for payload in ["{", unknown.as_str(), unstarted.as_str()] {
        ended_silently(&pair.scratch.hooked(payload), payload);
    }
    let subscription = pair.subscribe();
    assert_eq!(
        subscription.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![]))),
        "no payload started a session"
    );
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn the_hook_client_with_no_configuration_or_no_translator_ends_with_0_and_prints_nothing() {
    let scratch = Scratch::made();
    let payload = session_start_payload();
    // The configuration names the place, but no translator listens there.
    ended_silently(&scratch.hooked(&payload), &payload);
    fs::remove_file(&scratch.configuration_file().path).expect("the configuration removed");
    ended_silently(&scratch.hooked(&payload), &payload);
}

#[test]
fn an_invalid_setting_is_refused_typed_and_never_kept() {
    let pair = Pair::started();
    let relative = FilePath("relative/sessions".into());
    for (set, refusal) in [
        (
            meta::Set::SubscriberCapacity(signal_codex_harness_nexus::SubscriberCapacity(0)),
            meta::ConfigurationRefusal::InvalidCapacity(
                signal_codex_harness_nexus::SubscriberCapacity(0),
            ),
        ),
        (
            meta::Set::SubscriberCapacity(signal_codex_harness_nexus::SubscriberCapacity(-1)),
            meta::ConfigurationRefusal::InvalidCapacity(
                signal_codex_harness_nexus::SubscriberCapacity(-1),
            ),
        ),
        (
            meta::Set::FlowsRoot(meta::FlowsRoot("relative/flows".into())),
            meta::ConfigurationRefusal::InvalidPath(FilePath("relative/flows".into())),
        ),
        (
            meta::Set::SessionsDirectories(meta::SessionsDirectories(vec![
                FilePath(pair.scratch.text("sessions")),
                relative.clone(),
            ])),
            meta::ConfigurationRefusal::InvalidPath(relative),
        ),
        (
            meta::Set::TextBudget(meta::TextBudget {
                node_limit: meta::NodeLimit(0),
                depth_limit: meta::DepthLimit(32),
            }),
            meta::ConfigurationRefusal::InvalidTextBudget(meta::TextBudget {
                node_limit: meta::NodeLimit(0),
                depth_limit: meta::DepthLimit(32),
            }),
        ),
    ] {
        assert_eq!(
            pair.meta(meta::Input::Configure(set)),
            meta::Output::ConfigureRefused(refusal)
        );
    }
    assert_eq!(
        pair.meta(meta::Input::Subscribe),
        meta::Output::ConfigureRefused(meta::ConfigurationRefusal::CapacityUnset),
        "no refused capacity is kept, and a subscription needs one"
    );
    let capacity =
        meta::Set::SubscriberCapacity(signal_codex_harness_nexus::SubscriberCapacity(16));
    assert_eq!(
        pair.meta(meta::Input::Configure(capacity.clone())),
        meta::Output::Configured(capacity)
    );
    let configuration = pair.readout().configuration;
    assert_eq!(
        configuration,
        meta::Configuration {
            text_budget_option: None,
            flows_root_option: None,
            identity_producer_option: None,
            sessions_directories_option: None,
            thread_databases_option: None,
            subscriber_capacity_option: Some(signal_codex_harness_nexus::SubscriberCapacity(16)),
        },
        "no refused value is kept"
    );
    assert!(!pair.sockets().public.exists());
    pair.end(Member::Nexus);
}

#[test]
fn the_configuration_readout_shows_the_nexus_text_budget() {
    let pair = Pair::started();
    pair.configured();
    let budget = meta::TextBudget {
        node_limit: meta::NodeLimit(1024),
        depth_limit: meta::DepthLimit(32),
    };
    assert_eq!(
        pair.meta(meta::Input::Configure(meta::Set::TextBudget(
            budget.clone()
        ))),
        meta::Output::Configured(meta::Set::TextBudget(budget.clone()))
    );
    assert_eq!(
        pair.readout().configuration.text_budget_option,
        Some(budget)
    );
    pair.end(Member::Nexus);
}

#[test]
fn a_rollout_in_a_sessions_directory_is_discovered_folded_and_shown() {
    let pair = Pair::started();
    pair.configured();
    assert_eq!(
        pair.ask(Input::Report(Hook::PostToolUse(harness::SessionId(
            SESSION.into()
        )))),
        Ok(Output::ReportRefused(ReportFailure::Unregistered(
            harness::SessionId(SESSION.into())
        ))),
        "a hook before its session started names no session"
    );
    assert_eq!(pair.ask(session_start()), Ok(Output::Reported));
    let subscription = pair.subscribe();
    assert_eq!(
        subscription.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![dry()])))
    );
    // A capacity set while a subscriber follows resizes its publisher.
    let resized = meta::Set::SubscriberCapacity(signal_codex_harness_nexus::SubscriberCapacity(8));
    assert_eq!(
        pair.meta(meta::Input::Configure(resized.clone())),
        meta::Output::Configured(resized)
    );
    pair.scratch.placed(
        &format!("rollout-{SESSION}.jsonl"),
        &[SESSION_META, TASK_STARTED, TOKEN_COUNT, TASK_COMPLETE],
    );
    let transitions = subscription.turn();
    let [
        (Event::PromptSubmitted, State::Flow(Flow::Working)),
        (Event::Tokens(tokens), State::Flow(Flow::Working)),
        (Event::Response(_), _),
        (Event::TurnEnded, State::Flow(Flow::Rested)),
    ] = &transitions[..]
    else {
        panic!("the rows tell the turn: {transitions:?}");
    };
    let shown = pair.subscribe();
    assert_eq!(
        shown.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![Observed {
            flow_id: FlowId(FLOW.into()),
            state: State::Flow(Flow::Rested),
            tokens: *tokens,
            background_work_vector: vec![],
        }]))),
        "a new subscriber is shown the folded session"
    );
    drop(shown);
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn a_session_start_naming_no_rollout_follows_the_rollout_its_thread_database_names() {
    let pair = Pair::started();
    pair.configured();
    let name = format!("rollout-{SESSION}.jsonl");
    let rollout = pair.scratch.path("sessions").join(&name);
    // The databases are asked in the order they are set: one not there, one
    // that does not hold the thread, then the one that names its rollout.
    let absent = pair.scratch.path("absent.sqlite");
    let other = pair.scratch.path("other.sqlite");
    let holding = pair.scratch.path("state.sqlite");
    thread_database(
        &other,
        &[(
            "01a1e4cb-0000-7000-8000-000000000000",
            &pair.scratch.path("sessions").join("rollout-other.jsonl"),
        )],
    );
    thread_database(&holding, &[(SESSION, &rollout)]);
    let databases = meta::Set::ThreadDatabases(meta::ThreadDatabases(
        [&absent, &other, &holding]
            .into_iter()
            .map(|path| FilePath(path.to_string_lossy().into_owned()))
            .collect(),
    ));
    assert_eq!(
        pair.meta(meta::Input::Configure(databases.clone())),
        meta::Output::Configured(databases)
    );
    assert_eq!(pair.ask(session_start()), Ok(Output::Reported));
    let subscription = pair.subscribe();
    assert_eq!(
        subscription.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![dry()])))
    );
    // The rollout holds no session_meta row, so it cannot be found by its
    // first row: only the database names it.
    pair.scratch
        .placed(&name, &[TASK_STARTED, TOKEN_COUNT, TASK_COMPLETE]);
    let transitions = subscription.turn();
    assert_eq!(
        transitions.first(),
        Some(&(Event::PromptSubmitted, State::Flow(Flow::Working))),
        "the rollout the database names is read from its start: {transitions:?}"
    );
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn an_absent_sessions_directory_is_configured_awaited_and_found_once_it_is_made() {
    let pair = Pair::started();
    let sessions = pair.scratch.path("later/.codex/sessions");
    let directory = FilePath(sessions.to_string_lossy().into_owned());
    for set in pair.scratch.settings() {
        let set = match set {
            meta::Set::SessionsDirectories(_) => {
                meta::Set::SessionsDirectories(meta::SessionsDirectories(vec![directory.clone()]))
            }
            set => set,
        };
        assert_eq!(
            pair.meta(meta::Input::Configure(set.clone())),
            meta::Output::Configured(set),
            "a sessions directory not yet there is configured"
        );
    }
    assert!(
        pair.sockets().public.exists(),
        "the public socket does not wait for a sessions directory"
    );
    let readout = pair.readout();
    assert_eq!(
        readout.configuration.sessions_directories_option,
        Some(meta::SessionsDirectories(vec![directory.clone()])),
        "it is recorded"
    );
    assert_eq!(
        readout.awaited_directories,
        meta::AwaitedDirectories(vec![directory.clone()]),
        "it is awaited"
    );
    let name = format!("rollout-{SESSION}.jsonl");
    assert_eq!(
        pair.ask(session_start_at(Some(&sessions.join(&name)))),
        Ok(Output::Reported)
    );
    let subscription = pair.subscribe();
    assert_eq!(
        subscription.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![dry()])))
    );
    fs::create_dir(pair.scratch.path("later")).expect("the first level");
    fs::create_dir(pair.scratch.path("later/.codex")).expect("the second level");
    made_with_rollout(&pair.scratch, &sessions, &name);
    let transitions = subscription.turn();
    assert_eq!(
        transitions.first(),
        Some(&(Event::PromptSubmitted, State::Flow(Flow::Working))),
        "the rollout inside is read from its start: {transitions:?}"
    );
    assert_eq!(
        pair.readout().awaited_directories,
        meta::AwaitedDirectories(vec![]),
        "nothing is awaited once it is there"
    );
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn a_sessions_directory_that_cannot_be_read_is_refused_typed_and_never_kept() {
    let pair = Pair::started();
    pair.configured();
    let locked = pair.scratch.path("locked");
    fs::create_dir(&locked).expect("a directory to lock");
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).expect("locked");
    assert!(
        fs::read_dir(&locked)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied),
        "this test runs as a user whom mode 000 denies"
    );
    let set = meta::Set::SessionsDirectories(meta::SessionsDirectories(vec![FilePath(
        pair.scratch.text("locked"),
    )]));
    let answer = pair.meta(meta::Input::Configure(set));
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).expect("unlocked");
    let meta::Output::ConfigureRefused(meta::ConfigurationRefusal::UnwatchableDirectory(
        unwatchable,
    )) = answer
    else {
        panic!("a directory that cannot be watched is refused typed: {answer:?}");
    };
    assert_eq!(unwatchable.file_path, FilePath(pair.scratch.text("locked")));
    assert!(
        unwatchable.diagnostic.0.contains("Permission denied"),
        "the refusal tells why: {}",
        unwatchable.diagnostic.0
    );
    let readout = pair.readout();
    assert_eq!(
        readout.configuration.sessions_directories_option,
        Some(meta::SessionsDirectories(vec![FilePath(
            pair.scratch.text("sessions")
        )])),
        "the refused directories are never kept"
    );
    assert_eq!(
        readout.awaited_directories,
        meta::AwaitedDirectories(vec![])
    );
    // The watch before the refusal still serves.
    let name = format!("rollout-{SESSION}.jsonl");
    assert_eq!(pair.ask(session_start()), Ok(Output::Reported));
    let subscription = pair.subscribe();
    assert_eq!(
        subscription.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![dry()])))
    );
    pair.scratch.placed(
        &name,
        &[SESSION_META, TASK_STARTED, TOKEN_COUNT, TASK_COMPLETE],
    );
    subscription.turn();
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn a_sessions_directory_removed_and_made_anew_is_watched_again() {
    let pair = Pair::started();
    pair.configured();
    let sessions = pair.scratch.path("sessions");
    let name = format!("rollout-{SESSION}.jsonl");
    assert_eq!(
        pair.ask(session_start_at(Some(&sessions.join(&name)))),
        Ok(Output::Reported)
    );
    let subscription = pair.subscribe();
    assert_eq!(
        subscription.next(),
        Output::Subscribed(Frame::Opened(Observations(vec![dry()])))
    );
    fs::remove_dir(&sessions).expect("the sessions directory removed");
    made_with_rollout(&pair.scratch, &sessions, &name);
    let transitions = subscription.turn();
    assert_eq!(
        transitions.first(),
        Some(&(Event::PromptSubmitted, State::Flow(Flow::Working))),
        "the rollout in the directory made anew is read: {transitions:?}"
    );
    assert_eq!(
        pair.readout().awaited_directories,
        meta::AwaitedDirectories(vec![])
    );
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn an_open_meta_subscription_carries_each_change_of_the_nexus_the_text_budget_among_them() {
    let pair = Pair::started();
    pair.configured();
    let subscription = pair.meta_subscribe();
    let meta::Output::Subscribed(Frame::Opened(readout)) = subscription.next() else {
        panic!("the meta subscription opens on the readout");
    };
    assert_eq!(
        readout.configuration.text_budget_option, None,
        "it opens with no text budget, none being set"
    );
    assert_eq!(
        readout.awaited_directories,
        meta::AwaitedDirectories(vec![])
    );
    // The text budget, set on the meta socket while the subscription is
    // open.
    let budget = meta::Set::TextBudget(meta::TextBudget {
        node_limit: meta::NodeLimit(1024),
        depth_limit: meta::DepthLimit(32),
    });
    assert_eq!(
        pair.meta(meta::Input::Configure(budget.clone())),
        meta::Output::Configured(budget.clone())
    );
    assert_eq!(
        subscription.next(),
        meta::Output::Subscribed(Frame::Changed(meta::ConfigurationChange::Set(budget))),
        "the Nexus's text budget reaches the open subscription"
    );
    // A Nexus setting: sessions directories not yet there.
    let later = pair.scratch.path("later/sessions");
    let directories = meta::Set::SessionsDirectories(meta::SessionsDirectories(vec![FilePath(
        later.to_string_lossy().into_owned(),
    )]));
    assert_eq!(
        pair.meta(meta::Input::Configure(directories.clone())),
        meta::Output::Configured(directories.clone())
    );
    assert_eq!(
        subscription.next(),
        meta::Output::Subscribed(Frame::Changed(meta::ConfigurationChange::Set(directories))),
        "the Nexus's setting reaches the open subscription"
    );
    assert_eq!(
        subscription.next(),
        meta::Output::Subscribed(Frame::Changed(
            meta::ConfigurationChange::AwaitedDirectories(meta::AwaitedDirectories(vec![
                FilePath(later.to_string_lossy().into_owned())
            ]))
        )),
        "the directory not yet there is awaited"
    );
    fs::create_dir_all(&later).expect("the sessions directory made");
    assert_eq!(
        subscription.next(),
        meta::Output::Subscribed(Frame::Changed(
            meta::ConfigurationChange::AwaitedDirectories(meta::AwaitedDirectories(vec![]))
        )),
        "once it is there, it is awaited no more"
    );
    drop(subscription);
    pair.end(Member::Nexus);
}

#[test]
fn the_pair_ends_together_and_is_reaped() {
    Pair::started().end(Member::Translator);
}

#[test]
fn a_launcher_ended_by_sigterm_ends_its_pair() {
    let mut pair = Pair::started();
    kill(
        Pid::from_raw(i32::try_from(pair.launcher.id()).expect("a process id")),
        ProcessSignal::SIGTERM,
    )
    .expect("the launcher is signalled");
    let status = pair.launcher.wait().expect("the launcher ends");
    pair.ended = true;
    assert!(
        !status.success(),
        "the launcher ends in an error naming the signal: {status:?}"
    );
    for (name, pid) in [("daemon", pair.nexus), ("translator", pair.translator)] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "the {name} ends with its launcher"
        );
    }
}

#[test]
fn a_cli_with_no_configuration_file_is_refused_missing_and_sends_nothing() {
    let scratch = Scratch::made();
    let configuration = scratch.configuration_file();
    fs::remove_file(&configuration.path).expect("the configuration removed");
    for (executable, input) in [
        ("codex-harness", shared_translator::encode(&session_start())),
        (
            "codex-harness-meta",
            shared_translator::encode(&meta::Input::Subscribe),
        ),
    ] {
        let output = Command::new(Pair::executable(executable))
            .arg(input)
            .envs(scratch.environment())
            .output()
            .expect("the CLI runs");
        assert_eq!(
            output.status.code(),
            Some(2),
            "{executable} exits 2 when it has no configuration"
        );
        assert!(output.stdout.is_empty(), "{executable} answers nothing");
        let refusal = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            ConfigurationRefusal::decoded(&refusal),
            Some(ConfigurationRefusal::Missing(ConfigurationPath(
                configuration.path.to_string_lossy().into_owned()
            ))),
            "{executable} names the file it found missing: {refusal}"
        );
    }
}

/// The absolute path of the Codex executable the tests run.
fn codex_executable() -> String {
    std::env::var(CODEX).unwrap_or_else(|_| panic!("{CODEX} names the Codex executable"))
}

/// A hook as Codex's app server lists it.
#[derive(Clone, Debug)]
struct ListedHook {
    key: String,
    command: String,
    current_hash: String,
    trust_status: String,
}

/// Codex's app server for one scratch home, spoken to as the pair's
/// translator speaks to it: one JSON a line, no `jsonrpc` field, the
/// handshake `initialize` then `initialized`. It ends when it is dropped.
struct AppServer {
    child: Child,
    input: ChildStdin,
    lines: Receiver<String>,
    last_id: i64,
}

trait AppServing: Sized {
    /// Starts the server on `home` and completes the handshake.
    fn started(home: &Path, private_home: &Path) -> Self;
    fn sent(&mut self, message: &Value);
    /// The result of one request; the notifications the server sends, which
    /// have no id, are passed over.
    fn requested(&mut self, method: &str, params: Value) -> Value;
    /// The hooks listed for `home`.
    fn hooks(&mut self, home: &Path) -> Vec<ListedHook>;
    /// Trusts each hook at the hash it has now, in one `config/batchWrite`.
    fn trusts(&mut self, hooks: &[ListedHook]);
}

impl AppServing for AppServer {
    fn started(home: &Path, private_home: &Path) -> Self {
        let mut child = Command::new(codex_executable())
            .arg("app-server")
            .env("CODEX_HOME", home)
            .env("HOME", private_home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("the app server starts");
        let input = child.stdin.take().expect("the app server's input");
        let stdout = child.stdout.take().expect("the app server's output");
        let (read, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { return };
                if read.send(line).is_err() {
                    return;
                }
            }
        });
        let mut server = Self {
            child,
            input,
            lines,
            last_id: 0,
        };
        server.requested(
            "initialize",
            json!({ "clientInfo": { "name": "codex-harness-nexus-tests", "version": "0.2.0" } }),
        );
        server.sent(&json!({ "method": "initialized" }));
        server
    }

    fn sent(&mut self, message: &Value) {
        writeln!(self.input, "{message}").expect("a message is written to the app server");
        self.input
            .flush()
            .expect("the app server's input is flushed");
    }

    fn requested(&mut self, method: &str, params: Value) -> Value {
        self.last_id += 1;
        let id = self.last_id;
        self.sent(&json!({ "id": id, "method": method, "params": params }));
        loop {
            let line = self
                .lines
                .recv_timeout(DEADLINE)
                .unwrap_or_else(|_| panic!("the app server answers {method}"));
            let Ok(message) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if message.get("method").is_some() || message.get("id") != Some(&json!(id)) {
                continue;
            }
            assert!(
                message.get("error").is_none(),
                "{method} is answered with a result: {message}"
            );
            return message["result"].clone();
        }
    }

    fn hooks(&mut self, home: &Path) -> Vec<ListedHook> {
        let listing = self.requested("hooks/list", json!({ "cwds": [home] }));
        let field = |hook: &Value, name: &str| {
            hook[name]
                .as_str()
                .unwrap_or_else(|| panic!("a listed hook has {name}: {hook}"))
                .to_owned()
        };
        listing["data"]
            .as_array()
            .expect("the listing's data")
            .iter()
            .flat_map(|entry| entry["hooks"].as_array().expect("an entry's hooks"))
            .map(|hook| ListedHook {
                key: field(hook, "key"),
                command: field(hook, "command"),
                current_hash: field(hook, "currentHash"),
                trust_status: field(hook, "trustStatus"),
            })
            .collect()
    }

    fn trusts(&mut self, hooks: &[ListedHook]) {
        let trust: serde_json::Map<String, Value> = hooks
            .iter()
            .map(|hook| {
                (
                    hook.key.clone(),
                    json!({ "trusted_hash": hook.current_hash }),
                )
            })
            .collect();
        self.requested(
            "config/batchWrite",
            json!({
                "edits": [{ "keyPath": "hooks.state", "value": trust, "mergeStrategy": "upsert" }],
                "reloadUserConfig": true,
            }),
        );
    }
}

impl Drop for AppServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A scratch Codex home: its files, and its hooks as a fresh app server
/// lists them.
struct CodexHome {
    path: PathBuf,
    private_home: PathBuf,
}

trait CodexHoming: Sized {
    fn made(scratch: &Scratch, name: &str) -> Self;
    fn file_path(&self) -> FilePath;
    fn hooks_json(&self) -> PathBuf;
    /// The key Codex holds a hook's trust under: its place in `hooks.json`,
    /// as `<event_snake>:<group>:<handler>`.
    fn key(&self, place: &str) -> String;
    /// The hooks as a fresh app server lists them now.
    fn listed(&self) -> Vec<ListedHook>;
    /// The hook at `place`, which must be listed.
    fn hook(&self, place: &str) -> ListedHook;
    /// Trusts every hook listed now, as Codex's own interface does.
    fn trust_all(&self);
    /// The trusted hash `config.toml` holds for a key; none when it holds
    /// none, or when there is no `config.toml`.
    fn trusted_hash(&self, key: &str) -> Option<String>;
    fn hooks_json_value(&self) -> Value;
}

impl CodexHoming for CodexHome {
    fn made(scratch: &Scratch, name: &str) -> Self {
        let path = scratch.path(name);
        fs::create_dir_all(&path).expect("a scratch Codex home");
        Self {
            path,
            private_home: scratch.path("home"),
        }
    }

    fn file_path(&self) -> FilePath {
        FilePath(self.path.to_string_lossy().into_owned())
    }

    fn hooks_json(&self) -> PathBuf {
        self.path.join("hooks.json")
    }

    fn key(&self, place: &str) -> String {
        format!("{}:{place}", self.hooks_json().display())
    }

    fn listed(&self) -> Vec<ListedHook> {
        AppServer::started(&self.path, &self.private_home).hooks(&self.path)
    }

    fn hook(&self, place: &str) -> ListedHook {
        let key = self.key(place);
        let listed = self.listed();
        listed
            .iter()
            .find(|hook| hook.key == key)
            .unwrap_or_else(|| panic!("{key} is listed among {listed:?}"))
            .clone()
    }

    fn trust_all(&self) {
        let mut server = AppServer::started(&self.path, &self.private_home);
        let listed = server.hooks(&self.path);
        server.trusts(&listed);
    }

    fn trusted_hash(&self, key: &str) -> Option<String> {
        let config = fs::read_to_string(self.path.join("config.toml")).unwrap_or_default();
        let header = format!("[hooks.state.\"{key}\"]");
        let mut lines = config.lines();
        lines.find(|line| line.trim() == header)?;
        lines
            .take_while(|line| !line.trim_start().starts_with('['))
            .find_map(|line| {
                line.trim()
                    .strip_prefix("trusted_hash = \"")?
                    .strip_suffix('"')
                    .map(str::to_owned)
            })
    }

    fn hooks_json_value(&self) -> Value {
        serde_json::from_slice(&fs::read(self.hooks_json()).expect("hooks.json is there"))
            .expect("hooks.json holds JSON")
    }
}

/// The foreign hook the home holds before the Nexus installs anything.
const FOREIGN: &str = "/opt/foreign/hook";

/// A hooks.json holding one foreign SessionStart group.
fn foreign_hooks_json() -> String {
    json!({ "hooks": { "SessionStart": [
        { "hooks": [{ "type": "command", "command": FOREIGN }] }
    ] } })
    .to_string()
}

/// The meta settings of a hook install, set in this order; the last of them
/// makes the Nexus install.
fn hook_settings(
    hooks: &[meta::HookName],
    client: &str,
    executable: &str,
    homes: &[&CodexHome],
) -> Vec<meta::Set> {
    vec![
        meta::Set::Hooks(meta::Hooks(hooks.to_vec())),
        meta::Set::HookClient(meta::HookClient(client.into())),
        meta::Set::CodexExecutable(meta::CodexExecutable(executable.into())),
        meta::Set::CodexHomes(meta::CodexHomes(
            homes.iter().map(|home| home.file_path()).collect(),
        )),
    ]
}

trait Configuring {
    /// One setting, checked to be answered as set.
    fn set(&self, set: meta::Set);
    /// The installations the configuration's readout shows.
    fn installations(&self) -> Vec<meta::HomeInstallation>;
}

impl Configuring for Pair {
    fn set(&self, set: meta::Set) {
        assert_eq!(
            self.meta(meta::Input::Configure(set.clone())),
            meta::Output::Configured(set)
        );
    }

    fn installations(&self) -> Vec<meta::HomeInstallation> {
        self.readout().installations.0
    }
}

/// What a home's installation must be.
fn installation_of(
    home: &CodexHome,
    installation: meta::Installation,
) -> Vec<meta::HomeInstallation> {
    vec![meta::HomeInstallation {
        file_path: home.file_path(),
        installation,
    }]
}

/// A pair, configured, and a Codex home holding a foreign hook that is
/// trusted, then installed into: SessionStart and PostToolUse of ours, the
/// pair's own hook client.
struct Installed {
    pair: Pair,
    home: CodexHome,
    client: String,
}

trait Installing: Sized {
    fn made() -> Self;
}

impl Installing for Installed {
    fn made() -> Self {
        let pair = Pair::started();
        pair.configured();
        let home = CodexHome::made(&pair.scratch, "codex-home");
        fs::write(home.hooks_json(), foreign_hooks_json()).expect("the foreign hooks.json");
        home.trust_all();
        let foreign = home.hook("session_start:0:0");
        assert_eq!(
            (foreign.command.as_str(), foreign.trust_status.as_str()),
            (FOREIGN, "trusted"),
            "the foreign hook is trusted before the Nexus installs"
        );
        let client = Pair::executable("codex-harness-hook")
            .to_string_lossy()
            .into_owned();
        for set in hook_settings(
            &[meta::HookName::SessionStart, meta::HookName::PostToolUse],
            &client,
            &codex_executable(),
            &[&home],
        ) {
            pair.set(set);
        }
        Self { pair, home, client }
    }
}

/// Asserts the hook at `session_start:0:0` is the foreign one, trusted, under
/// the hash it had when it was trusted.
fn foreign_is_trusted(home: &CodexHome, hash: &str) {
    foreign_is_trusted_at(home, "session_start:0:0", hash);
}

/// Asserts the hook at `place` is the foreign one, trusted, under the hash
/// it had when it was trusted.
fn foreign_is_trusted_at(home: &CodexHome, place: &str, hash: &str) {
    let foreign = home.hook(place);
    assert_eq!(foreign.command, FOREIGN);
    assert_eq!(
        foreign.trust_status, "trusted",
        "the foreign hook stays trusted"
    );
    assert_eq!(foreign.current_hash, hash);
    assert_eq!(
        home.trusted_hash(&home.key(place)).as_deref(),
        Some(hash),
        "the foreign hook keeps its trust in config.toml"
    );
}

/// Asserts the hook at `place` is ours, running `client`, and trusted.
fn ours_is_trusted(home: &CodexHome, place: &str, client: &str) {
    let ours = home.hook(place);
    assert_eq!(ours.command, client, "{place} runs the client");
    assert_eq!(ours.trust_status, "trusted", "{place} is trusted");
    assert_eq!(
        home.trusted_hash(&ours.key).as_deref(),
        Some(ours.current_hash.as_str()),
        "config.toml holds {place}'s current hash"
    );
}

#[test]
fn hooks_are_installed_beside_a_foreign_hook_and_both_are_trusted() {
    let pair = Pair::started();
    pair.configured();
    let home = CodexHome::made(&pair.scratch, "codex-home");
    fs::write(home.hooks_json(), foreign_hooks_json()).expect("the foreign hooks.json");
    home.trust_all();
    let foreign = home.hook("session_start:0:0");
    assert_eq!(
        (foreign.command.as_str(), foreign.trust_status.as_str()),
        (FOREIGN, "trusted")
    );
    let client = Pair::executable("codex-harness-hook")
        .to_string_lossy()
        .into_owned();
    let settings = hook_settings(
        &[meta::HookName::SessionStart, meta::HookName::PostToolUse],
        &client,
        &codex_executable(),
        &[&home],
    );
    // The meta subscription is open while the settings are made: each
    // setting is published as set, and the last, which installs, then the
    // installations.
    let subscription = pair.meta_subscribe();
    let meta::Output::Subscribed(Frame::Opened(opened)) = subscription.next() else {
        panic!("the meta subscription opens on the readout");
    };
    assert_eq!(opened.installations, meta::Installations(vec![]));
    assert_eq!(
        opened.hook_configuration,
        meta::HookConfiguration {
            hooks: meta::Hooks(vec![]),
            hook_client_option: None,
            codex_homes_option: None,
            codex_executable_option: None,
        }
    );
    for set in settings.clone() {
        pair.set(set.clone());
        assert_eq!(
            subscription.next(),
            meta::Output::Subscribed(Frame::Changed(meta::ConfigurationChange::Set(set))),
            "each hook setting reaches the open subscription"
        );
    }
    let installed = meta::Installations(installation_of(&home, meta::Installation::Installed));
    assert_eq!(
        subscription.next(),
        meta::Output::Subscribed(Frame::Changed(meta::ConfigurationChange::Installations(
            installed.clone()
        ))),
        "the installations follow the setting that installed"
    );
    drop(subscription);

    let readout = pair.readout();
    assert_eq!(readout.installations, installed);
    assert_eq!(
        readout.hook_configuration,
        meta::HookConfiguration {
            hooks: meta::Hooks(vec![
                meta::HookName::SessionStart,
                meta::HookName::PostToolUse,
            ]),
            hook_client_option: Some(meta::HookClient(client.clone())),
            codex_homes_option: Some(meta::CodexHomes(vec![home.file_path()])),
            codex_executable_option: Some(meta::CodexExecutable(codex_executable())),
        }
    );
    ours_is_trusted(&home, "session_start:1:0", &client);
    ours_is_trusted(&home, "post_tool_use:0:0", &client);
    foreign_is_trusted(&home, &foreign.current_hash);
    pair.end(Member::Nexus);
}

#[test]
fn removing_a_hook_takes_ours_out_and_leaves_the_foreign_hook_and_the_others_trusted() {
    let Installed { pair, home, client } = Installed::made();
    let foreign_hash = home.hook("session_start:0:0").current_hash;
    let removed = home.key("session_start:1:0");
    assert!(
        home.trusted_hash(&removed).is_some(),
        "our SessionStart is trusted before it is removed"
    );
    pair.set(meta::Set::RemoveHook(meta::HookName::SessionStart));
    assert_eq!(
        pair.installations(),
        installation_of(&home, meta::Installation::Installed)
    );
    assert_eq!(
        home.trusted_hash(&removed),
        None,
        "our SessionStart's key leaves config.toml"
    );
    assert!(
        home.listed()
            .iter()
            .all(|hook| !(hook.command == client && hook.key.contains(":session_start:"))),
        "no SessionStart of ours is listed"
    );
    foreign_is_trusted(&home, &foreign_hash);
    ours_is_trusted(&home, "post_tool_use:0:0", &client);
    pair.end(Member::Nexus);
}

#[test]
fn a_new_hook_client_replaces_ours_under_the_same_key_and_is_trusted() {
    let Installed { pair, home, client } = Installed::made();
    let foreign_hash = home.hook("session_start:0:0").current_hash;
    let before = home.hook("post_tool_use:0:0");
    assert_eq!(before.command, client);
    let other = pair.scratch.text("other/codex-harness-hook");
    pair.set(meta::Set::HookClient(meta::HookClient(other.clone())));
    assert_eq!(
        pair.installations(),
        installation_of(&home, meta::Installation::Installed)
    );
    let after = home.hook("post_tool_use:0:0");
    assert_eq!(after.key, before.key, "the same key");
    assert_eq!(
        after.command, other,
        "post_tool_use:0:0 runs the new command"
    );
    assert_ne!(after.current_hash, before.current_hash);
    ours_is_trusted(&home, "post_tool_use:0:0", &other);
    ours_is_trusted(&home, "session_start:1:0", &other);
    assert!(
        !home.hooks_json_value().to_string().contains(&client),
        "the old client is nowhere in hooks.json"
    );
    foreign_is_trusted(&home, &foreign_hash);
    pair.end(Member::Nexus);
}

#[test]
fn a_codex_executable_that_is_not_there_leaves_the_merge_untrusted() {
    let pair = Pair::started();
    pair.configured();
    let home = CodexHome::made(&pair.scratch, "codex-home");
    let client = Pair::executable("codex-harness-hook")
        .to_string_lossy()
        .into_owned();
    let missing = pair.scratch.text("no-codex/bin/codex");
    for set in hook_settings(
        &[meta::HookName::SessionStart, meta::HookName::PostToolUse],
        &client,
        &missing,
        &[&home],
    ) {
        pair.set(set);
    }
    let installations = pair.installations();
    let [
        meta::HomeInstallation {
            file_path,
            installation: meta::Installation::Untrusted(diagnostic),
        },
    ] = installations.as_slice()
    else {
        panic!("the home is installed untrusted: {installations:?}");
    };
    assert_eq!(*file_path, home.file_path());
    assert!(!diagnostic.0.is_empty(), "the installation says why");
    let ours = |event: &str| {
        home.hooks_json_value()["hooks"][event]
            .as_array()
            .unwrap_or_else(|| panic!("hooks.json holds {event}"))
            .iter()
            .flat_map(|group| {
                group["hooks"]
                    .as_array()
                    .expect("a group's handlers")
                    .clone()
            })
            .map(|handler| handler["command"].as_str().expect("a command").to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ours("SessionStart"),
        vec![client.clone()],
        "the merge is kept"
    );
    assert_eq!(ours("PostToolUse"), vec![client]);
    assert_eq!(
        home.trusted_hash(&home.key("session_start:0:0")),
        None,
        "nothing is trusted"
    );
    pair.end(Member::Nexus);
}

#[test]
fn a_hooks_json_that_is_not_json_is_left_unmerged_and_unchanged() {
    let pair = Pair::started();
    pair.configured();
    let home = CodexHome::made(&pair.scratch, "codex-home");
    let original = b"{ \"hooks\": this is not JSON\n\xff".to_vec();
    fs::write(home.hooks_json(), &original).expect("the broken hooks.json");
    let client = Pair::executable("codex-harness-hook")
        .to_string_lossy()
        .into_owned();
    for set in hook_settings(
        &[meta::HookName::SessionStart, meta::HookName::PostToolUse],
        &client,
        &codex_executable(),
        &[&home],
    ) {
        pair.set(set);
    }
    let installations = pair.installations();
    let [
        meta::HomeInstallation {
            file_path,
            installation: meta::Installation::Unmerged(diagnostic),
        },
    ] = installations.as_slice()
    else {
        panic!("the home is unmerged: {installations:?}");
    };
    assert_eq!(*file_path, home.file_path());
    assert!(!diagnostic.0.is_empty(), "the installation says why");
    assert_eq!(
        fs::read(home.hooks_json()).expect("hooks.json is still there"),
        original,
        "hooks.json is byte for byte unchanged"
    );
    assert!(
        !home.path.join("hooks.json.next").exists(),
        "no staged file is left"
    );
    pair.end(Member::Nexus);
}

#[test]
fn ours_placed_before_a_trusted_foreign_handler_is_left_in_place_when_it_is_removed() {
    let pair = Pair::started();
    pair.configured();
    let home = CodexHome::made(&pair.scratch, "codex-home");
    let client = Pair::executable("codex-harness-hook")
        .to_string_lossy()
        .into_owned();
    // One group holding ours first and the foreign handler after it.
    let mixed = json!({ "hooks": { "SessionStart": [
        { "hooks": [
            { "type": "command", "command": client },
            { "type": "command", "command": FOREIGN },
        ] }
    ] } });
    fs::write(home.hooks_json(), mixed.to_string()).expect("the mixed hooks.json");
    home.trust_all();
    let foreign = home.hook("session_start:0:1");
    assert_eq!(
        (foreign.command.as_str(), foreign.trust_status.as_str()),
        (FOREIGN, "trusted"),
        "the foreign handler is trusted before the Nexus installs"
    );
    for set in hook_settings(
        &[meta::HookName::SessionStart],
        &client,
        &codex_executable(),
        &[&home],
    ) {
        pair.set(set);
    }
    assert_eq!(
        pair.installations(),
        installation_of(&home, meta::Installation::Installed)
    );
    ours_is_trusted(&home, "session_start:0:0", &client);
    let before = fs::read(home.hooks_json()).expect("hooks.json is there");
    pair.set(meta::Set::RemoveHook(meta::HookName::SessionStart));
    let installations = pair.installations();
    let [
        meta::HomeInstallation {
            file_path,
            installation: meta::Installation::Unmerged(diagnostic),
        },
    ] = installations.as_slice()
    else {
        panic!("the home is unmerged: {installations:?}");
    };
    assert_eq!(*file_path, home.file_path());
    assert!(
        diagnostic.0.contains("SessionStart") && diagnostic.0.contains("group 0"),
        "the installation names the event and the group: {diagnostic:?}"
    );
    assert_eq!(
        fs::read(home.hooks_json()).expect("hooks.json is still there"),
        before,
        "hooks.json is byte for byte unchanged"
    );
    foreign_is_trusted_at(&home, "session_start:0:1", &foreign.current_hash);
    pair.end(Member::Nexus);
}

#[test]
fn the_meta_text_refuses_an_unknown_hook_before_setting_it() {
    let pair = Pair::started();
    pair.configured();
    let home = CodexHome::made(&pair.scratch, "codex-home");
    let client = Pair::executable("codex-harness-hook")
        .to_string_lossy()
        .into_owned();
    let refused = Command::new(Pair::executable("codex-harness-meta"))
        .arg("Configure.Hooks.[ SessionStart AuditUnknownEvent ]")
        .envs(pair.scratch.environment())
        .output()
        .expect("the meta CLI ran");
    assert!(!refused.status.success());
    let answer = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(answer.contains("Unreadable"), "typed refusal: {answer}");
    assert!(pair.readout().hook_configuration.hooks.0.is_empty());
    for set in hook_settings(
        &[meta::HookName::SessionStart],
        &client,
        &codex_executable(),
        &[&home],
    ) {
        pair.set(set);
    }
    let installations = pair.installations();
    assert_eq!(
        installations,
        vec![meta::HomeInstallation {
            file_path: home.file_path(),
            installation: meta::Installation::Installed,
        }]
    );
    ours_is_trusted(&home, "session_start:0:0", &client);
    pair.end(Member::Nexus);
}

#[test]
fn the_meta_text_refuses_a_hook_name_in_the_wrong_case_before_setting_it() {
    let pair = Pair::started();
    pair.configured();
    let home = CodexHome::made(&pair.scratch, "codex-home");
    let client = Pair::executable("codex-harness-hook")
        .to_string_lossy()
        .into_owned();
    let refused = Command::new(Pair::executable("codex-harness-meta"))
        .arg("Configure.Hooks.[ SessionStart sessionStart ]")
        .envs(pair.scratch.environment())
        .output()
        .expect("the meta CLI ran");
    assert!(!refused.status.success());
    let answer = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(answer.contains("Unreadable"), "typed refusal: {answer}");
    assert!(pair.readout().hook_configuration.hooks.0.is_empty());
    for set in hook_settings(
        &[meta::HookName::SessionStart],
        &client,
        &codex_executable(),
        &[&home],
    ) {
        pair.set(set);
    }
    let installations = pair.installations();
    assert_eq!(
        installations,
        vec![meta::HomeInstallation {
            file_path: home.file_path(),
            installation: meta::Installation::Installed,
        }]
    );
    let events = home.hooks_json_value();
    assert!(
        events["hooks"].get("SessionStart").is_some()
            && events["hooks"].get("sessionStart").is_none(),
        "only the typed name is written to hooks.json: {events}"
    );
    assert_eq!(
        home.listed()
            .iter()
            .filter(|hook| hook.command == client)
            .count(),
        1,
        "Codex lists ours once, under the spelling it reads"
    );
    ours_is_trusted(&home, "session_start:0:0", &client);
    pair.end(Member::Nexus);
}

#[test]
fn a_removal_while_the_codex_executable_is_missing_is_untrusted_and_a_retry_clears_the_old_trust() {
    let Installed { pair, home, client } = Installed::made();
    let foreign_hash = home.hook("session_start:0:0").current_hash;
    let removed = home.key("session_start:1:0");
    assert!(
        home.trusted_hash(&removed).is_some(),
        "our SessionStart is trusted before it is removed"
    );
    let missing = pair.scratch.text("no-codex/bin/codex");
    pair.set(meta::Set::CodexExecutable(meta::CodexExecutable(missing)));
    pair.set(meta::Set::RemoveHook(meta::HookName::SessionStart));
    let installations = pair.installations();
    let [
        meta::HomeInstallation {
            file_path,
            installation: meta::Installation::Untrusted(diagnostic),
        },
    ] = installations.as_slice()
    else {
        panic!("the home is installed untrusted: {installations:?}");
    };
    assert_eq!(*file_path, home.file_path());
    assert!(!diagnostic.0.is_empty(), "the installation says why");
    assert!(
        home.trusted_hash(&removed).is_some(),
        "the removed hook's trust stays while Codex cannot be asked"
    );
    pair.set(meta::Set::CodexExecutable(meta::CodexExecutable(
        codex_executable(),
    )));
    assert_eq!(
        pair.installations(),
        installation_of(&home, meta::Installation::Installed)
    );
    assert_eq!(
        home.trusted_hash(&removed),
        None,
        "our SessionStart's old key leaves config.toml on the retry"
    );
    foreign_is_trusted(&home, &foreign_hash);
    ours_is_trusted(&home, "post_tool_use:0:0", &client);
    pair.end(Member::Nexus);
}

#[test]
fn a_home_dropped_after_another_was_broken_loses_its_hooks_and_trust_when_the_other_is_fixed() {
    let pair = Pair::started();
    pair.configured();
    let first = CodexHome::made(&pair.scratch, "codex-home-a");
    let second = CodexHome::made(&pair.scratch, "codex-home-b");
    fs::write(second.hooks_json(), "{").expect("the broken hooks.json");
    let client = Pair::executable("codex-harness-hook")
        .to_string_lossy()
        .into_owned();
    for set in hook_settings(
        &[meta::HookName::SessionStart],
        &client,
        &codex_executable(),
        &[&first, &second],
    ) {
        pair.set(set);
    }
    let installations = pair.installations();
    let [
        meta::HomeInstallation {
            file_path: first_path,
            installation: meta::Installation::Installed,
        },
        meta::HomeInstallation {
            file_path: second_path,
            installation: meta::Installation::Unmerged(_),
        },
    ] = installations.as_slice()
    else {
        panic!("the first home is installed and the second unmerged: {installations:?}");
    };
    assert_eq!(
        (first_path, second_path),
        (&first.file_path(), &second.file_path())
    );
    let key = first.key("session_start:0:0");
    ours_is_trusted(&first, "session_start:0:0", &client);

    fs::write(second.hooks_json(), "{}").expect("the mended hooks.json");
    pair.set(meta::Set::CodexHomes(meta::CodexHomes(vec![
        second.file_path(),
    ])));
    assert_eq!(
        pair.installations(),
        vec![
            meta::HomeInstallation {
                file_path: second.file_path(),
                installation: meta::Installation::Installed,
            },
            meta::HomeInstallation {
                file_path: first.file_path(),
                installation: meta::Installation::Installed,
            },
        ],
        "the wanted home, then the home dropped"
    );
    ours_is_trusted(&second, "session_start:0:0", &client);
    assert!(
        !first.hooks_json_value().to_string().contains(&client),
        "the dropped home's hooks.json holds no hook of ours"
    );
    assert_eq!(
        first.trusted_hash(&key),
        None,
        "the dropped home's trust is gone from config.toml"
    );
    assert!(
        first.listed().is_empty(),
        "Codex lists no hook in the dropped home"
    );
    pair.end(Member::Nexus);
}
