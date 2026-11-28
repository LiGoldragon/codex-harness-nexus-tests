//! The Codex Harness Nexus 0.5.0 process line, as packaged: the daemon and
//! its translator start in a short scratch place with no hook, no Report and
//! clean state; the meta CLI configures the rollout root alone; a rollout is
//! written under it at Codex's nested sessions path; the subscription text
//! CLI on `codex-harness-subscription.sock` prints the turn's start as
//! PromptSubmitted Flowing.Working and its end as TurnEnded Flowing.Rested,
//! and a reconnect prints Subscribed with the session Rested.
//!
//! The package is the one `CODEX_HARNESS_PROCESS_LINE` names; its `bin`
//! holds every executable run here. Every wait has a deadline, and every
//! process started is killed and reaped however the test ends.

use std::fs;
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

/// The variable naming the package the process line is started from.
const PACKAGE: &str = "CODEX_HARNESS_PROCESS_LINE";
/// The longest any one event is waited for.
const DEADLINE: Duration = Duration::from_secs(60);
/// How often a path's appearance or a process's end is looked for.
const POLL: Duration = Duration::from_millis(20);

const SESSION: &str = "019ac9d1-3e4f-7a21-9b6c-5d8e7f9a0b1c";
const FLOW: &str = "e7f9a0";

/// The scratch place, its processes, and the subscriptions read from them.
struct Line {
    directory: tempfile::TempDir,
    processes: Vec<(&'static str, Child)>,
}

/// The subscription text CLI's answers, one whole datom at a time, its
/// whitespace made single spaces.
struct Answers {
    receiver: Receiver<String>,
}

trait Lining: Sized {
    fn made() -> Self;
    fn path(&self, relative: &str) -> PathBuf;
    fn executable(name: &str) -> PathBuf;
    fn command(&self, name: &str) -> Command;
    fn place(&self) -> String;
    fn spawned(&mut self, name: &'static str, command: Command) -> usize;
    fn started(&mut self);
    fn meta(&self, datom: &str) -> String;
    fn subscribed(&mut self, name: &'static str) -> (usize, Answers);
    fn stopped(&mut self, index: usize);
    fn alive(&mut self, name: &str) -> bool;
}

impl Lining for Line {
    fn made() -> Self {
        // Short: the place's sockets must fit a Unix socket address.
        let directory = tempfile::Builder::new()
            .prefix("pl")
            .tempdir()
            .expect("scratch directory");
        let line = Self {
            directory,
            processes: Vec::new(),
        };
        for part in ["run", "state", "config/nexus", "home/.codex", "sessions"] {
            fs::create_dir_all(line.path(part)).expect("scratch subdirectory");
        }
        fs::write(
            line.path("config/nexus/codex-harness-nexus.datom"),
            "{ main }",
        )
        .expect("the CLIs' configuration names the scratch place");
        line
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.directory.path().join(relative)
    }

    fn executable(name: &str) -> PathBuf {
        let package = std::env::var_os(PACKAGE)
            .unwrap_or_else(|| panic!("{PACKAGE} names the Codex Harness Nexus package"));
        Path::new(&package).join("bin").join(name)
    }

    fn command(&self, name: &str) -> Command {
        let mut command = Command::new(Self::executable(name));
        command
            .env_clear()
            .env("HOME", self.path("home"))
            .env("CODEX_HOME", self.path("home/.codex"))
            .env("XDG_CONFIG_HOME", self.path("config"))
            .env("XDG_RUNTIME_DIR", self.path("run"))
            .env("XDG_STATE_HOME", self.path("state"))
            .stdin(Stdio::null());
        command
    }

    fn place(&self) -> String {
        format!(
            "{{ main {} {} }}",
            self.path("run/nexus/main").display(),
            self.path("state/nexus/main").display()
        )
    }

    fn spawned(&mut self, name: &'static str, mut command: Command) -> usize {
        let child = command
            .spawn()
            .unwrap_or_else(|error| panic!("{name} starts: {error}"));
        self.processes.push((name, child));
        self.processes.len() - 1
    }

    fn started(&mut self) {
        let runtime = self.path("run/nexus/main");
        let mut nexus = self.command("codex-harness-nexus");
        nexus.arg(self.place()).stdout(Stdio::null());
        self.spawned("nexus", nexus);
        for socket in ["codex-harness-subscription.sock", "codex-harness-meta.sock"] {
            appeared(&runtime.join(socket));
        }
        let mut translator = self.command("codex-harness-translator");
        translator.arg(self.place()).stdout(Stdio::null());
        self.spawned("translator", translator);
        for socket in [
            "codex-harness-subscription-translator.sock",
            "codex-harness-meta-translator.sock",
        ] {
            appeared(&runtime.join(socket));
        }
    }

    fn meta(&self, datom: &str) -> String {
        let mut child = self
            .command("codex-harness-meta")
            .arg(datom)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the meta CLI runs");
        let start = Instant::now();
        while child.try_wait().expect("the meta CLI is waited").is_none() {
            if start.elapsed() > DEADLINE {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{datom} is answered");
            }
            std::thread::sleep(POLL);
        }
        let output = child.wait_with_output().expect("the meta CLI's output");
        assert!(
            output.status.success(),
            "{datom} is answered: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    fn subscribed(&mut self, name: &'static str) -> (usize, Answers) {
        let mut command = self.command("codex-harness-subscription");
        command.arg("Subscribe").stdout(Stdio::piped());
        let index = self.spawned(name, command);
        let stdout = self.processes[index]
            .1
            .stdout
            .take()
            .expect("the subscription's output");
        let (sender, receiver) = channel();
        // A datom may span lines: they are gathered until its brackets close.
        std::thread::spawn(move || {
            let mut datom = String::new();
            let mut depth = 0i64;
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                depth += line
                    .chars()
                    .map(|character| match character {
                        '{' | '[' => 1,
                        '}' | ']' => -1,
                        _ => 0,
                    })
                    .sum::<i64>();
                datom.push(' ');
                datom.push_str(&line);
                if depth <= 0 {
                    let whole = datom.split_whitespace().collect::<Vec<_>>().join(" ");
                    datom.clear();
                    depth = 0;
                    if sender.send(whole).is_err() {
                        return;
                    }
                }
            }
        });
        (index, Answers { receiver })
    }

    fn stopped(&mut self, index: usize) {
        let (_, child) = &mut self.processes[index];
        let _ = child.kill();
        child.wait().expect("the process is reaped");
    }

    fn alive(&mut self, name: &str) -> bool {
        self.processes
            .iter_mut()
            .find(|(held, _)| *held == name)
            .is_some_and(|(_, child)| {
                child
                    .try_wait()
                    .expect("the process is looked at")
                    .is_none()
            })
    }
}

impl Drop for Line {
    fn drop(&mut self) {
        for (_, child) in self.processes.iter_mut().rev() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn appeared(path: &Path) {
    let start = Instant::now();
    while !path.exists() {
        assert!(start.elapsed() < DEADLINE, "{} appears", path.display());
        std::thread::sleep(POLL);
    }
}

trait Answering {
    fn next(&self, what: &str) -> String;
    /// The answers naming the flow, up to and with the one `done` holds of.
    fn until(&self, what: &str, done: impl Fn(&str) -> bool) -> Vec<String>;
}

impl Answering for Answers {
    fn next(&self, what: &str) -> String {
        self.receiver
            .recv_timeout(DEADLINE)
            .unwrap_or_else(|error| panic!("{what}: {error:?}"))
    }

    fn until(&self, what: &str, done: impl Fn(&str) -> bool) -> Vec<String> {
        let deadline = Instant::now() + DEADLINE;
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let answer = self
                .receiver
                .recv_timeout(left)
                .unwrap_or_else(|error| panic!("{what}: {error:?}; seen {seen:?}"));
            assert!(answer.starts_with("Changed"), "{what}: {answer}");
            if !named(&answer) {
                continue;
            }
            let finished = done(&answer);
            seen.push(answer);
            if finished {
                return seen;
            }
        }
    }
}

/// Whether the answer names the flow as a whole token: the raw session id,
/// which holds the flow id inside one of its parts, never does.
fn named(answer: &str) -> bool {
    answer
        .split(|character: char| !character.is_ascii_alphanumeric())
        .any(|token| token == FLOW)
}

fn row(file: &mut fs::File, line: &str) {
    file.write_all(line.as_bytes()).expect("a rollout row");
    file.write_all(b"\n").expect("a rollout row's end");
    file.flush().expect("the rollout row is written");
}

#[test]
fn a_rollout_under_the_configured_root_is_told_working_then_rested() {
    let mut line = Line::made();
    let state = line.path("state");
    assert!(
        fs::read_dir(&state)
            .expect("the state directory")
            .next()
            .is_none(),
        "the state starts clean"
    );
    line.started();

    let sessions = line.path("sessions");
    let configured = line.meta(&format!("Configure.RolloutRoot.{}", sessions.display()));
    assert!(configured.starts_with("Configured"), "{configured}");

    let (subscriber, answers) = line.subscribed("subscriber");
    let first = answers.next("Subscribed");
    assert!(
        first.starts_with("Subscribed") && !first.contains(FLOW),
        "{first}"
    );

    // Codex's own layout: sessions/YYYY/MM/DD/rollout-<moment>-<session>.jsonl.
    let day = sessions.join("2026/11/28");
    fs::create_dir_all(&day).expect("the day's directory");
    let mut rollout = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(day.join(format!("rollout-2026-11-28T10-55-00-{SESSION}.jsonl")))
        .expect("the rollout");
    let cwd = line.path("home").display().to_string();
    row(
        &mut rollout,
        &format!(
            r#"{{"timestamp":"2026-11-28T10:55:00.120Z","type":"session_meta","payload":{{"id":"{SESSION}","timestamp":"2026-11-28T10:55:00.100Z","cwd":"{cwd}","originator":"codex_cli_rs","cli_version":"0.169.0","instructions":null,"source":"cli","model_provider":"openai","git":null}}}}"#
        ),
    );
    row(
        &mut rollout,
        r#"{"timestamp":"2026-11-28T10:55:04.020Z","type":"event_msg","payload":{"type":"task_started","turn_id":"1","model_context_window":272000}}"#,
    );
    let working = answers.until("PromptSubmitted Flowing.Working", |answer| {
        answer.contains("PromptSubmitted") && answer.contains("Flowing.Working")
    });
    assert!(
        working.iter().all(|answer| !answer.contains("Rested")),
        "{working:?}"
    );

    row(
        &mut rollout,
        r#"{"timestamp":"2026-11-28T10:55:06.520Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"1"}}"#,
    );
    let rested = answers.until("TurnEnded Flowing.Rested", |answer| {
        answer.contains("TurnEnded") && answer.contains("Flowing.Rested")
    });
    assert!(
        rested[..rested.len() - 1]
            .iter()
            .all(|answer| !answer.contains("TurnEnded") && !answer.contains("Rested")),
        "{rested:?}"
    );

    line.stopped(subscriber);
    let (_, again) = line.subscribed("resubscriber");
    let resubscribed = again.next("Subscribed again");
    assert!(
        resubscribed.starts_with("Subscribed")
            && named(&resubscribed)
            && resubscribed.contains("Flowing.Rested"),
        "{resubscribed}"
    );

    assert!(line.alive("nexus"), "the daemon still runs");
    assert!(line.alive("translator"), "the translator still runs");
}
