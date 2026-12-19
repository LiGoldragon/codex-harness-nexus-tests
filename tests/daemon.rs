//! The Codex Harness Nexus's bodies, through the public surface of
//! `codex-harness-nexus`: the Matrix answering the public and the meta signal
//! over an emitter that answers from a script and keeps what it was asked.
//! What the Nexus holds is read as it tells it, through its own Signal (a
//! Subscribe opens on every session as it is, a List asks Codex) and its
//! Matrix file; what its loops do is read in the Follows they emit. Each
//! scenario keeps its Matrix file in a sandbox of its own.

use capsule::signal::{
    Directory, Latest, Latests, Milliseconds, Model, ModelId, QuintupleEffort, SextupleEffort,
};
use codex_harness::emission::{
    Emission, Ending_Data, Follow, Following_Data, Following_Data_Followed_Data, Interrupting_Data,
    Listing_Data, LoadedList, Metering_Data, Outcome, RateLimitsRead, Redeeming_Data, ResetConsume,
    Resuming_Data, Sending_Data, Starting_Data, Stopping_Data, ThreadArchive, ThreadResume,
    ThreadStart, ThreadUnload, TurnStart,
};
use codex_harness::matrix::{Configuration, Kept};
use codex_harness::meta::Set;
use codex_harness::signal::{
    Adopt_Data, Answerable, Credits, Failed_Data, Input, Observed, Output, Presence, Quota,
    Send_Data, Server, Socket, Start_Data,
};
use codex_harness_nexus::{Codex, Emitter, ObservedSessions, Told};
use codex_harness_nexus_tests::Sandbox;
use codex_harness_nexus_wire::matrix_file::{Matrix, MatrixFile};
use codex_harness_nexus_wire::ValidAdmission;
use futures_util::stream::StreamExt;
use harness::{Event, Flow, Offset, SessionId, State, Tokens, Transcripts};
use loom::{Aspect, Domain, Faculty, ThreadName};
use nexus_serving::{PublicServing, Reply, Unobserved};
use signal::Following;
use std::collections::VecDeque;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// An emitter that answers from a script and keeps what it was asked. A
/// Follow is answered when the test sends its answer, and a Follow whose
/// sender is gone is unobserved. Every other emission is answered by the
/// first answer scripted that is of its kind, or that tells it unobserved;
/// one of the kind the gate holds is answered once the gate opens. What was
/// answered is kept in the order it was answered, which is the order Codex
/// did it in.
struct Scripted {
    asked: Mutex<Vec<Emission>>,
    answered: Mutex<Vec<Emission>>,
    answers: Mutex<VecDeque<Result<Outcome, Unobserved>>>,
    follows: Mutex<Receiver<Result<Following_Data, Unobserved>>>,
    gate: Mutex<Option<Gate>>,
}

/// What holds the answer of one emission of a kind until the test opens it:
/// the emission is asked, and waits.
struct Gate {
    holds: fn(&Emission) -> bool,
    open: Receiver<()>,
}

/// Whether an answer scripted is one an emission can be answered with: of
/// its kind, or no outcome at all.
fn answers(answer: &Result<Outcome, Unobserved>, emission: &Emission) -> bool {
    matches!(
        (emission, answer),
        (_, Err(_))
            | (Emission::ThreadStart(_), Ok(Outcome::Starting(_)))
            | (Emission::ThreadUnload(_), Ok(Outcome::Stopping(_)))
            | (Emission::ThreadResume(_), Ok(Outcome::Resuming(_)))
            | (Emission::ThreadArchive(_), Ok(Outcome::Ending(_)))
            | (Emission::LoadedList(_), Ok(Outcome::Listing(_)))
            | (Emission::TurnStart(_), Ok(Outcome::Sending(_)))
            | (Emission::TurnInterrupt(_), Ok(Outcome::Interrupting(_)))
            | (Emission::RateLimitsRead(_), Ok(Outcome::Metering(_)))
            | (Emission::ResetConsume(_), Ok(Outcome::Redeeming(_)))
    )
}

/// The script, handed to the Nexus as its emitter.
struct ScriptedEmitter(Arc<Scripted>);

impl Emitter for ScriptedEmitter {
    fn emit(&self, emission: Emission) -> Result<Outcome, Unobserved> {
        let script = &self.0;
        script.asked.lock().unwrap().push(emission.clone());
        if let Emission::Follow(_) = emission {
            let follows = script.follows.lock().unwrap();
            return match follows.recv() {
                Ok(followed) => followed.map(Outcome::Following),
                Err(_) => Err(Unobserved::Unanswered),
            };
        }
        let gate = {
            let mut gate = script.gate.lock().unwrap();
            match gate.as_ref() {
                Some(held) if (held.holds)(&emission) => gate.take(),
                _ => None,
            }
        };
        if let Some(gate) = gate {
            let _ = gate.open.recv();
        }
        let mut answers_left = script.answers.lock().unwrap();
        let index = answers_left
            .iter()
            .position(|answer| answers(answer, &emission))
            .expect("an answer was scripted for each emission");
        script.answered.lock().unwrap().push(emission);
        answers_left.remove(index).unwrap()
    }
}

impl Scripted {
    /// The next emission `holds` takes is answered once the sender returned
    /// is sent to, or dropped.
    fn hold(&self, holds: fn(&Emission) -> bool) -> Sender<()> {
        let (opens, open) = channel();
        *self.gate.lock().unwrap() = Some(Gate { holds, open });
        opens
    }
}

/// What answers the Follows the Nexus emits, each in turn: its events, Quiet,
/// or no outcome at all.
struct Followed(Sender<Result<Following_Data, Unobserved>>);

impl Followed {
    fn send(
        &self,
        followed: Following_Data,
    ) -> Result<(), std::sync::mpsc::SendError<Result<Following_Data, Unobserved>>> {
        self.0.send(Ok(followed))
    }

    /// The next Follow ends with no outcome, as the one given.
    fn unobserved(&self, unobserved: Unobserved) {
        self.0.send(Err(unobserved)).unwrap();
    }
}

impl Scripted {
    /// What was asked, but the Follows.
    fn asked(&self) -> Vec<Emission> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|emission| !matches!(emission, Emission::Follow(_)))
            .cloned()
            .collect()
    }

    fn follows(&self) -> Vec<Follow> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter_map(|emission| match emission {
                Emission::Follow(follow) => Some(follow.clone()),
                _ => None,
            })
            .collect()
    }
}

type Nexus = Codex<ScriptedEmitter>;

/// One scenario's Nexus over its script, its Matrix file in the scenario's
/// sandbox.
struct Fixture {
    codex: Nexus,
    scripted: Arc<Scripted>,
    followed: Followed,
    sandbox: Sandbox,
}

fn admission() -> ValidAdmission {
    ValidAdmission {
        deadline: Duration::from_secs(1),
        frame_capacity: 1 << 20,
        retry_delay: Duration::from_millis(5),
    }
}

/// How long a call to Codex may take, and a Follow wait, as the tests
/// configure them.
const TIME: Milliseconds = Milliseconds(60_000);

fn socket(path: &str) -> Socket {
    Socket(path.into())
}

fn server(path: &str) -> Server {
    Server {
        socket: socket(path),
        milliseconds: TIME,
    }
}

fn thread_name() -> ThreadName {
    ThreadName {
        domain: Domain("Test".into()),
        aspect: Aspect::Somatic(Faculty("Code".into())),
    }
}

fn astra() -> Model {
    Model::Astra(SextupleEffort::Medium)
}

fn latest(model: &Model, id: &str) -> Latest {
    Latest {
        model: model.clone(),
        model_id: ModelId(id.into()),
    }
}

/// Every variant of Model, each at its lowest effort.
fn every_model() -> Vec<Model> {
    vec![
        Model::Fable(QuintupleEffort::Low),
        Model::Opus(QuintupleEffort::Low),
        Model::Sonnet(QuintupleEffort::Low),
        Model::Haiku(QuintupleEffort::Low),
        Model::Astra(SextupleEffort::Low),
        Model::Sol(SextupleEffort::Low),
        Model::Luna(QuintupleEffort::Low),
        Model::Terra(SextupleEffort::Low),
    ]
}

fn configuration() -> Configuration {
    Configuration {
        server: server("/run/codex.sock"),
        transcripts: Transcripts("/sessions".into()),
        latests: Latests(
            every_model()
                .iter()
                .map(|model| latest(model, &format!("{model:?}-id")))
                .collect(),
        ),
        milliseconds: TIME,
    }
}

/// A configuration that holds no Latest for Luna.
fn configuration_without_luna() -> Configuration {
    let mut configuration = configuration();
    configuration
        .latests
        .0
        .retain(|held| !matches!(held.model, Model::Luna(_)));
    configuration
}

fn fixture(label: &str, answers: Vec<Result<Outcome, Unobserved>>) -> Fixture {
    fixture_of(label, answers, configuration())
}

fn fixture_of(
    label: &str,
    answers: Vec<Result<Outcome, Unobserved>>,
    configuration: Configuration,
) -> Fixture {
    fixture_from(label, answers, Matrix::of(configuration))
}

/// A Nexus started from the Matrix given, as from its file.
fn fixture_from(label: &str, answers: Vec<Result<Outcome, Unobserved>>, matrix: Matrix) -> Fixture {
    let sandbox = Sandbox::new(&format!("daemon-{label}"));
    let (followed, follows) = channel();
    let scripted = Arc::new(Scripted {
        asked: Mutex::new(Vec::new()),
        answered: Mutex::new(Vec::new()),
        answers: Mutex::new(answers.into()),
        follows: Mutex::new(follows),
        gate: Mutex::new(None),
    });
    let codex = Codex::new(
        matrix,
        MatrixFile::in_state(sandbox.path()),
        ScriptedEmitter(Arc::clone(&scripted)),
        admission(),
    );
    Fixture {
        codex,
        scripted,
        followed: Followed(followed),
        sandbox,
    }
}

fn started(id: &str) -> Result<Outcome, Unobserved> {
    Ok(Outcome::Starting(Starting_Data::Started(SessionId(
        id.into(),
    ))))
}

fn stopped() -> Result<Outcome, Unobserved> {
    Ok(Outcome::Stopping(Stopping_Data::Stopped))
}

fn resumed() -> Result<Outcome, Unobserved> {
    Ok(Outcome::Resuming(Resuming_Data::Resumed))
}

fn session(id: &str) -> SessionId {
    SessionId(id.into())
}

fn start() -> Start_Data {
    Start_Data {
        thread_name: thread_name(),
        model: astra(),
        directory: Directory("/work".into()),
    }
}

fn events(events: Vec<Event>, offset: i64) -> Following_Data {
    Following_Data::Followed(Following_Data_Followed_Data {
        event_vector: events,
        offset: Offset(offset),
    })
}

/// Waits until what the loops do on their own threads has been done.
fn eventually(what: &str, condition: impl Fn() -> bool) {
    for _ in 0..400 {
        if condition() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("it never came to pass: {what}");
}

/// Every session kept, as the Nexus tells it through its own Signal: what a
/// Subscribe opens on.
fn observed(codex: &Nexus) -> Vec<Observed> {
    match Input::Subscribe.answer(codex) {
        Output::Subscribed(sessions) => sessions,
        other => panic!("a subscription: {other:?}"),
    }
}

/// The Matrix as the Nexus last kept it in its file.
fn written(fixture: &Fixture) -> Matrix {
    MatrixFile::in_state(fixture.sandbox.path())
        .read()
        .expect("the Matrix file")
}

/// Waits a while, then says whether the Nexus emitted no more Follows than
/// `count`: a loop that ended emits none.
fn follows_stay(fixture: &Fixture, count: usize) -> bool {
    std::thread::sleep(Duration::from_millis(50));
    fixture.scripted.follows().len() == count
}

/// What Codex answers a `LoadedList` with: the sessions loaded on it.
fn loaded(ids: &[&str]) -> Result<Outcome, Unobserved> {
    Ok(Outcome::Listing(Listing_Data::Loaded(
        ids.iter().map(|id| session(id)).collect(),
    )))
}

fn state_of(fixture: &Fixture, id: &str) -> Option<State> {
    observed(&fixture.codex)
        .into_iter()
        .find(|observed| observed.session_id == session(id))
        .map(|observed| observed.state)
}

/// A session kept up, its Follow outstanding: a Start answered.
fn started_fixture(label: &str, mut answers: Vec<Result<Outcome, Unobserved>>) -> Fixture {
    answers.insert(0, started("s1"));
    let fixture = fixture(label, answers);
    assert_eq!(
        Input::Start(start()).answer(&fixture.codex),
        Output::Started(session("s1"))
    );
    eventually("the first Follow", || fixture.scripted.follows().len() == 1);
    fixture
}

#[test]
fn start_emits_the_thread_then_follows_from_the_start_and_keeps_the_session() {
    let fixture = started_fixture("start", vec![]);
    assert_eq!(
        fixture.scripted.asked(),
        vec![Emission::ThreadStart(ThreadStart {
            server: server("/run/codex.sock"),
            directory: Directory("/work".into()),
            model: astra(),
            model_id: ModelId("Astra(Low)-id".into()),
        })]
    );
    // The id of the model's Latest, whatever the effort the model carries.
    assert_eq!(
        fixture.scripted.follows(),
        vec![Follow {
            transcripts: Transcripts("/sessions".into()),
            session_id: session("s1"),
            offset: Offset(0),
            milliseconds: TIME,
        }]
    );
    assert_eq!(
        observed(&fixture.codex),
        vec![Observed {
            session_id: session("s1"),
            thread_name: thread_name(),
            model: astra(),
            state: State::Dry,
            tokens: Tokens(0),
            presence: Presence::Up,
        }]
    );
    // The Matrix is kept whole where it lives, before the answer.
    let kept = written(&fixture);
    assert_eq!(
        kept.sessions
            .0
            .iter()
            .map(|kept| kept.observed.clone())
            .collect::<Vec<_>>(),
        observed(&fixture.codex)
    );
    assert_eq!(kept.sessions.0[0].socket, socket("/run/codex.sock"));
    assert_eq!(kept.sessions.0[0].directory, Directory("/work".into()));
}

#[test]
fn a_start_of_a_model_with_no_latest_is_unlaunchable_and_makes_no_emission() {
    let fixture = fixture_of("unlaunchable-start", vec![], configuration_without_luna());
    assert_eq!(
        Input::Start(Start_Data {
            model: Model::Luna(QuintupleEffort::Medium),
            ..start()
        })
        .answer(&fixture.codex),
        Output::Unlaunchable
    );
    assert!(fixture.scripted.asked().is_empty());
    assert!(fixture.scripted.follows().is_empty());
    assert!(observed(&fixture.codex).is_empty());
    // The other models are launched all the same.
    let other = fixture_of(
        "launchable-start",
        vec![started("s1")],
        configuration_without_luna(),
    );
    assert_eq!(
        Input::Start(start()).answer(&other.codex),
        Output::Started(session("s1"))
    );
}

/// A Matrix kept by a Nexus whose Luna had a Latest, under a
/// configuration that has none: its one session, of Luna, Up and in the
/// state given.
fn matrix_of_luna(state: State) -> Matrix {
    let mut matrix = Matrix::of(configuration_without_luna());
    matrix.sessions.0.push(Kept {
        observed: Observed {
            session_id: session("s1"),
            thread_name: thread_name(),
            model: Model::Luna(QuintupleEffort::High),
            state,
            tokens: Tokens(0),
            presence: Presence::Up,
        },
        socket: socket("/run/codex.sock"),
        directory: Directory("/work".into()),
        offset: Offset(10),
        work_id_vector: Vec::new(),
    });
    matrix
}

#[test]
fn a_resume_or_a_harness_reset_of_a_model_with_no_latest_is_unlaunchable_and_makes_no_emission() {
    for state in [State::Flowing(Flow::Rested), State::Flowing(Flow::Working)] {
        let fixture = fixture_from("unlaunchable-kept", vec![], matrix_of_luna(state.clone()));
        for input in [
            Input::Resume(session("s1")),
            Input::HarnessReset(session("s1")),
        ] {
            assert_eq!(
                input.answer(&fixture.codex),
                Output::Unlaunchable,
                "{state:?}"
            );
        }
        assert!(fixture.scripted.asked().is_empty());
        // Nothing is kept: the file is not written at all.
        assert!(!fixture
            .sandbox
            .path()
            .join(codex_harness_nexus_wire::MATRIX_FILE_NAME)
            .exists());
    }
}

#[test]
fn a_harness_reset_of_a_session_whose_harness_is_down_is_reset_with_no_latest_looked_up() {
    let fixture = fixture_of(
        "reset-down-unlaunchable",
        vec![],
        configuration_without_luna(),
    );
    // A session adopted, whose model has no Latest: kept, Down, followed
    // once, and never launched.
    Input::Adopt(Adopt_Data {
        session_id: session("old"),
        thread_name: thread_name(),
        model: Model::Luna(QuintupleEffort::High),
        directory: Directory("/work".into()),
    })
    .answer(&fixture.codex);
    assert_eq!(
        Input::HarnessReset(session("old")).answer(&fixture.codex),
        Output::Reset
    );
    assert_eq!(
        Input::Resume(session("old")).answer(&fixture.codex),
        Output::Unlaunchable
    );
    assert!(fixture.scripted.asked().is_empty());
    assert!(written(&fixture).resets.0.is_empty());
    assert_eq!(observed(&fixture.codex)[0].presence, Presence::Down);
}

#[test]
fn a_configure_makes_a_model_launchable_at_whatever_effort_it_is_written() {
    let fixture = fixture_of(
        "launchable-after",
        vec![started("s1")],
        configuration_without_luna(),
    );
    let model = Model::Luna(QuintupleEffort::Max);
    assert_eq!(
        Input::Start(Start_Data {
            model: model.clone(),
            ..start()
        })
        .answer(&fixture.codex),
        Output::Unlaunchable
    );
    codex_harness::meta::Answerable::answer(
        &codex_harness::meta::Input::Configure(Set::Latest(latest(
            &Model::Luna(QuintupleEffort::Low),
            "gpt-6-luna",
        ))),
        &fixture.codex,
    );
    assert_eq!(
        Input::Start(Start_Data { model, ..start() }).answer(&fixture.codex),
        Output::Started(session("s1"))
    );
    let Emission::ThreadStart(emitted) = &fixture.scripted.asked()[0] else {
        panic!("a thread starts");
    };
    assert_eq!(emitted.model_id, ModelId("gpt-6-luna".into()));
}

#[test]
fn a_start_codex_refuses_keeps_nothing_and_follows_nothing() {
    let fixture = fixture(
        "refused-start",
        vec![Ok(Outcome::Starting(Starting_Data::Unstarted(-32600)))],
    );
    assert_eq!(
        Input::Start(start()).answer(&fixture.codex),
        Output::Refused(-32600)
    );
    assert!(observed(&fixture.codex).is_empty());
    assert!(fixture.scripted.follows().is_empty());
}

#[test]
fn an_emission_that_went_unobserved_is_the_answer() {
    let fixture = fixture("unobserved", vec![Err(Unobserved::Unanswered)]);
    assert_eq!(
        Input::Start(start()).answer(&fixture.codex),
        Output::Unobserved(Unobserved::Unanswered)
    );
    assert!(observed(&fixture.codex).is_empty());
}

#[test]
fn adopt_follows_from_the_start_and_keeps_the_session_down_on_the_server_configured_now() {
    let fixture = fixture("adopt", vec![]);
    let adopted = Input::Adopt(Adopt_Data {
        session_id: session("old"),
        thread_name: thread_name(),
        model: astra(),
        directory: Directory("/work".into()),
    })
    .answer(&fixture.codex);
    assert_eq!(adopted, Output::Adopted);
    eventually("its Follow", || fixture.scripted.follows().len() == 1);
    assert_eq!(fixture.scripted.follows()[0].offset, Offset(0));
    assert!(fixture.scripted.asked().is_empty());
    let adopted = observed(&fixture.codex);
    assert_eq!(adopted[0].presence, Presence::Down);
    assert_eq!(adopted[0].state, State::Dry);
    // Its transcript is read, and its state with it: a session that
    // worked and rested, whose harness is down, is Rested.
    fixture
        .followed
        .send(events(
            vec![
                Event::PromptSubmitted,
                Event::ContextSize(Tokens(131_540)),
                Event::TurnEnded,
            ],
            900,
        ))
        .unwrap();
    eventually("its state read", || {
        state_of(&fixture, "old") == Some(State::Flowing(Flow::Rested))
    });
    assert_eq!(observed(&fixture.codex)[0].tokens, Tokens(131_540));
    // Its rows wrote no file: it is written as it was adopted, and a Nexus
    // that starts from it reads them again.
    assert_eq!(written(&fixture).sessions.0[0].offset, Offset(0));
    // The harness is down: it is followed no more.
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(fixture.scripted.follows().len(), 1);
}

#[test]
fn every_input_that_names_a_session_not_kept_is_unknown() {
    let fixture = fixture("unknown", vec![]);
    let nobody = session("nobody");
    for input in [
        Input::Stop(nobody.clone()),
        Input::Resume(nobody.clone()),
        Input::HarnessReset(nobody.clone()),
        Input::End(nobody.clone()),
        Input::Interrupt(nobody.clone()),
        Input::Send(Send_Data {
            session_id: nobody,
            message: codex_harness_nexus_tests::notice("x"),
        }),
    ] {
        assert_eq!(input.answer(&fixture.codex), Output::Unknown, "{input:?}");
    }
    assert!(fixture.scripted.asked().is_empty());
}

#[test]
fn each_event_the_rollout_tells_moves_the_state_and_the_tokens_and_the_offset_is_kept() {
    let fixture = started_fixture("events", vec![]);
    fixture
        .followed
        .send(events(
            vec![Event::PromptSubmitted, Event::ContextSize(Tokens(48_210))],
            120,
        ))
        .unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    assert_eq!(observed(&fixture.codex)[0].tokens, Tokens(48_210));
    // The next Follow is from the offset that was kept.
    eventually("the second Follow", || {
        fixture.scripted.follows().len() == 2
    });
    assert_eq!(fixture.scripted.follows()[1].offset, Offset(120));
    fixture
        .followed
        .send(events(vec![Event::TurnEnded], 200))
        .unwrap();
    eventually("rested", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Rested))
    });
    eventually("the third Follow", || fixture.scripted.follows().len() == 3);
    assert_eq!(fixture.scripted.follows()[2].offset, Offset(200));
    // A row writes no file: the session is written as it was started.
    let kept = written(&fixture);
    assert_eq!(kept.sessions.0[0].offset, Offset(0));
    assert_eq!(kept.sessions.0[0].observed.state, State::Dry);
}

#[test]
fn work_in_flight_is_kept_with_the_session() {
    let fixture = started_fixture("work", vec![]);
    fixture
        .followed
        .send(events(
            vec![
                Event::PromptSubmitted,
                Event::WorkStarted(harness::WorkId("b1".into())),
                Event::TurnEnded,
            ],
            10,
        ))
        .unwrap();
    eventually("waiting", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Waiting))
    });
    // A row writes no file; a reset kept does, the Matrix whole, the work
    // in flight with it.
    assert!(written(&fixture).sessions.0[0].work_id_vector.is_empty());
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    let kept = written(&fixture);
    assert_eq!(
        kept.sessions.0[0].work_id_vector,
        vec![harness::WorkId("b1".into())]
    );
    assert_eq!(kept.resets.0, vec![session("s1")]);
}

#[test]
fn stop_unloads_the_thread_and_the_session_is_down_and_rests() {
    let fixture = started_fixture("stop", vec![stopped()]);
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    assert_eq!(
        Input::Stop(session("s1")).answer(&fixture.codex),
        Output::Stopped
    );
    assert_eq!(
        fixture.scripted.asked()[1],
        Emission::ThreadUnload(ThreadUnload {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
        })
    );
    let stopped = observed(&fixture.codex);
    assert_eq!(stopped[0].presence, Presence::Down);
    assert_eq!(stopped[0].state, State::Flowing(Flow::Rested));
    // The Follow that was outstanding answers late, and is dropped
    // unread: what it told is read again from the offset kept.
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 99))
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(state_of(&fixture, "s1"), Some(State::Flowing(Flow::Rested)));
    assert_eq!(written(&fixture).sessions.0[0].offset, Offset(10));
    assert_eq!(fixture.scripted.follows().len(), 2);
}

#[test]
fn resume_brings_the_thread_up_again_and_follows_from_the_offset_kept() {
    let fixture = started_fixture("resume", vec![stopped(), resumed()]);
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    Input::Stop(session("s1")).answer(&fixture.codex);
    fixture.followed.send(events(vec![], 10)).unwrap();
    assert_eq!(
        Input::Resume(session("s1")).answer(&fixture.codex),
        Output::Resumed
    );
    assert_eq!(
        fixture.scripted.asked()[2],
        Emission::ThreadResume(ThreadResume {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
            model: astra(),
            model_id: ModelId("Astra(Low)-id".into()),
        })
    );
    assert_eq!(observed(&fixture.codex)[0].presence, Presence::Up);
    eventually("the Follow after it", || {
        fixture.scripted.follows().len() == 3
    });
    assert_eq!(fixture.scripted.follows()[2].offset, Offset(10));
}

#[test]
fn a_session_whose_harness_is_down_is_sent_and_interrupted_nothing() {
    let fixture = started_fixture("down", vec![stopped()]);
    Input::Stop(session("s1")).answer(&fixture.codex);
    let before = fixture.scripted.asked().len();
    let message = codex_harness_nexus_tests::notice("The fix is landed.");
    assert_eq!(
        Input::Send(Send_Data {
            session_id: session("s1"),
            message,
        })
        .answer(&fixture.codex),
        Output::Down
    );
    assert_eq!(
        Input::Interrupt(session("s1")).answer(&fixture.codex),
        Output::Down
    );
    assert_eq!(fixture.scripted.asked().len(), before);
}

#[test]
fn send_and_interrupt_carry_their_emission_and_codexs_refusal() {
    let fixture = started_fixture(
        "send",
        vec![
            Ok(Outcome::Sending(Sending_Data::Sent)),
            Ok(Outcome::Sending(Sending_Data::Unsent(5))),
            Ok(Outcome::Interrupting(Interrupting_Data::Interrupted)),
            Ok(Outcome::Interrupting(Interrupting_Data::Uninterrupted(6))),
            Err(Unobserved::Unanswered),
        ],
    );
    let message = codex_harness_nexus_tests::notice("The fix is landed.");
    let send = Input::Send(Send_Data {
        session_id: session("s1"),
        message: message.clone(),
    });
    assert_eq!(send.answer(&fixture.codex), Output::Sent);
    assert_eq!(send.answer(&fixture.codex), Output::Refused(5));
    let interrupt = Input::Interrupt(session("s1"));
    assert_eq!(interrupt.answer(&fixture.codex), Output::Interrupted);
    assert_eq!(interrupt.answer(&fixture.codex), Output::Refused(6));
    assert_eq!(
        interrupt.answer(&fixture.codex),
        Output::Unobserved(Unobserved::Unanswered)
    );
    assert_eq!(
        fixture.scripted.asked()[1],
        Emission::TurnStart(TurnStart {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
            message,
        })
    );
}

#[test]
fn a_harness_reset_of_a_session_that_rests_is_done_at_once() {
    let fixture = started_fixture("reset-now", vec![stopped(), resumed()]);
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    let asked = fixture.scripted.asked();
    assert_eq!(asked.len(), 3);
    assert!(matches!(asked[1], Emission::ThreadUnload(_)));
    assert!(matches!(asked[2], Emission::ThreadResume(_)));
    assert!(written(&fixture).resets.0.is_empty());
    // Its harness is up as it was, and its one Follow is still the one.
    assert_eq!(observed(&fixture.codex)[0].presence, Presence::Up);
    assert_eq!(fixture.scripted.follows().len(), 1);
}

#[test]
fn a_harness_reset_of_a_session_that_works_waits_for_its_next_rested() {
    let fixture = started_fixture("reset-later", vec![stopped(), resumed()]);
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    assert_eq!(fixture.scripted.asked().len(), 1);
    assert_eq!(written(&fixture).resets.0, vec![session("s1")]);
    // The wait is kept where the Matrix is.
    assert_eq!(
        MatrixFile::in_state(fixture.sandbox.path())
            .read()
            .unwrap()
            .resets
            .0,
        vec![session("s1")]
    );
    fixture
        .followed
        .send(events(vec![Event::TurnEnded], 20))
        .unwrap();
    eventually("the reset", || fixture.scripted.asked().len() == 3);
    let asked = fixture.scripted.asked();
    assert!(matches!(asked[1], Emission::ThreadUnload(_)));
    assert!(matches!(asked[2], Emission::ThreadResume(_)));
    assert!(written(&fixture).resets.0.is_empty());
    // Then it is followed again, from where it was read to.
    eventually("the Follow after it", || {
        fixture.scripted.follows().len() == 3
    });
    assert_eq!(fixture.scripted.follows()[2].offset, Offset(20));
}

#[test]
fn a_harness_reset_of_a_session_whose_harness_is_down_does_nothing() {
    let fixture = fixture("reset-down", vec![]);
    Input::Adopt(Adopt_Data {
        session_id: session("old"),
        thread_name: thread_name(),
        model: astra(),
        directory: Directory("/work".into()),
    })
    .answer(&fixture.codex);
    assert_eq!(
        Input::HarnessReset(session("old")).answer(&fixture.codex),
        Output::Reset
    );
    assert!(fixture.scripted.asked().is_empty());
    assert!(written(&fixture).resets.0.is_empty());
}

#[test]
fn a_harness_reset_codex_refuses_is_refused() {
    let fixture = started_fixture(
        "reset-refused",
        vec![Ok(Outcome::Stopping(Stopping_Data::Unstopped(4)))],
    );
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Refused(4)
    );
}

#[test]
fn end_archives_the_thread_and_the_session_is_kept_no_more() {
    let fixture = started_fixture("end", vec![Ok(Outcome::Ending(Ending_Data::Ended))]);
    assert_eq!(
        Input::End(session("s1")).answer(&fixture.codex),
        Output::Ended
    );
    assert_eq!(
        fixture.scripted.asked()[1],
        Emission::ThreadArchive(ThreadArchive {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
        })
    );
    assert!(observed(&fixture.codex).is_empty());
    assert!(MatrixFile::in_state(fixture.sandbox.path())
        .read()
        .unwrap()
        .sessions
        .0
        .is_empty());
    assert_eq!(
        Input::Stop(session("s1")).answer(&fixture.codex),
        Output::Unknown
    );
}

#[test]
fn list_asks_each_server_a_session_is_kept_on_and_sets_each_presence() {
    let fixture = fixture(
        "list",
        vec![
            started("s1"),
            started("s2"),
            Ok(Outcome::Listing(Listing_Data::Loaded(vec![session("s1")]))),
            Ok(Outcome::Listing(Listing_Data::Loaded(vec![]))),
            Ok(Outcome::Listing(Listing_Data::Loaded(vec![session("s1")]))),
            Ok(Outcome::Listing(Listing_Data::Loaded(vec![session("s2")]))),
        ],
    );
    Input::Start(start()).answer(&fixture.codex);
    let meta = |set| codex_harness::meta::Input::Configure(set);
    codex_harness::meta::Answerable::answer(
        &meta(Set::Server(server("/run/other.sock"))),
        &fixture.codex,
    );
    Input::Start(start()).answer(&fixture.codex);
    eventually("both Follows", || fixture.scripted.follows().len() == 2);
    let listed = Input::List.answer(&fixture.codex);
    let Output::Listed(listed) = listed else {
        panic!("a list: {listed:?}");
    };
    assert_eq!(
        listed
            .iter()
            .map(|observed| (observed.session_id.0.as_str(), observed.presence.clone()))
            .collect::<Vec<_>>(),
        vec![("s1", Presence::Up), ("s2", Presence::Down)]
    );
    let asked = fixture.scripted.asked();
    assert_eq!(
        asked[2..4],
        [
            Emission::LoadedList(LoadedList {
                server: server("/run/codex.sock")
            }),
            Emission::LoadedList(LoadedList {
                server: server("/run/other.sock")
            }),
        ]
    );
    // Codex loads a thread that was down again: it is up when listed so.
    let again = Input::List.answer(&fixture.codex);
    let Output::Listed(again) = again else {
        panic!("a list");
    };
    assert_eq!(again[1].presence, Presence::Up);
    eventually("its Follow again", || fixture.scripted.follows().len() == 3);
}

#[test]
fn a_list_tells_every_session_and_only_a_socket_that_cannot_be_reached_puts_its_sessions_down() {
    // Kept when the Nexus last ran, none followed now.
    let mut matrix = Matrix::of(configuration());
    matrix.sessions.0 = vec![
        kept(
            "s1",
            "/run/refusing.sock",
            State::Flowing(Flow::Rested),
            Presence::Up,
            0,
        ),
        kept(
            "s2",
            "/run/silent.sock",
            State::Flowing(Flow::Rested),
            Presence::Up,
            0,
        ),
        kept(
            "s3",
            "/run/untaken.sock",
            State::Flowing(Flow::Rested),
            Presence::Up,
            0,
        ),
        kept(
            "s4",
            "/run/gone.sock",
            State::Flowing(Flow::Working),
            Presence::Up,
            0,
        ),
        kept(
            "s5",
            "/run/codex.sock",
            State::Flowing(Flow::Rested),
            Presence::Down,
            0,
        ),
        kept(
            "s6",
            "/run/refusing.sock",
            State::Flowing(Flow::Rested),
            Presence::Down,
            0,
        ),
    ];
    let fixture = fixture_from(
        "list-untold",
        vec![
            // Codex refuses the list; the call is made and no answer comes;
            // no translator takes it; Codex's socket cannot be reached; the
            // last lists its session.
            Ok(Outcome::Listing(Listing_Data::Unlisted(-32601))),
            Err(Unobserved::Unanswered),
            Err(Unobserved::Unsubmitted),
            Err(Unobserved::Rejected(nexus::Rejection::Unadmitted)),
            loaded(&["s5"]),
        ],
        matrix,
    );
    let mut next = subscription(&fixture.codex);
    assert!(matches!(next(), Output::Subscribed(_)));
    let listed = Input::List.answer(&fixture.codex);
    let Output::Listed(listed) = listed else {
        panic!("a list: {listed:?}");
    };
    // Every session kept is told: as it was where its socket told nothing,
    // Down where its socket cannot be reached, as listed elsewhere.
    assert_eq!(
        listed
            .iter()
            .map(|observed| (observed.session_id.0.as_str(), observed.presence.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("s1", Presence::Up),
            ("s2", Presence::Up),
            ("s3", Presence::Up),
            ("s4", Presence::Down),
            ("s5", Presence::Up),
            ("s6", Presence::Down),
        ]
    );
    assert_eq!(fixture.scripted.asked().len(), 5);
    assert_eq!(state_of(&fixture, "s4"), Some(State::Flowing(Flow::Rested)));
    // What changed is published as any change is.
    for (id, presence) in [("s4", Presence::Down), ("s5", Presence::Up)] {
        let Output::Changed(changed) = next() else {
            panic!("a change");
        };
        assert_eq!(
            (changed.session_id, changed.presence),
            (session(id), presence)
        );
    }
    // Each session Up and not followed is followed: those told nothing of,
    // and the one listed.
    eventually("four Follows", || fixture.scripted.follows().len() == 4);
    assert!(follows_stay(&fixture, 4));
    let mut followed: Vec<String> = fixture
        .scripted
        .follows()
        .into_iter()
        .map(|follow| follow.session_id.0)
        .collect();
    followed.sort();
    assert_eq!(followed, vec!["s1", "s2", "s3", "s5"]);
}

/// A subscription to the Nexus: each call is its next frame, as the
/// public socket writes it, if one comes within the time given.
fn subscription_waiting<Carrying: Emitter>(
    codex: &Codex<Carrying>,
) -> impl FnMut(Duration) -> Option<Output> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let Reply::Subscribed(mut stream) =
        PublicServing::answer(codex, (), Input::Subscribe, codex.bounds())
    else {
        panic!("a subscription is a stream");
    };
    move |time| {
        let frame = runtime
            .block_on(async { tokio::time::timeout(time, stream.next()).await })
            .ok()?
            .expect("a frame");
        Some(<Codex<Carrying> as PublicServing>::subscribed(frame))
    }
}

/// A subscription to the Nexus: each call is its next frame, as the
/// public socket writes it.
fn subscription<Carrying: Emitter>(codex: &Codex<Carrying>) -> impl FnMut() -> Output {
    let mut waiting = subscription_waiting(codex);
    move || waiting(Duration::from_secs(2)).expect("a frame in time")
}

#[test]
fn a_follow_that_goes_unanswered_takes_its_session_down_and_publishes_it() {
    let mut fixture = started_fixture("unanswered", vec![]);
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    let mut next = subscription(&fixture.codex);
    assert!(matches!(next(), Output::Subscribed(_)));
    // The connection that held its thread breaks: the translator ends
    // its Follow with no answer.
    drop(std::mem::replace(
        &mut fixture.followed,
        Followed(channel().0),
    ));
    let Output::Changed(changed) = next() else {
        panic!("a change");
    };
    assert_eq!(changed.presence, Presence::Down);
    assert_eq!(changed.state, State::Flowing(Flow::Rested));
    assert!(follows_stay(&fixture, 2));
    assert_eq!(
        Input::Send(Send_Data {
            session_id: session("s1"),
            message: codex_harness_nexus_tests::notice("anything"),
        })
        .answer(&fixture.codex),
        Output::Down
    );
    assert_eq!(fixture.scripted.follows().len(), 2);
    assert_eq!(
        MatrixFile::in_state(fixture.sandbox.path())
            .read()
            .expect("a Matrix")
            .sessions
            .0[0]
            .observed
            .presence,
        Presence::Down
    );
}

#[test]
fn a_reset_at_once_whose_resume_fails_leaves_the_session_down_kept_and_published() {
    let fixture = started_fixture(
        "reset-unresumed",
        vec![
            stopped(),
            Ok(Outcome::Resuming(Resuming_Data::Unresumed(-32600))),
        ],
    );
    let mut next = subscription(&fixture.codex);
    assert!(matches!(next(), Output::Subscribed(_)));
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Refused(-32600)
    );
    let Output::Changed(changed) = next() else {
        panic!("a change");
    };
    assert_eq!(
        (changed.session_id, changed.presence),
        (session("s1"), Presence::Down)
    );
    // Its Follow outstanding answers, and no other is emitted.
    fixture.followed.send(Following_Data::Quiet).unwrap();
    assert!(follows_stay(&fixture, 1));
    assert_eq!(
        MatrixFile::in_state(fixture.sandbox.path())
            .read()
            .unwrap()
            .sessions
            .0[0]
            .observed
            .presence,
        Presence::Down
    );
}

#[test]
fn a_kept_reset_whose_resume_fails_leaves_the_session_down_kept_and_published() {
    let fixture = started_fixture(
        "kept-unresumed",
        vec![stopped(), Err(Unobserved::Unanswered)],
    );
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    let mut next = subscription(&fixture.codex);
    assert!(matches!(next(), Output::Subscribed(_)));
    fixture
        .followed
        .send(events(vec![Event::TurnEnded], 20))
        .unwrap();
    eventually("its harness down", || {
        observed(&fixture.codex)[0].presence == Presence::Down
    });
    // Its Rested and its going Down, neither taken yet: the subscriber is
    // given the newest alone.
    let Output::Changed(down) = next() else {
        panic!("a change");
    };
    assert_eq!(
        (down.state, down.presence),
        (State::Flowing(Flow::Rested), Presence::Down)
    );
    assert_eq!(fixture.scripted.asked().len(), 3);
    assert!(written(&fixture).resets.0.is_empty());
    // Its loop ends: no Follow is emitted after the one that brought it to
    // Rested.
    assert!(follows_stay(&fixture, 2));
    let kept = written(&fixture);
    assert_eq!(kept.sessions.0[0].observed.presence, Presence::Down);
    assert!(kept.resets.0.is_empty());
}

#[test]
fn a_reset_due_whose_model_has_no_latest_is_dropped_and_publishes_nothing_new() {
    // A Matrix kept by a Nexus whose Luna had a Latest, opened under a
    // configuration that has none: its session rests, its reset kept.
    let mut matrix = matrix_of_luna(State::Flowing(Flow::Rested));
    matrix.resets.0.push(session("s1"));
    let fixture = fixture_from("due-unlaunchable", vec![loaded(&["s1"])], matrix);
    fixture.codex.begin();
    eventually("its Follow", || fixture.scripted.follows().len() == 1);
    let mut next = subscription_waiting(&fixture.codex);
    assert!(matches!(
        next(Duration::from_secs(2)),
        Some(Output::Subscribed(_))
    ));
    // Rows that change nothing: the reset is due, and cannot be done.
    fixture.followed.send(events(vec![], 20)).unwrap();
    eventually("the Follow after it", || {
        fixture.scripted.follows().len() == 2
    });
    // It is dropped, and that is kept: nothing is emitted but the list at
    // the start, and the reset is kept no more.
    assert_eq!(
        fixture.scripted.asked(),
        vec![Emission::LoadedList(LoadedList {
            server: server("/run/codex.sock")
        })]
    );
    assert!(written(&fixture).resets.0.is_empty());
    // Nothing of the session changed, so no Changed is published.
    assert_eq!(next(Duration::from_millis(200)), None);
}

#[test]
fn every_failure_reaches_the_subscriber_beside_the_newest_change() {
    let fixture = started_fixture("failures", vec![]);
    let mut next = subscription_waiting(&fixture.codex);
    assert!(matches!(
        next(Duration::from_secs(2)),
        Some(Output::Subscribed(_))
    ));
    let first = harness::Failure("stream disconnected before completion".into());
    let second = harness::Failure("the model refused the request".into());
    // Two turns that failed, told before the subscriber took anything.
    for (failure, offset) in [(first.clone(), 10), (second.clone(), 20)] {
        fixture
            .followed
            .send(events(
                vec![Event::PromptSubmitted, Event::Failed(failure)],
                offset,
            ))
            .unwrap();
    }
    eventually("both applied", || fixture.scripted.follows().len() == 3);
    // The session's newest change alone, in the turn its first came; then
    // each failure, the newer replacing none.
    let Some(Output::Changed(rested)) = next(Duration::from_secs(2)) else {
        panic!("a change");
    };
    assert_eq!(rested.state, State::Flowing(Flow::Rested));
    for failure in [first, second] {
        assert_eq!(
            next(Duration::from_secs(2)),
            Some(Output::Failed(Failed_Data {
                session_id: session("s1"),
                failure,
            }))
        );
    }
    assert_eq!(next(Duration::from_millis(100)), None);
}

#[test]
fn a_harness_reset_follows_its_session_where_no_loop_does() {
    let fixture = started_fixture("reset-refollows", vec![stopped(), resumed()]);
    // Its loop ends on a rollout that could not be read; its harness is up.
    fixture
        .followed
        .send(Following_Data::Unfollowed(2))
        .unwrap();
    assert!(follows_stay(&fixture, 1));
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    // Unloaded, resumed, then followed again from the offset kept.
    let asked = fixture.scripted.asked();
    assert!(matches!(asked[1], Emission::ThreadUnload(_)));
    assert!(matches!(asked[2], Emission::ThreadResume(_)));
    eventually("its Follow", || fixture.scripted.follows().len() == 2);
    assert_eq!(fixture.scripted.follows()[1].offset, Offset(0));
    assert!(follows_stay(&fixture, 2));
}

#[test]
fn a_server_time_of_zero_or_less_is_unconfigured_and_the_previous_server_stays() {
    let fixture = fixture("server-time-unkept", vec![]);
    // A Server kept first, which writes the file.
    let before = Server {
        socket: socket("/run/first.sock"),
        milliseconds: Milliseconds(5_000),
    };
    assert_eq!(
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::Server(before.clone())),
            &fixture.codex,
        ),
        codex_harness::meta::Output::Configured(Set::Server(before.clone()))
    );
    assert_eq!(written(&fixture).configuration.server, before);
    let path = fixture
        .sandbox
        .path()
        .join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    let file = std::fs::read(&path).expect("the file");
    for milliseconds in [Milliseconds(0), Milliseconds(-1), Milliseconds(i64::MIN)] {
        let unkept = Server {
            socket: socket("/run/other.sock"),
            milliseconds,
        };
        assert_eq!(
            codex_harness::meta::Answerable::answer(
                &codex_harness::meta::Input::Configure(Set::Server(unkept)),
                &fixture.codex,
            ),
            codex_harness::meta::Output::Unconfigured,
            "{milliseconds:?}"
        );
        assert_eq!(written(&fixture).configuration.server, before);
        assert_eq!(std::fs::read(&path).expect("the file"), file);
    }
    // The least time above zero is kept.
    let kept = Server {
        socket: socket("/run/other.sock"),
        milliseconds: Milliseconds(1),
    };
    assert_eq!(
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::Server(kept.clone())),
            &fixture.codex,
        ),
        codex_harness::meta::Output::Configured(Set::Server(kept.clone()))
    );
    assert_eq!(written(&fixture).configuration.server, kept);
}

#[test]
fn a_row_writes_no_file_and_is_written_with_the_next_change_that_cannot_be_read_again() {
    let fixture = started_fixture("rows-unwritten", vec![]);
    let path = fixture
        .sandbox
        .path()
        .join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    let started = std::fs::read(&path).expect("the file");
    fixture.followed.send(events(vec![], 80)).unwrap();
    eventually("the second Follow", || {
        fixture.scripted.follows().len() == 2
    });
    // Held, as the next Follow carries it.
    assert_eq!(fixture.scripted.follows()[1].offset, Offset(80));
    // Rows that move the state, the tokens and the work in flight write no
    // file either.
    fixture
        .followed
        .send(events(
            vec![
                Event::PromptSubmitted,
                Event::ContextSize(Tokens(48_210)),
                Event::WorkStarted(harness::WorkId("b1".into())),
            ],
            120,
        ))
        .unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    eventually("the third Follow", || fixture.scripted.follows().len() == 3);
    assert_eq!(std::fs::read(&path).expect("the file"), started);
    // What cannot be read again, a reset kept, writes the Matrix whole as it
    // then is, its rows with it.
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    let kept = written(&fixture);
    assert_eq!(kept.sessions.0[0].offset, Offset(120));
    assert_eq!(
        kept.sessions.0[0].observed.state,
        State::Flowing(Flow::Working)
    );
    assert_eq!(kept.sessions.0[0].observed.tokens, Tokens(48_210));
    assert_eq!(
        kept.sessions.0[0].work_id_vector,
        vec![harness::WorkId("b1".into())]
    );
    assert_eq!(kept.resets.0, vec![session("s1")]);
}

#[test]
fn meter_and_redeem_carry_their_emission_and_codexs_refusal() {
    let quota = Quota {
        window_vector: vec![],
        credits: Credits(2),
    };
    let fixture = fixture(
        "meter",
        vec![
            Ok(Outcome::Metering(Metering_Data::Metered(quota.clone()))),
            Ok(Outcome::Metering(Metering_Data::Unmetered(-32600))),
            Ok(Outcome::Redeeming(Redeeming_Data::Redeemed)),
            Ok(Outcome::Redeeming(Redeeming_Data::Unredeemable)),
            Ok(Outcome::Redeeming(Redeeming_Data::Unredeemed(-32600))),
        ],
    );
    assert_eq!(Input::Meter.answer(&fixture.codex), Output::Metered(quota));
    assert_eq!(Input::Meter.answer(&fixture.codex), Output::Refused(-32600));
    assert_eq!(Input::Redeem.answer(&fixture.codex), Output::Redeemed);
    assert_eq!(Input::Redeem.answer(&fixture.codex), Output::Unredeemable);
    assert_eq!(
        Input::Redeem.answer(&fixture.codex),
        Output::Refused(-32600)
    );
    assert_eq!(
        fixture.scripted.asked()[0],
        Emission::RateLimitsRead(RateLimitsRead {
            server: server("/run/codex.sock")
        })
    );
    assert_eq!(
        fixture.scripted.asked()[2],
        Emission::ResetConsume(ResetConsume {
            server: server("/run/codex.sock")
        })
    );
}

#[test]
fn a_subscription_opens_on_every_session_and_carries_each_change() {
    use futures_util::StreamExt;
    let fixture = started_fixture("subscribe", vec![]);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let Reply::Subscribed(mut stream) =
        PublicServing::answer(&fixture.codex, (), Input::Subscribe, fixture.codex.bounds())
    else {
        panic!("a subscription is a stream");
    };
    let mut next = || {
        let frame = runtime
            .block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.next()).await })
            .expect("a frame in time")
            .expect("a frame");
        <Nexus as PublicServing>::subscribed(frame)
    };
    let Output::Subscribed(opened) = next() else {
        panic!("opened");
    };
    assert_eq!(opened, observed(&fixture.codex));
    fixture
        .followed
        .send(events(
            vec![Event::PromptSubmitted, Event::ContextSize(Tokens(7))],
            5,
        ))
        .unwrap();
    // The Nexus tells each event's change in turn, and a subscriber is given
    // the newest of a session, never a missed newest: it may take the first
    // change (Working, Tokens(0)) before the second is told, or the second
    // alone. So it reads until the session is Working with 7 tokens.
    // A change that never comes fails `next` on its timeout.
    loop {
        let Output::Changed(changed) = next() else {
            panic!("a change");
        };
        if (changed.state, changed.tokens) == (State::Flowing(Flow::Working), Tokens(7)) {
            break;
        }
    }
    fixture
        .followed
        .send(events(vec![Event::TurnEnded], 9))
        .unwrap();
    let Output::Changed(rested) = next() else {
        panic!("a change");
    };
    assert_eq!(rested.state, State::Flowing(Flow::Rested));
}

#[test]
fn a_session_that_joins_and_one_that_ends_are_changes_of_a_subscription() {
    use futures_util::StreamExt;
    let fixture = fixture(
        "subscribe-membership",
        vec![started("s1"), Ok(Outcome::Ending(Ending_Data::Ended))],
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let Reply::Subscribed(mut stream) =
        PublicServing::answer(&fixture.codex, (), Input::Subscribe, fixture.codex.bounds())
    else {
        panic!("a stream");
    };
    let mut next = || {
        let frame = runtime
            .block_on(async { tokio::time::timeout(Duration::from_secs(2), stream.next()).await })
            .expect("a frame in time")
            .expect("a frame");
        <Nexus as PublicServing>::subscribed(frame)
    };
    assert_eq!(next(), Output::Subscribed(vec![]));
    Input::Start(start()).answer(&fixture.codex);
    let Output::Changed(joined) = next() else {
        panic!("joined");
    };
    assert_eq!(joined.presence, Presence::Up);
    Input::End(session("s1")).answer(&fixture.codex);
    let Output::Changed(ended) = next() else {
        panic!("ended");
    };
    assert_eq!(ended.state, State::Ended);
    // The folded state of a subscriber that follows the changes is empty.
    let folded = [Told::Changed(joined), Told::Changed(ended)]
        .into_iter()
        .fold(ObservedSessions(vec![]), ObservedSessions::after);
    assert_eq!(folded, ObservedSessions(vec![]));
}

#[test]
fn configure_changes_the_matrix_and_keeps_it_whole() {
    let fixture = fixture("configure", vec![started("s1")]);
    let configure = |set: Set| {
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(set),
            &fixture.codex,
        )
    };
    // Held at Low; written at Medium: the Latest of the variant is replaced.
    let replacement = latest(&astra(), "gpt-6.4-astra");
    assert_eq!(
        configure(Set::Latest(replacement.clone())),
        codex_harness::meta::Output::Configured(Set::Latest(replacement.clone()))
    );
    configure(Set::Server(server("/example/run/codex.sock")));
    configure(Set::Transcripts(Transcripts(
        "/example/codex/sessions".into(),
    )));
    let matrix = written(&fixture);
    assert_eq!(
        matrix.configuration.server,
        server("/example/run/codex.sock")
    );
    assert_eq!(
        matrix.configuration.transcripts,
        Transcripts("/example/codex/sessions".into())
    );
    // The Latest of its model is replaced, the others retained in their
    // order, and the new one pushed.
    assert_eq!(matrix.configuration.latests.0.len(), 8);
    assert_eq!(matrix.configuration.latests.0.last(), Some(&replacement));
    assert_eq!(
        matrix
            .configuration
            .latests
            .model_id_of_model_variant(&astra()),
        Some(&ModelId("gpt-6.4-astra".into()))
    );
    // What the Nexus holds is what it wrote: a session started now is on
    // the socket configured, with the id of the Latest set, and followed
    // under the transcripts configured.
    assert_eq!(
        Input::Start(start()).answer(&fixture.codex),
        Output::Started(session("s1"))
    );
    assert_eq!(
        fixture.scripted.asked()[0],
        Emission::ThreadStart(ThreadStart {
            server: server("/example/run/codex.sock"),
            directory: Directory("/work".into()),
            model: astra(),
            model_id: ModelId("gpt-6.4-astra".into()),
        })
    );
    eventually("its Follow", || fixture.scripted.follows().len() == 1);
    assert_eq!(
        fixture.scripted.follows()[0].transcripts,
        Transcripts("/example/codex/sessions".into())
    );
}

#[test]
fn a_session_started_before_a_configure_stays_on_the_server_it_was_started_on() {
    let fixture = started_fixture("stays", vec![stopped()]);
    codex_harness::meta::Answerable::answer(
        &codex_harness::meta::Input::Configure(Set::Server(server("/run/other.sock"))),
        &fixture.codex,
    );
    Input::Stop(session("s1")).answer(&fixture.codex);
    assert_eq!(
        fixture.scripted.asked()[1],
        Emission::ThreadUnload(ThreadUnload {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
        })
    );
}

#[test]
fn a_nexus_that_starts_again_reads_the_rows_after_the_offset_written_again() {
    let fixture = started_fixture("restart", vec![]);
    let rows = || {
        events(
            vec![Event::PromptSubmitted, Event::ContextSize(Tokens(48_210))],
            33,
        )
    };
    fixture.followed.send(rows()).unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    // The rows wrote no file: it holds the session as it was started, at
    // the offset its state was read to.
    let matrix = written(&fixture);
    assert_eq!(matrix.sessions.0[0].offset, Offset(0));
    assert_eq!(matrix.sessions.0[0].observed.state, State::Dry);
    // Codex holds its thread still: it is listed loaded at the start, and
    // its rows after the offset written are read again.
    let again = fixture_from("restart-again", vec![loaded(&["s1"])], matrix);
    again.codex.begin();
    eventually("its Follow", || again.scripted.follows().len() == 1);
    assert_eq!(again.scripted.follows()[0].offset, Offset(0));
    again.followed.send(rows()).unwrap();
    eventually("the same state", || {
        observed(&again.codex) == observed(&fixture.codex)
    });
    eventually("its next Follow", || again.scripted.follows().len() == 2);
    assert_eq!(again.scripted.follows()[1].offset, Offset(33));
}

#[test]
fn a_follow_that_could_not_be_read_ends_the_loop_and_a_list_sets_it_going_again() {
    let fixture = started_fixture(
        "refollow",
        vec![Ok(Outcome::Listing(Listing_Data::Loaded(vec![session(
            "s1",
        )])))],
    );
    fixture
        .followed
        .send(Following_Data::Unfollowed(2))
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(fixture.scripted.follows().len(), 1);
    Input::List.answer(&fixture.codex);
    eventually("its Follow again", || fixture.scripted.follows().len() == 2);
}

#[test]
fn the_flow_of_a_quintuple_effort_model_is_found_by_its_model_alone() {
    // Models with another effort have the Latest of their model.
    let fixture = fixture("effort", vec![started("s1")]);
    Input::Start(Start_Data {
        model: Model::Luna(QuintupleEffort::Max),
        ..start()
    })
    .answer(&fixture.codex);
    let Emission::ThreadStart(emitted) = &fixture.scripted.asked()[0] else {
        panic!("a thread starts");
    };
    assert_eq!(emitted.model, Model::Luna(QuintupleEffort::Max));
    assert_eq!(emitted.model_id, ModelId("Luna(Low)-id".into()));
}

#[test]
fn a_quiet_follow_changes_nothing_and_is_emitted_again_while_the_harness_is_up() {
    let fixture = started_fixture("quiet", vec![stopped()]);
    let written = std::fs::read(
        fixture
            .sandbox
            .path()
            .join(codex_harness_nexus_wire::MATRIX_FILE_NAME),
    )
    .expect("the file");
    let before = observed(&fixture.codex);
    fixture.followed.send(Following_Data::Quiet).unwrap();
    eventually("the Follow after it", || {
        fixture.scripted.follows().len() == 2
    });
    // Nothing changed, no offset was kept, and the file was not written.
    assert_eq!(fixture.scripted.follows()[1], fixture.scripted.follows()[0]);
    assert_eq!(observed(&fixture.codex), before);
    assert_eq!(
        std::fs::read(
            fixture
                .sandbox
                .path()
                .join(codex_harness_nexus_wire::MATRIX_FILE_NAME)
        )
        .expect("the file"),
        written
    );
    // Its harness taken down, the Follow outstanding ends Quiet and no
    // other is emitted.
    Input::Stop(session("s1")).answer(&fixture.codex);
    fixture.followed.send(Following_Data::Quiet).unwrap();
    assert!(follows_stay(&fixture, 2));
}

#[test]
fn a_quiet_follow_of_a_session_whose_harness_is_down_ends_its_loop() {
    let fixture = fixture("quiet-down", vec![]);
    Input::Adopt(Adopt_Data {
        session_id: session("old"),
        thread_name: thread_name(),
        model: astra(),
        directory: Directory("/work".into()),
    })
    .answer(&fixture.codex);
    eventually("its Follow", || fixture.scripted.follows().len() == 1);
    fixture.followed.send(Following_Data::Quiet).unwrap();
    assert!(follows_stay(&fixture, 1));
    assert_eq!(observed(&fixture.codex)[0].state, State::Dry);
}

#[test]
fn each_follow_carries_the_follow_time_configured_now() {
    let fixture = started_fixture("follow-time", vec![]);
    let time = Milliseconds(5_000);
    assert_eq!(
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::FollowTime(time)),
            &fixture.codex,
        ),
        codex_harness::meta::Output::Configured(Set::FollowTime(time))
    );
    fixture.followed.send(Following_Data::Quiet).unwrap();
    eventually("the Follow after it", || {
        fixture.scripted.follows().len() == 2
    });
    assert_eq!(fixture.scripted.follows()[0].milliseconds, TIME);
    assert_eq!(fixture.scripted.follows()[1].milliseconds, time);
    assert_eq!(
        MatrixFile::in_state(fixture.sandbox.path())
            .read()
            .unwrap()
            .configuration
            .milliseconds,
        time
    );
}

#[test]
fn a_kept_session_is_called_on_its_own_socket_within_the_time_configured_now() {
    let fixture = started_fixture("socket-time", vec![stopped()]);
    let other = Server {
        socket: socket("/run/other.sock"),
        milliseconds: Milliseconds(5_000),
    };
    codex_harness::meta::Answerable::answer(
        &codex_harness::meta::Input::Configure(Set::Server(other)),
        &fixture.codex,
    );
    Input::Stop(session("s1")).answer(&fixture.codex);
    assert_eq!(
        fixture.scripted.asked()[1],
        Emission::ThreadUnload(ThreadUnload {
            server: Server {
                socket: socket("/run/codex.sock"),
                milliseconds: Milliseconds(5_000),
            },
            session_id: session("s1"),
        })
    );
}

#[test]
fn a_failure_is_published_beside_the_change_it_ended_the_turn_with() {
    let fixture = started_fixture("failed", vec![]);
    let mut next = subscription(&fixture.codex);
    assert!(matches!(next(), Output::Subscribed(_)));
    let failure = harness::Failure("stream disconnected before completion".into());
    fixture
        .followed
        .send(events(
            vec![Event::PromptSubmitted, Event::Failed(failure.clone())],
            40,
        ))
        .unwrap();
    eventually("rested", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Rested))
    });
    // Its Working and its Rested, neither taken yet, are told as the
    // newest; the failure is told beside it.
    let Output::Changed(rested) = next() else {
        panic!("a change");
    };
    assert_eq!(rested.state, State::Flowing(Flow::Rested));
    assert_eq!(
        next(),
        Output::Failed(Failed_Data {
            session_id: session("s1"),
            failure,
        })
    );
}

#[test]
fn a_subscriber_behind_is_given_a_sessions_newest_alone_and_subscribed_once() {
    let fixture = started_fixture("newest", vec![]);
    let mut next = subscription_waiting(&fixture.codex);
    assert!(matches!(
        next(Duration::from_secs(2)),
        Some(Output::Subscribed(_))
    ));
    // Three changes of one session, none of them taken yet.
    for (tokens, offset) in [(1, 10), (2, 20), (3, 30)] {
        fixture
            .followed
            .send(events(
                vec![Event::PromptSubmitted, Event::ContextSize(Tokens(tokens))],
                offset,
            ))
            .unwrap();
        eventually("applied", || {
            observed(&fixture.codex)[0].tokens == Tokens(tokens)
        });
    }
    let Some(Output::Changed(newest)) = next(Duration::from_secs(2)) else {
        panic!("a change");
    };
    assert_eq!(
        (newest.state, newest.tokens),
        (State::Flowing(Flow::Working), Tokens(3))
    );
    // Nothing else waits: no change before it, and no Subscribed again.
    assert_eq!(next(Duration::from_millis(100)), None);
}

#[test]
fn a_configure_whose_file_cannot_be_written_is_unconfigured_and_changes_nothing() {
    let fixture = fixture("unconfigured", vec![]);
    // What stands where the file is written cannot be renamed over.
    std::fs::create_dir(
        fixture
            .sandbox
            .path()
            .join(codex_harness_nexus_wire::MATRIX_FILE_NAME),
    )
    .expect("a directory in the file's place");
    assert_eq!(
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::FollowTime(Milliseconds(5_000))),
            &fixture.codex,
        ),
        codex_harness::meta::Output::Unconfigured
    );
    // Nothing changed in what the Nexus holds: once its file can be
    // written, the next Configure keeps the Follow time it had.
    std::fs::remove_dir(
        fixture
            .sandbox
            .path()
            .join(codex_harness_nexus_wire::MATRIX_FILE_NAME),
    )
    .expect("the directory taken away");
    codex_harness::meta::Answerable::answer(
        &codex_harness::meta::Input::Configure(Set::Transcripts(Transcripts("/other".into()))),
        &fixture.codex,
    );
    assert_eq!(written(&fixture).configuration.milliseconds, TIME);
}

/// A session as a Matrix kept it when its Nexus last ran: on its socket, in
/// its state, its presence and the offset its rollout was read to.
fn kept(id: &str, path: &str, state: State, presence: Presence, offset: i64) -> Kept {
    Kept {
        observed: Observed {
            session_id: session(id),
            thread_name: thread_name(),
            model: astra(),
            state,
            tokens: Tokens(0),
            presence,
        },
        socket: socket(path),
        directory: Directory("/work".into()),
        offset: Offset(offset),
        work_id_vector: Vec::new(),
    }
}

fn presences(fixture: &Fixture) -> Vec<(String, Presence)> {
    observed(&fixture.codex)
        .into_iter()
        .map(|observed| (observed.session_id.0, observed.presence))
        .collect()
}

#[test]
fn at_its_start_the_nexus_lists_each_socket_then_reads_each_sessions_rows_again() {
    // Kept Up and Down on two sockets when the Nexus last ran.
    let mut matrix = Matrix::of(configuration());
    matrix.sessions.0 = vec![
        kept(
            "s1",
            "/run/codex.sock",
            State::Flowing(Flow::Working),
            Presence::Up,
            10,
        ),
        kept(
            "s2",
            "/run/codex.sock",
            State::Flowing(Flow::Working),
            Presence::Up,
            20,
        ),
        kept(
            "s3",
            "/run/other.sock",
            State::Flowing(Flow::Rested),
            Presence::Down,
            30,
        ),
    ];
    let fixture = fixture_from(
        "begin-listed",
        vec![loaded(&["s1"]), loaded(&["s3"])],
        matrix,
    );
    fixture.codex.begin();
    // Each socket a session is kept on is asked once, and begin returns
    // with every presence set: no input is answered before.
    assert_eq!(
        fixture.scripted.asked(),
        vec![
            Emission::LoadedList(LoadedList {
                server: server("/run/codex.sock")
            }),
            Emission::LoadedList(LoadedList {
                server: server("/run/other.sock")
            }),
        ]
    );
    assert_eq!(
        presences(&fixture),
        vec![
            ("s1".into(), Presence::Up),
            ("s2".into(), Presence::Down),
            ("s3".into(), Presence::Up),
        ]
    );
    // One kept Up that Codex does not hold is Down, and rests.
    assert_eq!(state_of(&fixture, "s2"), Some(State::Flowing(Flow::Rested)));
    // After the lists, each session's rows after the offset written are read
    // again: each is followed from it, the one Down too.
    eventually("three Follows", || fixture.scripted.follows().len() == 3);
    let mut followed: Vec<(SessionId, Offset)> = fixture
        .scripted
        .follows()
        .into_iter()
        .map(|follow| (follow.session_id, follow.offset))
        .collect();
    followed.sort_by(|one, other| one.0 .0.cmp(&other.0 .0));
    assert_eq!(
        followed,
        vec![
            (session("s1"), Offset(10)),
            (session("s2"), Offset(20)),
            (session("s3"), Offset(30))
        ]
    );
    let asked = fixture.scripted.asked.lock().unwrap().clone();
    assert!(matches!(asked[0], Emission::LoadedList(_)));
    assert!(matches!(asked[1], Emission::LoadedList(_)));
    assert!(follows_stay(&fixture, 3));
    // What the lists found is kept in the file.
    let written = MatrixFile::in_state(fixture.sandbox.path())
        .read()
        .expect("a Matrix");
    assert_eq!(
        written
            .sessions
            .0
            .iter()
            .map(|kept| kept.observed.presence.clone())
            .collect::<Vec<_>>(),
        vec![Presence::Up, Presence::Down, Presence::Up]
    );
}

#[test]
fn at_its_start_only_a_socket_that_cannot_be_reached_puts_its_sessions_down() {
    let mut matrix = Matrix::of(configuration());
    matrix.sessions.0 = vec![
        kept(
            "s1",
            "/run/refusing.sock",
            State::Flowing(Flow::Working),
            Presence::Up,
            0,
        ),
        kept(
            "s2",
            "/run/gone.sock",
            State::Flowing(Flow::Working),
            Presence::Up,
            0,
        ),
        kept("s3", "/run/silent.sock", State::Dry, Presence::Up, 0),
        kept("s4", "/run/codex.sock", State::Dry, Presence::Up, 0),
    ];
    let fixture = fixture_from(
        "begin-untold",
        vec![
            // Codex refuses the list; Codex's socket is not reached; the
            // call is made and no answer comes; the last lists its session.
            Ok(Outcome::Listing(Listing_Data::Unlisted(-32601))),
            Err(Unobserved::Rejected(nexus::Rejection::Unadmitted)),
            Err(Unobserved::Unanswered),
            loaded(&["s4"]),
        ],
        matrix,
    );
    fixture.codex.begin();
    assert_eq!(fixture.scripted.asked().len(), 4);
    assert_eq!(
        presences(&fixture),
        vec![
            ("s1".into(), Presence::Up),
            ("s2".into(), Presence::Down),
            ("s3".into(), Presence::Up),
            ("s4".into(), Presence::Up),
        ]
    );
    // As it was, where its socket told nothing; rested, where its socket
    // cannot be reached.
    assert_eq!(
        state_of(&fixture, "s1"),
        Some(State::Flowing(Flow::Working))
    );
    assert_eq!(state_of(&fixture, "s2"), Some(State::Flowing(Flow::Rested)));
    // Every session's rows are read again: those Up followed on, the one
    // Down followed once.
    eventually("four Follows", || fixture.scripted.follows().len() == 4);
    assert!(follows_stay(&fixture, 4));
}

#[test]
fn at_its_start_a_session_down_has_its_rows_read_again_once_then_rests() {
    // Adopted when the Nexus last ran, read once then, and never brought up:
    // its file holds it as it was adopted.
    let mut matrix = Matrix::of(configuration());
    matrix.sessions.0 = vec![kept(
        "old",
        "/run/codex.sock",
        State::Dry,
        Presence::Down,
        0,
    )];
    let fixture = fixture_from("begin-down-read", vec![loaded(&[])], matrix);
    fixture.codex.begin();
    eventually("its Follow", || fixture.scripted.follows().len() == 1);
    assert_eq!(fixture.scripted.follows()[0].offset, Offset(0));
    fixture
        .followed
        .send(events(
            vec![Event::PromptSubmitted, Event::ContextSize(Tokens(7))],
            50,
        ))
        .unwrap();
    eventually("its rows read, and rested", || {
        state_of(&fixture, "old") == Some(State::Flowing(Flow::Rested))
    });
    assert_eq!(observed(&fixture.codex)[0].tokens, Tokens(7));
    assert_eq!(observed(&fixture.codex)[0].presence, Presence::Down);
    // Its harness is down: it is followed no more.
    assert!(follows_stay(&fixture, 1));
}

#[test]
fn at_its_start_a_list_no_translator_took_is_emitted_again_until_one_does() {
    // The translator, started beside the Nexus, does not listen yet: the
    // list is not submitted, twice, and then taken.
    let mut matrix = Matrix::of(configuration());
    matrix.sessions.0 = vec![kept(
        "s1",
        "/run/codex.sock",
        State::Flowing(Flow::Rested),
        Presence::Down,
        5,
    )];
    let fixture = fixture_from(
        "begin-unsubmitted",
        vec![
            Err(Unobserved::Unsubmitted),
            Err(Unobserved::Unsubmitted),
            loaded(&["s1"]),
        ],
        matrix,
    );
    fixture.codex.begin();
    let list = Emission::LoadedList(LoadedList {
        server: server("/run/codex.sock"),
    });
    assert_eq!(
        fixture.scripted.asked(),
        vec![list.clone(), list.clone(), list]
    );
    assert_eq!(presences(&fixture), vec![("s1".into(), Presence::Up)]);
    eventually("its Follow", || fixture.scripted.follows().len() == 1);
    assert_eq!(fixture.scripted.follows()[0].offset, Offset(5));
    // A List is answered as before: one no translator took tells nothing,
    // and its sessions are as they were.
    let listing = fixture_from(
        "list-unsubmitted",
        vec![Err(Unobserved::Unsubmitted)],
        written(&fixture),
    );
    let Output::Listed(listed) = Input::List.answer(&listing.codex) else {
        panic!("a list");
    };
    assert_eq!(listed[0].presence, Presence::Up);
    assert_eq!(listing.scripted.asked().len(), 1);
}

#[test]
fn a_nexus_that_keeps_no_session_emits_nothing_at_its_start() {
    let fixture = fixture("begin-empty", vec![]);
    fixture.codex.begin();
    assert!(fixture.scripted.asked().is_empty());
    assert!(follows_stay(&fixture, 0));
}

#[test]
fn a_follow_time_of_zero_or_less_is_unconfigured_and_changes_nothing() {
    let fixture = started_fixture("follow-time-unkept", vec![]);
    let path = fixture
        .sandbox
        .path()
        .join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    let written = std::fs::read(&path).expect("the file");
    for time in [Milliseconds(0), Milliseconds(-1), Milliseconds(i64::MIN)] {
        assert_eq!(
            codex_harness::meta::Answerable::answer(
                &codex_harness::meta::Input::Configure(Set::FollowTime(time)),
                &fixture.codex,
            ),
            codex_harness::meta::Output::Unconfigured,
            "{time:?}"
        );
    }
    assert_eq!(std::fs::read(&path).expect("the file"), written);
    // The next Follow carries the time kept.
    fixture.followed.send(Following_Data::Quiet).unwrap();
    eventually("the Follow after it", || {
        fixture.scripted.follows().len() == 2
    });
    assert_eq!(fixture.scripted.follows()[1].milliseconds, TIME);
    // The least time above zero is kept.
    assert_eq!(
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::FollowTime(Milliseconds(1))),
            &fixture.codex,
        ),
        codex_harness::meta::Output::Configured(Set::FollowTime(Milliseconds(1)))
    );
}

#[test]
fn a_follow_that_ends_with_no_outcome_in_any_way_takes_its_session_down() {
    for (label, unobserved) in [
        ("unobserved-unsubmitted", Unobserved::Unsubmitted),
        (
            "unobserved-unadmitted",
            Unobserved::Rejected(nexus::Rejection::Unadmitted),
        ),
        (
            "unobserved-undecodable",
            Unobserved::Rejected(nexus::Rejection::Undecodable),
        ),
    ] {
        let fixture = started_fixture(label, vec![]);
        fixture.followed.unobserved(unobserved.clone());
        eventually("its harness down", || {
            observed(&fixture.codex)[0].presence == Presence::Down
        });
        assert!(follows_stay(&fixture, 1), "{unobserved:?}");
        assert_eq!(
            written(&fixture).sessions.0[0].observed.presence,
            Presence::Down
        );
    }
}

#[test]
fn a_follow_that_ends_unfollowed_is_followed_again_by_the_next_configure_transcripts() {
    let fixture = started_fixture("refollow-transcripts", vec![]);
    fixture
        .followed
        .send(Following_Data::Unfollowed(2))
        .unwrap();
    // Its harness still up, it is followed no more, and nothing sooner than
    // an input that touches it follows it again.
    assert!(follows_stay(&fixture, 1));
    assert_eq!(observed(&fixture.codex)[0].presence, Presence::Up);
    let transcripts = Transcripts("/example/codex/sessions".into());
    assert_eq!(
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::Transcripts(transcripts.clone())),
            &fixture.codex,
        ),
        codex_harness::meta::Output::Configured(Set::Transcripts(transcripts.clone()))
    );
    eventually("its Follow again", || fixture.scripted.follows().len() == 2);
    assert_eq!(fixture.scripted.follows()[1].transcripts, transcripts);
    assert!(follows_stay(&fixture, 2));
}

#[test]
fn a_follow_that_ends_unfollowed_is_followed_again_by_a_resume() {
    let fixture = started_fixture("refollow-resume", vec![resumed()]);
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    fixture
        .followed
        .send(Following_Data::Unfollowed(2))
        .unwrap();
    // Its harness still up, it is followed no more, and nothing sooner than
    // an input that touches it follows it again.
    assert!(follows_stay(&fixture, 2));
    assert_eq!(observed(&fixture.codex)[0].presence, Presence::Up);
    assert_eq!(
        Input::Resume(session("s1")).answer(&fixture.codex),
        Output::Resumed
    );
    eventually("its Follow again", || fixture.scripted.follows().len() == 3);
    assert_eq!(fixture.scripted.follows()[2].offset, Offset(10));
    assert_eq!(fixture.scripted.asked().len(), 2);
    assert!(matches!(
        fixture.scripted.asked()[1],
        Emission::ThreadResume(_)
    ));
    assert!(follows_stay(&fixture, 3));
}

#[test]
fn a_follow_that_ends_unfollowed_is_followed_again_by_a_harness_reset_kept() {
    let fixture = started_fixture("refollow-reset-kept", vec![stopped(), resumed()]);
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    fixture
        .followed
        .send(Following_Data::Unfollowed(2))
        .unwrap();
    assert!(follows_stay(&fixture, 2));
    // Working: the reset is kept, and the session followed again, so its
    // next Rested is seen.
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    eventually("its Follow again", || fixture.scripted.follows().len() == 3);
    assert_eq!(fixture.scripted.follows()[2].offset, Offset(10));
    assert_eq!(fixture.scripted.asked().len(), 1);
    fixture
        .followed
        .send(events(vec![Event::TurnEnded], 20))
        .unwrap();
    eventually("the reset", || fixture.scripted.asked().len() == 3);
    let asked = fixture.scripted.asked();
    assert!(matches!(asked[1], Emission::ThreadUnload(_)));
    assert!(matches!(asked[2], Emission::ThreadResume(_)));
}

fn notice() -> Send_Data {
    Send_Data {
        session_id: session("s1"),
        message: codex_harness_nexus_tests::notice("The fix is landed."),
    }
}

fn sent() -> Result<Outcome, Unobserved> {
    Ok(Outcome::Sending(Sending_Data::Sent))
}

#[test]
fn a_kept_reset_waits_out_a_turn_begun_by_sent() {
    let fixture = started_fixture("reset-after-sent", vec![sent(), stopped(), resumed()]);
    let mut next = subscription(&fixture.codex);
    assert!(matches!(next(), Output::Subscribed(_)));
    assert_eq!(Input::Send(notice()).answer(&fixture.codex), Output::Sent);
    // Working from Sent, before the rollout tells it.
    let Output::Changed(working) = next() else {
        panic!("a change");
    };
    assert_eq!(working.state, State::Flowing(Flow::Working));
    // So a reset is kept for the Rested after the turn the Send began, not
    // done on the turn's beginning.
    assert_eq!(
        Input::HarnessReset(session("s1")).answer(&fixture.codex),
        Output::Reset
    );
    assert_eq!(fixture.scripted.asked().len(), 2);
    assert_eq!(written(&fixture).resets.0, vec![session("s1")]);
    // The rollout tells the turn begun, then ended: the reset is due.
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 10))
        .unwrap();
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    assert_eq!(fixture.scripted.asked().len(), 2);
    fixture
        .followed
        .send(events(vec![Event::TurnEnded], 20))
        .unwrap();
    eventually("the reset", || fixture.scripted.asked().len() == 4);
    let asked = fixture.scripted.asked();
    assert!(matches!(asked[2], Emission::ThreadUnload(_)));
    assert!(matches!(asked[3], Emission::ThreadResume(_)));
}

/// A reset at once of the session started, its harness taken down, its
/// bringing up held: the test opens it with the sender returned.
fn reset_held(fixture: &Fixture) -> (Sender<()>, std::thread::JoinHandle<Output>) {
    let opens = fixture
        .scripted
        .hold(|emission| matches!(emission, Emission::ThreadResume(_)));
    let codex = fixture.codex.clone();
    let resetting = std::thread::spawn(move || Input::HarnessReset(session("s1")).answer(&codex));
    eventually("the reset's resume asked", || {
        fixture
            .scripted
            .asked()
            .iter()
            .any(|emission| matches!(emission, Emission::ThreadResume(_)))
    });
    (opens, resetting)
}

/// An input that crosses the reset held, then the reset let go: both
/// answers.
fn crossing(fixture: &Fixture, input: Input) -> (Output, Output) {
    let (opens, resetting) = reset_held(fixture);
    let codex = fixture.codex.clone();
    let crossing = std::thread::spawn(move || input.answer(&codex));
    std::thread::sleep(Duration::from_millis(100));
    opens.send(()).unwrap();
    (
        resetting.join().expect("the reset"),
        crossing.join().expect("the input that crossed it"),
    )
}

/// The kind of each emission answered, but the Follows, as a word, in the
/// order Codex did them.
fn kinds(fixture: &Fixture) -> Vec<&'static str> {
    fixture
        .scripted
        .answered
        .lock()
        .unwrap()
        .iter()
        .map(|emission| match emission {
            Emission::ThreadStart(_) => "start",
            Emission::ThreadUnload(_) => "unload",
            Emission::ThreadResume(_) => "resume",
            Emission::ThreadArchive(_) => "archive",
            Emission::TurnStart(_) => "turn",
            _ => "other",
        })
        .collect()
}

#[test]
fn a_stop_that_crosses_a_reset_holds() {
    let fixture = started_fixture("cross-stop", vec![stopped(), resumed(), stopped()]);
    let (reset, stop) = crossing(&fixture, Input::Stop(session("s1")));
    assert_eq!((reset, stop), (Output::Reset, Output::Stopped));
    // The harness the reset brought up is taken down by the Stop: the
    // session is Down once both are done, in Codex and here.
    assert_eq!(kinds(&fixture), vec!["start", "unload", "resume", "unload"]);
    assert_eq!(observed(&fixture.codex)[0].presence, Presence::Down);
    assert_eq!(
        written(&fixture).sessions.0[0].observed.presence,
        Presence::Down
    );
}

#[test]
fn an_end_that_crosses_a_reset_holds() {
    let fixture = started_fixture(
        "cross-end",
        vec![
            stopped(),
            resumed(),
            Ok(Outcome::Ending(Ending_Data::Ended)),
        ],
    );
    let (reset, end) = crossing(&fixture, Input::End(session("s1")));
    assert_eq!((reset, end), (Output::Reset, Output::Ended));
    assert_eq!(
        kinds(&fixture),
        vec!["start", "unload", "resume", "archive"]
    );
    assert!(observed(&fixture.codex).is_empty());
    assert!(written(&fixture).sessions.0.is_empty());
}

#[test]
fn a_send_that_crosses_a_reset_goes_to_the_harness_brought_up() {
    let fixture = started_fixture("cross-send", vec![stopped(), resumed(), sent()]);
    let (reset, send) = crossing(&fixture, Input::Send(notice()));
    assert_eq!((reset, send), (Output::Reset, Output::Sent));
    // No turn is begun on the harness going down.
    assert_eq!(kinds(&fixture), vec!["start", "unload", "resume", "turn"]);
}
