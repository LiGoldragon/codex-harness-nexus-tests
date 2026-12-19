//! The Codex Harness Nexus's bodies, through the public surface of
//! `codex-harness-nexus`: the Matrix answering the public and the meta signal
//! over an emitter that answers from a script and keeps what it was asked,
//! its loops read through `Codex::sessions_followed`. Each scenario keeps its
//! Matrix file in a sandbox of its own.

use capsule::signal::{
    Directory, Latest, Latests, Milliseconds, Model, ModelId, QuintupleEffort, SextupleEffort,
};
use codex_harness::emission::{
    Emission, Ending_Data, Follow_Data, Following_Data, Following_Data_Followed_Data,
    Interrupting_Data, Listing_Data, LoadedList_Data, Metering_Data, Outcome, RateLimitsRead_Data,
    Redeeming_Data, ResetConsume_Data, Resuming_Data, Sending_Data, Starting_Data, Stopping_Data,
    ThreadArchive_Data, ThreadResume_Data, ThreadStart_Data, ThreadUnload_Data, TurnStart_Data,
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
/// sender is gone is unobserved.
struct Scripted {
    asked: Mutex<Vec<Emission>>,
    answers: Mutex<VecDeque<Result<Outcome, Unobserved>>>,
    follows: Mutex<Receiver<Following_Data>>,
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
                Ok(followed) => Ok(Outcome::Following(followed)),
                Err(_) => Err(Unobserved::Unanswered),
            };
        }
        script
            .answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("an answer was scripted for each emission")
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

    fn follows(&self) -> Vec<Follow_Data> {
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
    followed: Sender<Following_Data>,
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
        answers: Mutex::new(answers.into()),
        follows: Mutex::new(follows),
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
        followed,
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

fn state_of(fixture: &Fixture, id: &str) -> Option<State> {
    fixture
        .codex
        .observed()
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
        vec![Emission::ThreadStart(ThreadStart_Data {
            server: server("/run/codex.sock"),
            directory: Directory("/work".into()),
            model: astra(),
            model_id: ModelId("Astra(Low)-id".into()),
        })]
    );
    // The id of the model's Latest, whatever the effort the model carries.
    assert_eq!(
        fixture.scripted.follows(),
        vec![Follow_Data {
            transcripts: Transcripts("/sessions".into()),
            session_id: session("s1"),
            offset: Offset(0),
            milliseconds: TIME,
        }]
    );
    assert_eq!(
        fixture.codex.observed(),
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
    let kept = MatrixFile::in_state(fixture.sandbox.path())
        .read()
        .expect("the file");
    assert_eq!(kept, fixture.codex.matrix());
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
    assert!(fixture.codex.observed().is_empty());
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
        assert!(fixture.codex.matrix().resets.0.is_empty());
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
    assert!(fixture.codex.matrix().resets.0.is_empty());
    assert_eq!(fixture.codex.observed()[0].presence, Presence::Down);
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
    assert!(fixture.codex.observed().is_empty());
    assert!(fixture.scripted.follows().is_empty());
}

#[test]
fn an_emission_that_went_unobserved_is_the_answer() {
    let fixture = fixture("unobserved", vec![Err(Unobserved::Unanswered)]);
    assert_eq!(
        Input::Start(start()).answer(&fixture.codex),
        Output::Unobserved(Unobserved::Unanswered)
    );
    assert!(fixture.codex.observed().is_empty());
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
    let observed = fixture.codex.observed();
    assert_eq!(observed[0].presence, Presence::Down);
    assert_eq!(observed[0].state, State::Dry);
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
    assert_eq!(fixture.codex.observed()[0].tokens, Tokens(131_540));
    assert_eq!(fixture.codex.matrix().sessions.0[0].offset, Offset(900));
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
            message: message::signal::Message::Notice("x".into()),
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
    assert_eq!(fixture.codex.observed()[0].tokens, Tokens(48_210));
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
    assert_eq!(
        MatrixFile::in_state(fixture.sandbox.path())
            .read()
            .unwrap()
            .sessions
            .0[0]
            .offset,
        Offset(200)
    );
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
    assert_eq!(
        fixture.codex.matrix().sessions.0[0].work_id_vector,
        vec![harness::WorkId("b1".into())]
    );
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
        Emission::ThreadUnload(ThreadUnload_Data {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
        })
    );
    let observed = fixture.codex.observed();
    assert_eq!(observed[0].presence, Presence::Down);
    assert_eq!(observed[0].state, State::Flowing(Flow::Rested));
    // The Follow that was outstanding answers late, and is dropped
    // unread: what it told is read again from the offset kept.
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 99))
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(state_of(&fixture, "s1"), Some(State::Flowing(Flow::Rested)));
    assert_eq!(fixture.codex.matrix().sessions.0[0].offset, Offset(10));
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
        Emission::ThreadResume(ThreadResume_Data {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
            model: astra(),
            model_id: ModelId("Astra(Low)-id".into()),
        })
    );
    assert_eq!(fixture.codex.observed()[0].presence, Presence::Up);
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
    let message = message::signal::Message::Notice("The fix is landed.".into());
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
    let message = message::signal::Message::Notice("The fix is landed.".into());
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
        Emission::TurnStart(TurnStart_Data {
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
    assert!(fixture.codex.matrix().resets.0.is_empty());
    // Its harness is up as it was, and its one Follow is still the one.
    assert_eq!(fixture.codex.observed()[0].presence, Presence::Up);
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
    assert_eq!(fixture.codex.matrix().resets.0, vec![session("s1")]);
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
    assert!(fixture.codex.matrix().resets.0.is_empty());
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
    assert!(fixture.codex.matrix().resets.0.is_empty());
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
        Emission::ThreadArchive(ThreadArchive_Data {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
        })
    );
    assert!(fixture.codex.observed().is_empty());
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
            Emission::LoadedList(LoadedList_Data {
                server: server("/run/codex.sock")
            }),
            Emission::LoadedList(LoadedList_Data {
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
fn a_server_that_cannot_be_listed_lists_nothing_and_the_others_are_answered() {
    let fixture = fixture(
        "list-unlisted",
        vec![
            started("s1"),
            started("s2"),
            started("s3"),
            Ok(Outcome::Listing(Listing_Data::Unlisted(9))),
            Err(Unobserved::Unsubmitted),
            Ok(Outcome::Listing(Listing_Data::Loaded(vec![session("s3")]))),
        ],
    );
    let configure = |path| {
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::Server(server(path))),
            &fixture.codex,
        )
    };
    Input::Start(start()).answer(&fixture.codex);
    configure("/run/gone.sock");
    Input::Start(start()).answer(&fixture.codex);
    configure("/run/other.sock");
    Input::Start(start()).answer(&fixture.codex);
    eventually("the three Follows", || {
        fixture.scripted.follows().len() == 3
    });
    let mut next = subscription(&fixture.codex);
    assert!(matches!(next(), Output::Subscribed(_)));
    let listed = Input::List.answer(&fixture.codex);
    let Output::Listed(listed) = listed else {
        panic!("a list: {listed:?}");
    };
    assert_eq!(
        listed
            .iter()
            .map(|observed| (observed.session_id.0.as_str(), observed.presence.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("s1", Presence::Down),
            ("s2", Presence::Down),
            ("s3", Presence::Up)
        ]
    );
    assert_eq!(fixture.scripted.asked().len(), 6);
    assert!(!fixture.codex.sessions_followed().contains(&session("s1")));
    assert!(!fixture.codex.sessions_followed().contains(&session("s2")));
    // Their going Down is published as any change is.
    for id in ["s1", "s2"] {
        let Output::Changed(changed) = next() else {
            panic!("a change");
        };
        assert_eq!(
            (changed.session_id, changed.presence),
            (session(id), Presence::Down)
        );
    }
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
    drop(std::mem::replace(&mut fixture.followed, channel().0));
    let Output::Changed(changed) = next() else {
        panic!("a change");
    };
    assert_eq!(changed.presence, Presence::Down);
    assert_eq!(changed.state, State::Flowing(Flow::Rested));
    assert!(fixture.codex.sessions_followed().is_empty());
    assert_eq!(
        Input::Send(Send_Data {
            session_id: session("s1"),
            message: message::signal::Message::Notice("anything".into()),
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
    assert!(fixture.codex.sessions_followed().is_empty());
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
        fixture.codex.observed()[0].presence == Presence::Down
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
    assert!(fixture.codex.matrix().resets.0.is_empty());
    eventually("its loop ends", || {
        fixture.codex.sessions_followed().is_empty()
    });
    let written = MatrixFile::in_state(fixture.sandbox.path()).read().unwrap();
    assert_eq!(written.sessions.0[0].observed.presence, Presence::Down);
    assert!(written.resets.0.is_empty());
}

#[test]
fn a_reset_due_whose_model_has_no_latest_is_told_and_not_dropped_unsaid() {
    // A Matrix kept by a Nexus whose Luna had a Latest, opened under a
    // configuration that has none: its session rests, its reset kept.
    let mut matrix = matrix_of_luna(State::Flowing(Flow::Rested));
    matrix.resets.0.push(session("s1"));
    let observed = matrix.sessions.0[0].observed.clone();
    let fixture = fixture_from("due-unlaunchable", vec![], matrix);
    fixture.codex.begin();
    eventually("its Follow", || fixture.scripted.follows().len() == 1);
    let mut next = subscription_waiting(&fixture.codex);
    assert!(matches!(
        next(Duration::from_secs(2)),
        Some(Output::Subscribed(_))
    ));
    // Rows that change nothing: the reset is due, and cannot be done.
    fixture.followed.send(events(vec![], 20)).unwrap();
    // The session's Changed tells it, though nothing of it changed:
    // nothing is emitted, and the reset is kept no more.
    assert_eq!(
        next(Duration::from_secs(2)),
        Some(Output::Changed(observed))
    );
    assert!(fixture.scripted.asked().is_empty());
    assert!(fixture.codex.matrix().resets.0.is_empty());
    assert!(MatrixFile::in_state(fixture.sandbox.path())
        .read()
        .unwrap()
        .resets
        .0
        .is_empty());
}

#[test]
fn rows_that_move_only_the_offset_are_written_with_the_next_change() {
    let fixture = started_fixture("offset-only", vec![]);
    let written = || {
        MatrixFile::in_state(fixture.sandbox.path())
            .read()
            .unwrap()
            .sessions
            .0[0]
            .offset
    };
    fixture.followed.send(events(vec![], 80)).unwrap();
    eventually("the second Follow", || {
        fixture.scripted.follows().len() == 2
    });
    // Held, but the file is not written for that alone.
    assert_eq!(fixture.codex.matrix().sessions.0[0].offset, Offset(80));
    assert_eq!(written(), Offset(0));
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 120))
        .unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    assert_eq!(written(), Offset(120));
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
        Emission::RateLimitsRead(RateLimitsRead_Data {
            server: server("/run/codex.sock")
        })
    );
    assert_eq!(
        fixture.scripted.asked()[2],
        Emission::ResetConsume(ResetConsume_Data {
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
    assert_eq!(opened, fixture.codex.observed());
    fixture
        .followed
        .send(events(
            vec![Event::PromptSubmitted, Event::ContextSize(Tokens(7))],
            5,
        ))
        .unwrap();
    // Both changes of the one session, told before the subscriber took
    // either: it is given the newest alone.
    let Output::Changed(changed) = next() else {
        panic!("a change");
    };
    assert_eq!(
        (changed.state, changed.tokens),
        (State::Flowing(Flow::Working), Tokens(7))
    );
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
    let fixture = fixture("configure", vec![]);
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
    let matrix = fixture.codex.matrix();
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
    assert_eq!(
        MatrixFile::in_state(fixture.sandbox.path()).read().unwrap(),
        matrix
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
        Emission::ThreadUnload(ThreadUnload_Data {
            server: server("/run/codex.sock"),
            session_id: session("s1"),
        })
    );
}

#[test]
fn a_nexus_that_starts_again_keeps_its_sessions_and_follows_those_that_were_up() {
    let fixture = started_fixture("restart", vec![]);
    fixture
        .followed
        .send(events(vec![Event::PromptSubmitted], 33))
        .unwrap();
    eventually("working", || {
        state_of(&fixture, "s1") == Some(State::Flowing(Flow::Working))
    });
    eventually("its next Follow", || fixture.scripted.follows().len() == 2);
    let matrix = MatrixFile::in_state(fixture.sandbox.path())
        .read()
        .expect("a Matrix");
    let (_followed, follows) = channel();
    let again = Arc::new(Scripted {
        asked: Mutex::new(Vec::new()),
        answers: Mutex::new(VecDeque::new()),
        follows: Mutex::new(follows),
    });
    let codex = Codex::new(
        matrix,
        MatrixFile::in_state(fixture.sandbox.path()),
        ScriptedEmitter(Arc::clone(&again)),
        admission(),
    );
    assert_eq!(codex.observed(), fixture.codex.observed());
    codex.begin();
    eventually("its Follow", || again.follows().len() == 1);
    assert_eq!(again.follows()[0].offset, Offset(33));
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
    let before = fixture.codex.matrix();
    fixture.followed.send(Following_Data::Quiet).unwrap();
    eventually("the Follow after it", || {
        fixture.scripted.follows().len() == 2
    });
    // Nothing changed, no offset was kept, and the file was not written.
    assert_eq!(fixture.scripted.follows()[1], fixture.scripted.follows()[0]);
    assert_eq!(fixture.codex.matrix(), before);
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
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(fixture.scripted.follows().len(), 2);
    assert!(fixture.codex.sessions_followed().is_empty());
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
    eventually("its loop ends", || {
        fixture.codex.sessions_followed().is_empty()
    });
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(fixture.scripted.follows().len(), 1);
    assert_eq!(fixture.codex.observed()[0].state, State::Dry);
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
        Emission::ThreadUnload(ThreadUnload_Data {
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
            fixture.codex.observed()[0].tokens == Tokens(tokens)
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
    let before = fixture.codex.matrix();
    assert_eq!(
        codex_harness::meta::Answerable::answer(
            &codex_harness::meta::Input::Configure(Set::FollowTime(Milliseconds(5_000))),
            &fixture.codex,
        ),
        codex_harness::meta::Output::Unconfigured
    );
    assert_eq!(fixture.codex.matrix(), before);
}
