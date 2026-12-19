//! A List against a real socket: the Nexus (`Codex`) over the translator's own
//! `LoadedList` emission, run against a fake app-server that is reached and
//! then is slow or refuses, or that cannot be reached at all. Only a socket
//! whose connect itself fails is `Unadmitted`, and its sessions go Down;
//! every failure after the socket is reached is `Unanswered`, or Codex's own
//! refusal with its code, and its sessions stay as they were. Each scenario's
//! sockets and Matrix file are in sandboxes of their own.

use capsule::signal::{Directory, Latests, Milliseconds, Model, SextupleEffort};
use codex_harness::emission::{Emission, Listing_Data, LoadedList_Data, Outcome};
use codex_harness::matrix::{Configuration, Kept};
use codex_harness::signal::{Answerable, Input, Observed, Output, Presence, Server, Socket};
use codex_harness_nexus::{Codex, Emitter};
use codex_harness_nexus_tests::app_server::{FailingServer, FakeServer, Handshake};
use codex_harness_nexus_tests::Sandbox;
use codex_harness_nexus_wire::matrix_file::{Matrix, MatrixFile};
use codex_harness_nexus_wire::ValidAdmission;
use harness::{Flow, Offset, SessionId, State, Tokens, Transcripts};
use loom::{Aspect, Domain, Faculty, ThreadName};
use nexus::{Rejection, Unobserved};
use serde_json::{json, Value};
use std::time::Duration;
use translator_contract::Emittable;

/// How long a call may take: shorter than every delay the fake servers make.
const TIME: Milliseconds = Milliseconds(1_000);

/// How long a fake server holds back what it answers late: past `TIME`.
const LATE: Duration = Duration::from_millis(2_500);

/// The emitter of a Nexus that is only asked to List: the translator's own
/// `LoadedList` emission, as the translator makes it against the socket.
struct Listing;

impl Emitter for Listing {
    fn emit(&self, emission: Emission) -> Result<Outcome, Unobserved> {
        match emission {
            Emission::LoadedList(list) => list.emit().map(Outcome::Listing),
            other => panic!("only a List is asked here: {other:?}"),
        }
    }
}

fn admission() -> ValidAdmission {
    ValidAdmission {
        deadline: Duration::from_secs(1),
        frame_capacity: 1 << 20,
        retry_delay: Duration::from_millis(5),
    }
}

/// A session a Matrix kept: working, on the socket, in the presence given.
fn kept(id: &str, socket: &str, presence: Presence) -> Kept {
    Kept {
        observed: Observed {
            session_id: SessionId(id.into()),
            thread_name: ThreadName {
                domain: Domain("Test".into()),
                aspect: Aspect::Somatic(Faculty("Code".into())),
            },
            model: Model::Astra(SextupleEffort::Medium),
            state: State::Flowing(Flow::Working),
            tokens: Tokens(0),
            presence,
        },
        socket: Socket(socket.into()),
        directory: Directory("/work".into()),
        offset: Offset(0),
        work_id_vector: Vec::new(),
    }
}

/// A Nexus that keeps one session Up and one Down on the socket, and the
/// sandbox its Matrix file is in.
fn nexus(label: &str, socket: &str) -> (Codex<Listing>, Sandbox) {
    let sandbox = Sandbox::new(&format!("listing-{label}"));
    let mut matrix = Matrix::of(Configuration {
        server: Server {
            socket: Socket(socket.into()),
            milliseconds: TIME,
        },
        transcripts: Transcripts("/sessions".into()),
        latests: Latests(Vec::new()),
        milliseconds: TIME,
    });
    matrix.sessions.0 = vec![
        kept("up", socket, Presence::Up),
        kept("down", socket, Presence::Down),
    ];
    let codex = Codex::new(
        matrix,
        MatrixFile::in_state(sandbox.path()),
        Listing,
        admission(),
    );
    (codex, sandbox)
}

/// What a List tells of each session: its presence and its state.
fn listed(codex: &Codex<Listing>) -> Vec<(String, Presence, State)> {
    match Input::List.answer(codex) {
        Output::Listed(sessions) => sessions
            .into_iter()
            .map(|observed| (observed.session_id.0, observed.presence, observed.state))
            .collect(),
        other => panic!("a list: {other:?}"),
    }
}

/// The sessions as `nexus` kept them, which a List leaves where the socket
/// told nothing.
fn as_they_were() -> Vec<(String, Presence, State)> {
    vec![
        ("up".into(), Presence::Up, State::Flowing(Flow::Working)),
        ("down".into(), Presence::Down, State::Flowing(Flow::Working)),
    ]
}

/// The server, called within `TIME`.
fn within(socket: &std::path::Path) -> Server {
    Server {
        socket: Socket(socket.to_string_lossy().into_owned()),
        milliseconds: TIME,
    }
}

/// A List of the socket that is reached and then fails after the handshake
/// way given is `Unanswered`, and a Nexus's List leaves its sessions as they
/// were.
fn reached_and_unanswered(label: &str, handshake: Handshake) {
    let failing = FailingServer::new(handshake);
    let server = within(&failing.socket_path());
    assert_eq!(
        LoadedList_Data {
            server: server.clone()
        }
        .emit(),
        Err(Unobserved::Unanswered),
        "{label}"
    );
    let (codex, _sandbox) = nexus(label, &server.socket.0);
    assert_eq!(listed(&codex), as_they_were(), "{label}");
}

#[test]
fn a_list_on_a_socket_whose_initialize_is_late_is_unanswered_and_its_sessions_stay() {
    reached_and_unanswered("initialize-late", Handshake::InitializeLate(LATE));
}

#[test]
fn a_list_on_a_socket_that_refuses_the_upgrade_is_unanswered_and_its_sessions_stay() {
    reached_and_unanswered("upgrade-refused", Handshake::UpgradeRefused);
}

#[test]
fn a_list_whose_deadline_is_spent_in_the_handshake_is_unanswered_and_its_sessions_stay() {
    reached_and_unanswered("upgrade-late", Handshake::UpgradeLate(LATE));
}

#[test]
fn a_list_whose_initialize_codex_refuses_is_unlisted_with_its_code_and_its_sessions_stay() {
    let failing = FailingServer::new(Handshake::InitializeRefused(-32600));
    let server = within(&failing.socket_path());
    assert_eq!(
        LoadedList_Data {
            server: server.clone()
        }
        .emit(),
        Ok(Listing_Data::Unlisted(-32600))
    );
    let (codex, _sandbox) = nexus("initialize-refused", &server.socket.0);
    assert_eq!(listed(&codex), as_they_were());
}

#[test]
fn a_list_whose_second_page_is_slow_is_unanswered_and_its_sessions_stay() {
    // The first page comes at once and names a second; the second comes after
    // the emission's time.
    let fake = FakeServer::new(
        Box::new(|method, params| match method {
            "thread/loaded/list" => match params.get("cursor").and_then(Value::as_str) {
                None => Ok(json!({ "data": ["up"], "nextCursor": "page" })),
                Some(_) => {
                    std::thread::sleep(LATE);
                    Ok(json!({ "data": ["down"], "nextCursor": null }))
                }
            },
            _ => Err(-32601),
        }),
        None,
    );
    let server = within(&fake.socket_path());
    assert_eq!(
        LoadedList_Data {
            server: server.clone()
        }
        .emit(),
        Err(Unobserved::Unanswered)
    );
    let (codex, _sandbox) = nexus("page-two-slow", &server.socket.0);
    assert_eq!(listed(&codex), as_they_were());
}

#[test]
fn control_a_list_on_a_socket_that_cannot_be_connected_to_is_unadmitted_and_its_sessions_go_down() {
    let sandbox = Sandbox::new("listing-nobody");
    let socket = sandbox.path().join("codex.sock");
    let server = within(&socket);
    assert_eq!(
        LoadedList_Data {
            server: server.clone()
        }
        .emit(),
        Err(Unobserved::Rejected(Rejection::Unadmitted))
    );
    let (codex, _sandbox) = nexus("nobody", &server.socket.0);
    // The session that was Up goes Down, and rested, where nothing is
    // loaded; the one already Down is as it was.
    assert_eq!(
        listed(&codex),
        vec![
            ("up".into(), Presence::Down, State::Flowing(Flow::Rested)),
            ("down".into(), Presence::Down, State::Flowing(Flow::Working)),
        ]
    );
}
