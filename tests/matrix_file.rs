//! The Matrix and the file it is kept in, through the public surface of
//! `codex-harness-nexus-wire`: what is written is what is read, what changes
//! beyond the offsets, a file of an earlier format refused, and the first
//! Matrix created only where there is none. Each scenario on the filesystem
//! is in a sandbox of its own.

use capsule::signal::{
    Latest, Latests, Milliseconds, Model, ModelId, QuintupleEffort, SextupleEffort,
};
use codex_harness::matrix::{Configuration, Kept};
use codex_harness::signal::{Observed, Presence, Server, Socket};
use codex_harness_nexus_tests::Sandbox;
use codex_harness_nexus_wire::matrix_file::{Matrix, MatrixFile, MatrixFileError};
use codex_harness_nexus_wire::MATRIX_FILE_NAME;
use harness::{Offset, SessionId, State, Tokens, Transcripts, WorkId};
use loom::{Aspect, Domain, Faculty, ThreadName};
use signal::{ByteViewable, Signalizable};

fn latest(model: Model, id: &str) -> Latest {
    Latest {
        model,
        model_id: ModelId(id.into()),
    }
}

/// One Latest for every variant of Model, each at its own effort.
fn every() -> Vec<Latest> {
    vec![
        latest(Model::Fable(QuintupleEffort::High), "claude-fable-5-2"),
        latest(Model::Opus(QuintupleEffort::Medium), "claude-opus-5-5"),
        latest(Model::Sonnet(QuintupleEffort::Low), "claude-sonnet-5-5"),
        latest(Model::Haiku(QuintupleEffort::Max), "claude-haiku-5-5"),
        latest(Model::Astra(SextupleEffort::Medium), "gpt-6.3-astra"),
        latest(Model::Sol(SextupleEffort::Ultra), "gpt-6.2-sol"),
        latest(Model::Luna(QuintupleEffort::ExtraHigh), "gpt-6-luna"),
        latest(Model::Terra(SextupleEffort::High), "gpt-6.1"),
    ]
}

fn matrix(latests: Vec<Latest>) -> Matrix {
    Matrix::of(Configuration {
        server: Server {
            socket: Socket("/example/run/codex.sock".into()),
            milliseconds: Milliseconds(60_000),
        },
        transcripts: Transcripts("/example/codex/sessions".into()),
        latests: Latests(latests),
        milliseconds: Milliseconds(60_000),
    })
}

fn kept() -> Kept {
    Kept {
        observed: Observed {
            session_id: SessionId("019b2f6e".into()),
            thread_name: ThreadName {
                domain: Domain("Capsule".into()),
                aspect: Aspect::Somatic(Faculty("Code".into())),
            },
            model: Model::Astra(SextupleEffort::Medium),
            state: State::Dry,
            tokens: Tokens(48_210),
            presence: Presence::Up,
        },
        socket: Socket("/example/run/codex.sock".into()),
        directory: capsule::signal::Directory("/home/li/primary".into()),
        offset: Offset(1024),
        work_id_vector: vec![WorkId("b1".into())],
    }
}

#[test]
fn the_matrix_written_is_the_matrix_read_with_its_sessions_and_its_resets() {
    let sandbox = Sandbox::new("matrix-round");
    let directory = sandbox.path();
    let file = MatrixFile::in_state(directory);
    let mut held = matrix(every());
    held.sessions.0.push(kept());
    held.resets.0.push(SessionId("019b2f6e".into()));
    file.write(&held).expect("written");
    assert_eq!(file.read().expect("read"), held);
    assert!(!directory
        .join(format!("{}.next", MATRIX_FILE_NAME))
        .exists());
}

#[test]
fn a_first_matrix_is_created_only_where_there_is_none() {
    let sandbox = Sandbox::new("matrix-create");
    let directory = sandbox.path();
    let file = MatrixFile::in_state(directory);
    let first = matrix(every());
    file.create(&first).expect("created");
    assert_eq!(file.read().expect("read"), first);
    // A file is there: it is not written over, whatever is offered.
    let second = matrix(Vec::new());
    assert!(matches!(
        file.create(&second),
        Err(MatrixFileError::Present { .. })
    ));
    assert_eq!(file.read().expect("read"), first);
    assert!(!directory
        .join(format!("{}.next", MATRIX_FILE_NAME))
        .exists());
}

#[test]
fn a_matrix_that_moved_only_its_offsets_is_not_changed_beyond_them() {
    let mut written = matrix(every());
    written.sessions.0.push(kept());
    let mut held = written.clone();
    held.sessions.0[0].offset = Offset(4096);
    assert!(!held.changed_beyond_offsets(&written));
    let mut worked = held.clone();
    worked.sessions.0[0]
        .work_id_vector
        .push(WorkId("b2".into()));
    assert!(worked.changed_beyond_offsets(&written));
    let mut counted = held.clone();
    counted.sessions.0[0].observed.tokens = Tokens(60_000);
    assert!(counted.changed_beyond_offsets(&written));
    let mut flowing = held.clone();
    flowing.sessions.0[0].observed.state = State::Flowing(harness::Flow::Working);
    assert!(flowing.changed_beyond_offsets(&written));
    let mut down = held.clone();
    down.sessions.0[0].observed.presence = Presence::Down;
    assert!(down.changed_beyond_offsets(&written));
    let mut moved = held.clone();
    moved.sessions.0[0].socket = Socket("/example/run/other.sock".into());
    assert!(moved.changed_beyond_offsets(&written));
    let mut waiting = held.clone();
    waiting.resets.0.push(SessionId("other".into()));
    assert!(waiting.changed_beyond_offsets(&written));
    let mut configured = held.clone();
    configured.configuration.server.milliseconds = Milliseconds(5_000);
    assert!(configured.changed_beyond_offsets(&written));
    let mut timed = held.clone();
    timed.configuration.milliseconds = Milliseconds(5_000);
    assert!(timed.changed_beyond_offsets(&written));
    assert!(matrix(every()).changed_beyond_offsets(&written));
}

#[test]
fn what_is_not_a_matrix_is_not_read() {
    let sandbox = Sandbox::new("matrix-garbage");
    let directory = sandbox.path();
    let file = MatrixFile::in_state(directory);
    assert!(matches!(
        file.read(),
        Err(MatrixFileError::Unreachable { .. })
    ));
    std::fs::write(directory.join(MATRIX_FILE_NAME), b"nothing").expect("written");
    assert!(matches!(
        file.read(),
        Err(MatrixFileError::Unarchived { .. })
    ));
}

#[test]
fn a_variant_written_twice_in_a_configuration_keeps_the_last() {
    let held = matrix(vec![
        latest(Model::Sol(SextupleEffort::Low), "gpt-6.2-sol"),
        latest(Model::Luna(QuintupleEffort::Low), "gpt-6-luna"),
        latest(Model::Sol(SextupleEffort::High), "gpt-6.3-sol"),
    ]);
    assert_eq!(held.configuration.latests.0.len(), 2);
    assert_eq!(
        held.configuration
            .latests
            .model_id_of_model_variant(&Model::Sol(SextupleEffort::Medium)),
        Some(&ModelId("gpt-6.3-sol".into()))
    );
}

/// The Matrix as the 1.1 file kept it: its Server a bare socket, its
/// Latests a list of its own, no Follow time, and each session kept on
/// its Server. Written here only to show it is not read.
mod earlier {
    use capsule::signal::{Directory, Latest};
    use codex_harness::signal::Observed;
    use harness::{Offset, SessionId, Transcripts, WorkId};

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    pub struct Server(pub String);

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    pub struct Configuration {
        pub server: Server,
        pub transcripts: Transcripts,
        pub latest_vector: Vec<Latest>,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    pub struct Kept {
        pub observed: Observed,
        pub server: Server,
        pub directory: Directory,
        pub offset: Offset,
        pub work_id_vector: Vec<WorkId>,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    pub struct Matrix {
        pub configuration: Configuration,
        pub sessions: Vec<Kept>,
        pub resets: Vec<SessionId>,
    }
}

#[test]
fn a_file_of_an_earlier_format_is_refused_and_left_as_it_is() {
    for sessions in [0, 1, 3] {
        let sandbox = Sandbox::new(&format!("matrix-earlier-{sessions}"));
        let directory = sandbox.path();
        let file = MatrixFile::in_state(directory);
        let kept = kept();
        let old = earlier::Matrix {
            configuration: earlier::Configuration {
                server: earlier::Server("/example/run/codex.sock".into()),
                transcripts: Transcripts("/example/codex/sessions".into()),
                latest_vector: every(),
            },
            sessions: (0..sessions)
                .map(|_| earlier::Kept {
                    observed: kept.observed.clone(),
                    server: earlier::Server("/example/run/codex.sock".into()),
                    directory: kept.directory.clone(),
                    offset: kept.offset,
                    work_id_vector: kept.work_id_vector.clone(),
                })
                .collect(),
            resets: vec![SessionId("019b2f6e".into())],
        };
        let archive = old.signalize().expect("archived");
        let path = directory.join(MATRIX_FILE_NAME);
        std::fs::write(&path, archive.bytes()).expect("written");
        assert!(
            matches!(file.read(), Err(MatrixFileError::Unarchived { .. })),
            "{sessions}"
        );
        assert_eq!(std::fs::read(&path).expect("read"), archive.bytes());
    }
}
