//! The Matrix and the file it is kept in, through the public surface of
//! `codex-harness-nexus-wire`: what is written is what is read, what changes
//! beyond the rows, a file of an earlier format refused, and the first
//! Matrix created only where there is none. Each scenario on the filesystem
//! is in a sandbox of its own.

use capsule::signal::{
    Latest, Latests, Milliseconds, Model, ModelId, QuintupleEffort, SextupleEffort,
};
use codex_harness::matrix::{Configuration, Kept};
use codex_harness::signal::{Observed, Presence, Server, Socket};
use codex_harness::Time;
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
    // Nothing of its own is left beside the file.
    assert_eq!(names(directory), vec![MATRIX_FILE_NAME.to_owned()]);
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
    assert_eq!(names(directory), vec![MATRIX_FILE_NAME.to_owned()]);
}

#[test]
fn a_matrix_that_moved_only_its_rows_is_not_changed_beyond_them() {
    let mut written = matrix(every());
    written.sessions.0.push(kept());
    // A row moves the offset, the state, the tokens and the work in flight:
    // none of it is what cannot be read again.
    let mut held = written.clone();
    held.sessions.0[0].offset = Offset(4096);
    held.sessions.0[0].work_id_vector.push(WorkId("b2".into()));
    held.sessions.0[0].observed.tokens = Tokens(60_000);
    held.sessions.0[0].observed.state = State::Flowing(harness::Flow::Working);
    assert!(!held.changed_beyond_rows(&written));
    // A session's harness up or down, its socket, its directory, a reset kept
    // or done, a Configure, a session kept or kept no more: each is.
    let mut down = held.clone();
    down.sessions.0[0].observed.presence = Presence::Down;
    assert!(down.changed_beyond_rows(&written));
    let mut moved = held.clone();
    moved.sessions.0[0].socket = Socket("/example/run/other.sock".into());
    assert!(moved.changed_beyond_rows(&written));
    let mut elsewhere = held.clone();
    elsewhere.sessions.0[0].directory = capsule::signal::Directory("/elsewhere".into());
    assert!(elsewhere.changed_beyond_rows(&written));
    let mut another = held.clone();
    another.sessions.0[0].observed.session_id = SessionId("another".into());
    assert!(another.changed_beyond_rows(&written));
    let mut waiting = held.clone();
    waiting.resets.0.push(SessionId("other".into()));
    assert!(waiting.changed_beyond_rows(&written));
    let mut configured = held.clone();
    configured.configuration.server.milliseconds = Milliseconds(5_000);
    assert!(configured.changed_beyond_rows(&written));
    let mut timed = held.clone();
    timed.configuration.milliseconds = Milliseconds(5_000);
    assert!(timed.changed_beyond_rows(&written));
    assert!(matrix(every()).changed_beyond_rows(&written));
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

/// A Matrix whose Follow time is the one given.
fn matrix_following(milliseconds: i64) -> Matrix {
    let mut held = matrix(every());
    held.configuration.milliseconds = Milliseconds(milliseconds);
    held
}

#[test]
fn a_matrix_whose_follow_time_is_zero_or_less_is_not_created_and_nothing_is_written() {
    let sandbox = Sandbox::new("matrix-unfollowable-created");
    let directory = sandbox.path();
    let file = MatrixFile::in_state(directory);
    for milliseconds in [0, -1, i64::MIN] {
        assert!(
            matches!(
                file.create(&matrix_following(milliseconds)),
                Err(MatrixFileError::TimeNotKept { time: Time::Follow, milliseconds: refused, .. })
                    if refused == Milliseconds(milliseconds)
            ),
            "{milliseconds}"
        );
        assert!(names(directory).is_empty(), "{milliseconds}");
    }
    // The least time above zero is kept.
    file.create(&matrix_following(1)).expect("created");
    assert_eq!(file.read().expect("read"), matrix_following(1));
}

#[test]
fn a_file_whose_follow_time_is_zero_or_less_is_not_read_and_left_as_it_is() {
    for milliseconds in [0, -60_000] {
        let sandbox = Sandbox::new(&format!("matrix-unfollowable-read{milliseconds}"));
        let directory = sandbox.path();
        let file = MatrixFile::in_state(directory);
        // As a Nexus of 1.2.1, which kept such a time, wrote it.
        let mut held = matrix_following(milliseconds);
        held.sessions.0.push(kept());
        file.write(&held).expect("written");
        let path = directory.join(MATRIX_FILE_NAME);
        let before = std::fs::read(&path).expect("the file");
        assert!(
            matches!(
                file.read(),
                Err(MatrixFileError::TimeNotKept { time: Time::Follow, milliseconds: refused, .. })
                    if refused == Milliseconds(milliseconds)
            ),
            "{milliseconds}"
        );
        assert_eq!(std::fs::read(&path).expect("the file"), before);
    }
}

/// A Matrix whose Server time is the one given.
fn matrix_calling(milliseconds: i64) -> Matrix {
    let mut held = matrix(every());
    held.configuration.server.milliseconds = Milliseconds(milliseconds);
    held
}

#[test]
fn a_matrix_whose_server_time_is_zero_or_less_is_not_created_and_nothing_is_written() {
    let sandbox = Sandbox::new("matrix-uncallable-created");
    let directory = sandbox.path();
    let file = MatrixFile::in_state(directory);
    for milliseconds in [0, -1, i64::MIN] {
        assert!(
            matches!(
                file.create(&matrix_calling(milliseconds)),
                Err(MatrixFileError::TimeNotKept { time: Time::Server, milliseconds: refused, .. })
                    if refused == Milliseconds(milliseconds)
            ),
            "{milliseconds}"
        );
        assert!(names(directory).is_empty(), "{milliseconds}");
    }
    // The least time above zero is kept.
    file.create(&matrix_calling(1)).expect("created");
    assert_eq!(file.read().expect("read"), matrix_calling(1));
}

#[test]
fn a_file_whose_server_time_is_zero_or_less_is_not_read_and_left_as_it_is() {
    for milliseconds in [0, -60_000] {
        let sandbox = Sandbox::new(&format!("matrix-uncallable-read{milliseconds}"));
        let directory = sandbox.path();
        let file = MatrixFile::in_state(directory);
        // As a Nexus of 1.2.6, which kept such a time, wrote it.
        let mut held = matrix_calling(milliseconds);
        held.sessions.0.push(kept());
        file.write(&held).expect("written");
        let path = directory.join(MATRIX_FILE_NAME);
        let before = std::fs::read(&path).expect("the file");
        assert!(
            matches!(
                file.read(),
                Err(MatrixFileError::TimeNotKept { time: Time::Server, milliseconds: refused, .. })
                    if refused == Milliseconds(milliseconds)
            ),
            "{milliseconds}"
        );
        assert_eq!(std::fs::read(&path).expect("the file"), before);
    }
}

/// Every name in a directory, in order.
fn names(directory: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(directory)
        .expect("the directory")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

/// A file another writer has in the directory, whatever it is called.
const ANOTHER_WRITERS_FILE: &str = "another-writers-file";

#[test]
fn a_first_matrix_leaves_the_files_of_another_writer_as_they_are() {
    let sandbox = Sandbox::new("matrix-create-beside-staging");
    let directory = sandbox.path();
    let file = MatrixFile::in_state(directory);
    // A Nexus writing at the same time: its staging file is there.
    let staging = directory.join(ANOTHER_WRITERS_FILE);
    std::fs::write(&staging, b"the Nexus's bytes in flight").expect("staged");
    let first = matrix(every());
    file.create(&first).expect("created");
    assert_eq!(file.read().expect("read"), first);
    assert_eq!(
        std::fs::read(&staging).expect("the staging file"),
        b"the Nexus's bytes in flight"
    );
    // A file there now: refused before anything of its own is written, and
    // the other's file is still as it was.
    assert!(matches!(
        file.create(&matrix(Vec::new())),
        Err(MatrixFileError::Present { .. })
    ));
    assert_eq!(file.read().expect("read"), first);
    assert_eq!(
        std::fs::read(&staging).expect("the staging file"),
        b"the Nexus's bytes in flight"
    );
    // Nothing of its own is left beside them.
    assert_eq!(
        names(directory),
        vec![ANOTHER_WRITERS_FILE.to_owned(), MATRIX_FILE_NAME.to_owned()]
    );
}

#[test]
fn a_write_stages_in_a_file_of_its_own_and_leaves_what_an_earlier_version_left() {
    let sandbox = Sandbox::new("matrix-write-beside");
    let directory = sandbox.path();
    let file = MatrixFile::in_state(directory);
    // 1.2.5 staged in `<file>.next`: a file it left there is not used, and
    // is not removed.
    let left = directory.join(format!("{MATRIX_FILE_NAME}.next"));
    std::fs::write(&left, b"bytes an earlier version left").expect("left");
    let held = matrix(every());
    file.write(&held).expect("written");
    assert_eq!(file.read().expect("read"), held);
    let again = matrix(Vec::new());
    file.write(&again).expect("written again");
    assert_eq!(file.read().expect("read"), again);
    assert_eq!(
        std::fs::read(&left).expect("the left file"),
        b"bytes an earlier version left"
    );
    assert_eq!(
        names(directory),
        vec![
            MATRIX_FILE_NAME.to_owned(),
            format!("{MATRIX_FILE_NAME}.next")
        ]
    );
    // A directory that is not there is unreachable, and nothing is made.
    let missing = MatrixFile::in_state(&directory.join("absent"));
    assert!(matches!(
        missing.write(&held),
        Err(MatrixFileError::Unreachable { .. })
    ));
    assert!(!directory.join("absent").exists());
}
