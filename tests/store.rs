//! A store written by the Codex Harness Nexus 0.6.1 build
//! (a84a3985633a83b03e18c5628c3579b07ba8cda9), kept in
//! `fixtures/store-0.6.1/`. `writer.rs` there is the program that wrote it,
//! and `readback.txt` is what that build printed reading it back: the
//! `{:#?}` of its sessions, then of its configuration.

use std::fs;
use std::path::PathBuf;

use codex_harness_nexus::{
    Familial as _, InstalledHomes, MalformedRecord, Opening as _, Remembering as _, Rollout,
    SessionRecord, Store, StoredConfiguration, StoredHooks, Watch,
};
use flow::FlowId;
use harness::{
    BackgroundWork, Description, FilePath, Flow, Observed, SessionId, State, Tokens, WorkId,
    WorkKind,
};
use memory_engine::{Engine, EngineOpen, QueryPlan, SchemaVersion};
use meta_signal_codex_harness_nexus::{
    Configuration, FlowsRoot, HookConfiguration, Hooks, IdentityProducer, Installations,
    SessionsDirectories, ThreadDatabases,
};
use signal_codex_harness_nexus::{ByteOffset, Diagnostic, ParseFailure, SubscriberCapacity};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join("store-0.6.1")
        .join(name)
}

/// The three sessions `writer.rs` registered, one per Rollout shape.
fn written_sessions() -> Vec<SessionRecord> {
    let watched_flow = FlowId("a1b2c3".into());
    let watched = SessionRecord {
        session_id: SessionId("session-watched-0001".into()),
        observed: Observed {
            flow_id: watched_flow.clone(),
            state: State::Flow(Flow::Working),
            tokens: Tokens(12345),
            background_work_vector: vec![BackgroundWork {
                work_id: WorkId("work-shell-0001".into()),
                work_kind: WorkKind::Shell,
                description: Description("cargo build --release".into()),
            }],
        },
        rollout: Rollout::Watch(Watch {
            flow_id: watched_flow,
            file_path: FilePath(
                "/home/fixture/.codex/sessions/2026/12/10/rollout-watched-0001.jsonl".into(),
            ),
            byte_offset: ByteOffset(4096),
        }),
    };
    let pending = SessionRecord {
        session_id: SessionId("session-pending-0002".into()),
        observed: Observed {
            flow_id: FlowId("b4d5e6".into()),
            state: State::Flow(Flow::Rested),
            tokens: Tokens(678),
            background_work_vector: vec![],
        },
        rollout: Rollout::Pending(FilePath(
            "/home/fixture/.codex/sessions/2026/12/10/rollout-pending-0002.jsonl".into(),
        )),
    };
    let unlocated = SessionRecord {
        session_id: SessionId("session-unlocated-0003".into()),
        observed: Observed {
            flow_id: FlowId("c7f8a9".into()),
            state: State::Ended,
            tokens: Tokens(0),
            background_work_vector: vec![],
        },
        rollout: Rollout::Unlocated,
    };
    vec![watched, pending, unlocated]
}

/// The malformed row `writer.rs` committed with the watched session.
fn written_malformed_record() -> MalformedRecord {
    MalformedRecord {
        flow_id: FlowId("a1b2c3".into()),
        byte_offset: ByteOffset(2048),
        parse_failure: ParseFailure::InvalidJson(Diagnostic(
            "expected value at line 1 column 1".into(),
        )),
    }
}

/// The configuration `writer.rs` set, one setting at a time.
fn written_configuration() -> Configuration {
    Configuration {
        text_budget_option: None,
        flows_root_option: Some(FlowsRoot("/var/lib/flows".into())),
        identity_producer_option: Some(IdentityProducer("flow-identity-producer".into())),
        sessions_directories_option: Some(SessionsDirectories(vec![FilePath(
            "/home/fixture/.codex/sessions".into(),
        )])),
        thread_databases_option: Some(ThreadDatabases(vec![FilePath(
            "/home/fixture/.codex/state_5.sqlite".into(),
        )])),
        subscriber_capacity_option: Some(SubscriberCapacity(64)),
    }
}

#[test]
fn a_store_written_by_the_0_6_1_build_opens_in_this_build_and_reads_back_the_same() {
    // The store is opened in a copy, never in place.
    let directory = tempfile::tempdir().unwrap();
    let copy = directory.path().join("codex-harness.memory");
    fs::copy(fixture("codex-harness.memory"), &copy).unwrap();

    let store = Store::open(&copy).unwrap();
    let mut sessions = store.recall_all().unwrap();
    let configuration = store.configuration().unwrap();

    let mut written = written_sessions();
    sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
    written.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
    assert_eq!(sessions, written);
    assert_eq!(configuration, written_configuration());

    // What the old build printed, byte for byte, in the order it joined them.
    let readback = fs::read_to_string(fixture("readback.txt")).unwrap();
    assert_eq!(format!("{sessions:#?}\n{configuration:#?}\n"), readback);
}

#[test]
fn a_store_written_by_the_0_6_1_build_holds_no_hook_in_this_build() {
    // The store is opened in a copy, never in place.
    let directory = tempfile::tempdir().unwrap();
    let copy = directory.path().join("codex-harness.memory");
    fs::copy(fixture("codex-harness.memory"), &copy).unwrap();

    // The 0.6.1 build kept no hook family; this build's hooks are the empty
    // default: no hook, no client, no homes, no executable, no installation.
    let store = Store::open(&copy).unwrap();
    assert_eq!(
        store.hooks().unwrap(),
        StoredHooks {
            hook_configuration: HookConfiguration {
                hooks: Hooks(vec![]),
                hook_client_option: None,
                codex_homes_option: None,
                codex_executable_option: None,
            },
            installed_homes: InstalledHomes(vec![]),
            installations: Installations(vec![]),
        }
    );
}

#[test]
fn the_malformed_family_of_a_store_written_by_the_0_6_1_build_holds_the_one_row_written() {
    // The store is opened in a copy, never in place.
    let directory = tempfile::tempdir().unwrap();
    let copy = directory.path().join("codex-harness.memory");
    fs::copy(fixture("codex-harness.memory"), &copy).unwrap();

    // codex-harness-nexus has no public read of malformed rows, so the engine is
    // opened as `Store::open` does (crates/codex-harness-nexus/src/store.rs):
    // its SCHEMA_VERSION is private, taken here as 1, and the three families
    // are declared through the exported `Familial` descriptors.
    let mut engine = Engine::open(
        EngineOpen::new(&copy, SchemaVersion::new(1))
            .with_family(&SessionRecord::descriptor())
            .with_family(&MalformedRecord::descriptor())
            .with_family(&StoredConfiguration::descriptor()),
    )
    .unwrap();
    engine.register_table(SessionRecord::descriptor()).unwrap();
    let malformed = engine
        .register_table(MalformedRecord::descriptor())
        .unwrap();
    engine
        .register_table(StoredConfiguration::descriptor())
        .unwrap();

    let snapshot = engine.match_records(QueryPlan::all(malformed)).unwrap();
    assert_eq!(snapshot.records(), [written_malformed_record()].as_slice());
}
