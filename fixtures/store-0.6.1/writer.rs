//! Writes a store fixture with the Codex Harness Nexus 0.6.1 build
//! (a84a3985633a83b03e18c5628c3579b07ba8cda9), then reads it back.
//!
//! Three sessions are registered, one per Rollout shape, and the
//! configuration is set one setting at a time.

use std::path::PathBuf;

use codex_harness_nexus::{
    FoldPlan, MalformedRecord, Opening, Remembering, Rollout, SessionChange, SessionRecord, Store,
    Watch,
};
use flow::FlowId;
use harness::{
    BackgroundWork, Description, Event, FilePath, Flow, Observed, SessionId, State, Tokens, WorkId,
    WorkKind,
};
use meta_signal_codex_harness_nexus::{
    Capacity, FlowsRoot, IdentityProducer, Set, SessionsDirectories, ThreadDatabases,
};
use signal_codex_harness_nexus::{
    ByteOffset, Changed, Changed_Malformed_Data, Diagnostic, ParseFailure, Transition_Data,
};

fn transition(flow_id: &FlowId, event: Event, state: State) -> Changed {
    Changed::Transition(Transition_Data {
        flow_id: flow_id.clone(),
        event,
        state,
    })
}

fn main() {
    let out = PathBuf::from(std::env::args().nth(1).expect("out dir argument"));
    std::fs::create_dir_all(&out).unwrap();
    let store = Store::open(&out.join("codex-harness.memory")).unwrap();

    // Configuration, one Set per setting.
    let settings = vec![
        Set::FlowsRoot(FlowsRoot("/var/lib/flows".into())),
        Set::IdentityProducer(IdentityProducer("flow-identity-producer".into())),
        Set::SessionsDirectories(SessionsDirectories(vec![FilePath(
            "/home/fixture/.codex/sessions".into(),
        )])),
        Set::ThreadDatabases(ThreadDatabases(vec![FilePath(
            "/home/fixture/.codex/state_5.sqlite".into(),
        )])),
        Set::SubscriberCapacity(Capacity(64)),
    ];
    for set in settings {
        store.configure(set).unwrap();
    }

    // Session 1: watched rollout at offset 4096, working, with one background work and one malformed row.
    let watched_flow = FlowId("a1b2c3".into());
    let working = State::Flowing(Flow::Working);
    let watched = SessionRecord {
        session_id: SessionId("session-watched-0001".into()),
        observed: Observed {
            flow_id: watched_flow.clone(),
            state: working.clone(),
            tokens: Tokens(12345),
            background_work_vector: vec![BackgroundWork {
                work_id: WorkId("work-shell-0001".into()),
                work_kind: WorkKind::Shell,
                description: Description("cargo build --release".into()),
            }],
        },
        rollout: Rollout::Watched(Watch {
            flow_id: watched_flow.clone(),
            file_path: FilePath(
                "/home/fixture/.codex/sessions/2026/12/10/rollout-watched-0001.jsonl".into(),
            ),
            byte_offset: ByteOffset(4096),
        }),
    };
    let malformed_row = MalformedRecord {
        flow_id: watched_flow.clone(),
        byte_offset: ByteOffset(2048),
        parse_failure: ParseFailure::InvalidJson(Diagnostic("expected value at line 1 column 1".into())),
    };
    store
        .commit(FoldPlan {
            session_change: SessionChange::Registered(watched),
            malformed_record_vector: vec![malformed_row],
            changed_vector: vec![
                transition(&watched_flow, Event::Started, working.clone()),
                Changed::Malformed(Changed_Malformed_Data {
                    flow_id: watched_flow.clone(),
                    byte_offset: ByteOffset(2048),
                    parse_failure: ParseFailure::InvalidJson(Diagnostic(
                        "expected value at line 1 column 1".into(),
                    )),
                }),
            ],
        })
        .unwrap();

    // Session 2: pending rollout, rested.
    let pending_flow = FlowId("b4d5e6".into());
    let rested = State::Flowing(Flow::Rested);
    let pending = SessionRecord {
        session_id: SessionId("session-pending-0002".into()),
        observed: Observed {
            flow_id: pending_flow.clone(),
            state: rested.clone(),
            tokens: Tokens(678),
            background_work_vector: vec![],
        },
        rollout: Rollout::Pending(FilePath(
            "/home/fixture/.codex/sessions/2026/12/10/rollout-pending-0002.jsonl".into(),
        )),
    };
    store
        .commit(FoldPlan {
            session_change: SessionChange::Registered(pending),
            malformed_record_vector: vec![],
            changed_vector: vec![transition(&pending_flow, Event::Resumed, rested)],
        })
        .unwrap();

    // Session 3: unlocated rollout, ended.
    let unlocated_flow = FlowId("c7f8a9".into());
    let unlocated = SessionRecord {
        session_id: SessionId("session-unlocated-0003".into()),
        observed: Observed {
            flow_id: unlocated_flow.clone(),
            state: State::Ended,
            tokens: Tokens(0),
            background_work_vector: vec![],
        },
        rollout: Rollout::Unlocated,
    };
    store
        .commit(FoldPlan {
            session_change: SessionChange::Registered(unlocated),
            malformed_record_vector: vec![],
            changed_vector: vec![],
        })
        .unwrap();

    let sessions = store.recall_all().unwrap();
    let configuration = store.configuration().unwrap();
    std::fs::write(
        out.join("readback.txt"),
        format!("{sessions:#?}\n{configuration:#?}\n"),
    )
    .unwrap();
}
