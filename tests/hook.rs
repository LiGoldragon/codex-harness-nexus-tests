//! Codex's hook payload as the hook client reads it, through the
//! translator's `HookPayload`: the event's name chooses the hook, the
//! thread's id names its session, a session's start names the rollout it
//! writes when it names one, and a compaction names its trigger. A payload it
//! cannot read is refused typed, naming the field it could not read.
//!
//! Every payload here is synthetic, written with the fields the reader
//! reads, and beside them fields Codex may send that the reader leaves
//! unread.

use codex_harness_translator::{HookInterpretable as _, HookPayload};
use harness::{FilePath, SessionId, Trigger};
use serde_json::{Value, json};
use signal_codex_harness_nexus::{
    FieldPath, Hook, ParseFailure, PostCompact_Data, SessionStart_Data,
};

const SESSION: &str = "01a1e4cb-c2d2-7d91-86ea-0b4c85ce34be";
const ROLLOUT: &str = "/home/codex/.codex/sessions/2026/12/11/rollout-2026-12-11T09-00-00-01a1e4cb-c2d2-7d91-86ea-0b4c85ce34be.jsonl";

/// The hook the payload is read as.
fn read(payload: &Value) -> Result<Hook, ParseFailure> {
    HookPayload(payload.to_string()).hook()
}

fn session() -> SessionId {
    SessionId(SESSION.into())
}

/// The refusal naming the field the reader could not read.
fn unread(field: &str) -> Result<Hook, ParseFailure> {
    Err(ParseFailure::InvalidField(FieldPath(field.into())))
}

#[test]
fn a_session_start_names_its_session_and_the_rollout_it_writes() {
    assert_eq!(
        read(&json!({
            "hook_event_name": "SessionStart",
            "session_id": SESSION,
            "transcript_path": ROLLOUT,
            "cwd": "/home/codex",
            "source": "startup",
        })),
        Ok(Hook::SessionStart(SessionStart_Data {
            session_id: session(),
            file_path_option: Some(FilePath(ROLLOUT.into())),
        }))
    );
}

#[test]
fn a_session_start_naming_no_rollout_or_a_blank_one_names_none() {
    for transcript in [json!(null), json!(""), json!("  ")] {
        assert_eq!(
            read(&json!({
                "hook_event_name": "SessionStart",
                "session_id": SESSION,
                "transcript_path": transcript,
            })),
            Ok(Hook::SessionStart(SessionStart_Data {
                session_id: session(),
                file_path_option: None,
            })),
            "the rollout path {transcript} names no rollout"
        );
    }
    assert_eq!(
        read(&json!({ "hook_event_name": "SessionStart", "session_id": SESSION })),
        Ok(Hook::SessionStart(SessionStart_Data {
            session_id: session(),
            file_path_option: None,
        })),
        "a payload without a rollout path names no rollout"
    );
}

#[test]
fn a_permission_request_and_a_tool_used_name_their_session() {
    assert_eq!(
        read(&json!({
            "hook_event_name": "PermissionRequest",
            "session_id": SESSION,
            "tool_name": "shell",
        })),
        Ok(Hook::PermissionRequest(session()))
    );
    assert_eq!(
        read(&json!({
            "hook_event_name": "PostToolUse",
            "session_id": SESSION,
            "tool_name": "shell",
        })),
        Ok(Hook::PostToolUse(session()))
    );
}

#[test]
fn a_compaction_names_its_trigger() {
    for (trigger, read_as) in [("manual", Trigger::Manual), ("auto", Trigger::Automatic)] {
        assert_eq!(
            read(&json!({
                "hook_event_name": "PostCompact",
                "session_id": SESSION,
                "trigger": trigger,
            })),
            Ok(Hook::PostCompact(PostCompact_Data {
                session_id: session(),
                trigger: read_as,
            })),
            "the trigger {trigger}"
        );
    }
}

#[test]
fn a_compaction_with_a_trigger_it_does_not_know_or_none_is_refused_at_the_trigger() {
    assert_eq!(
        read(&json!({
            "hook_event_name": "PostCompact",
            "session_id": SESSION,
            "trigger": "scheduled",
        })),
        unread("/trigger")
    );
    assert_eq!(
        read(&json!({ "hook_event_name": "PostCompact", "session_id": SESSION })),
        unread("/trigger")
    );
}

#[test]
fn an_event_it_does_not_know_or_none_is_refused_at_the_event_name() {
    assert_eq!(
        read(&json!({ "hook_event_name": "PreToolUse", "session_id": SESSION })),
        unread("/hook_event_name")
    );
    assert_eq!(
        read(&json!({ "session_id": SESSION })),
        unread("/hook_event_name")
    );
}

#[test]
fn a_hook_without_a_thread_id_in_text_is_refused_at_the_session() {
    for event in ["SessionStart", "PermissionRequest", "PostToolUse"] {
        assert_eq!(
            read(&json!({ "hook_event_name": event })),
            unread("/session_id"),
            "{event} without a session"
        );
        assert_eq!(
            read(&json!({ "hook_event_name": event, "session_id": 7 })),
            unread("/session_id"),
            "{event} with a session id that is not text"
        );
    }
}

#[test]
fn a_payload_that_is_not_json_is_refused_as_invalid_json() {
    for payload in ["", "{", "SessionStart"] {
        assert!(
            matches!(
                HookPayload(payload.into()).hook(),
                Err(ParseFailure::InvalidJson(_))
            ),
            "{payload:?} is not JSON"
        );
    }
}
