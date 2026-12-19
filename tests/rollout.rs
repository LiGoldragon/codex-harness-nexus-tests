//! A session's rollout, through the public surface of
//! `codex_harness::codex::rollout`: the rows read into events, and a rollout
//! found, waited for, followed and remembered, a Follow ending Quiet when its
//! time passes and Broken when its connection breaks. Each scenario's
//! transcripts are in a sandbox of its own.

use codex_harness::codex::rollout::{events, follow, Followed, Watched};
use codex_harness_nexus_tests::Sandbox;
use harness::{Event, Failure, Offset, Tokens};
use std::time::{Duration, Instant};

/// Longer than any test waits for a rollout that does grow.
const LONG: Duration = Duration::from_secs(10);

/// What a Follow that grew told: its events.
fn told(watched: Watched) -> Option<Vec<Event>> {
    match watched {
        Watched::Grown(followed) => Some(followed.events),
        _ => None,
    }
}

const STARTED: &str = r#"{"timestamp":"2026-12-18T16:02:31.854Z","ordinal":1,"type":"event_msg","payload":{"type":"task_started","turn_id":"01a289e4","root_turn_id":"01a289e4"}}"#;
const COUNTED: &str = r#"{"timestamp":"2026-12-18T16:02:36.932Z","ordinal":21,"type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":35460},"last_token_usage":{"input_tokens":20211,"output_tokens":280},"model_context_window":475000},"rate_limits":null}}"#;
const UNCOUNTED: &str = r#"{"type":"event_msg","payload":{"type":"token_count","info":null}}"#;
const COMPLETE: &str = r#"{"type":"event_msg","payload":{"type":"task_complete","turn_id":"01a289e4","last_agent_message":"done"}}"#;
const FAILED: &str = r#"{"type":"event_msg","payload":{"type":"task_complete","turn_id":"01a289e4","last_agent_message":null,"error":{"message":"stream disconnected before completion","codex_error_info":null}}}"#;
const ABORTED: &str =
    r#"{"type":"event_msg","payload":{"type":"turn_aborted","reason":"interrupted"}}"#;
const META: &str = r#"{"type":"session_meta","payload":{"id":"01a289e4","cwd":"/work"}}"#;
const MESSAGE: &str = r#"{"type":"response_item","payload":{"type":"message","role":"user"}}"#;

#[test]
fn each_row_the_notion_names_means_its_event() {
    let lines = [STARTED, COUNTED, COMPLETE, ABORTED].join("\n");
    assert_eq!(
        events(&lines),
        vec![
            Event::PromptSubmitted,
            Event::ContextSize(Tokens(20_211)),
            Event::TurnEnded,
            Event::Interrupted,
        ]
    );
}

#[test]
fn a_turn_that_completed_carrying_an_error_failed_with_its_message() {
    assert_eq!(
        events(&[STARTED, FAILED].join("\n")),
        vec![
            Event::PromptSubmitted,
            Event::Failed(Failure("stream disconnected before completion".into())),
        ]
    );
}

#[test]
fn a_row_that_means_no_event_is_dropped() {
    let lines = [META, UNCOUNTED, MESSAGE, "not json", ""].join("\n");
    assert_eq!(events(&lines), Vec::<Event>::new());
}

#[test]
fn a_rollout_is_followed_after_its_offset_to_its_last_whole_line() {
    let sandbox = Sandbox::new("rollout-followed");
    let directory = sandbox.path();
    let day = directory.join("2026/12/18");
    std::fs::create_dir_all(&day).expect("a day");
    let path = day.join("rollout-2026-12-18T10-02-31-abc.jsonl");
    let first = format!("{STARTED}\n");
    let second = format!("{COUNTED}\n");
    // The third line is not whole yet.
    std::fs::write(&path, format!("{first}{second}{COMPLETE}")).expect("a rollout");
    let transcripts = directory.to_str().expect("a path");
    let followed = follow(transcripts, "abc", Offset(0), LONG, None).expect("a follow");
    assert_eq!(
        followed,
        Watched::Grown(Followed {
            events: vec![Event::PromptSubmitted, Event::ContextSize(Tokens(20_211))],
            offset: Offset((first.len() + second.len()) as i64),
        })
    );
}

#[test]
fn a_rollout_not_yet_written_is_waited_for() {
    let sandbox = Sandbox::new("rollout-waited");
    let directory = sandbox.path();
    let transcripts = directory.to_str().expect("a path").to_owned();
    let writer = {
        let directory = directory.to_path_buf();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            let day = directory.join("2026/12/19");
            std::fs::create_dir_all(&day).expect("a day");
            let path = day.join("rollout-2026-12-19T01-00-00-late.jsonl");
            std::fs::write(&path, "").expect("created, still empty");
            std::thread::sleep(Duration::from_millis(200));
            std::fs::write(&path, format!("{ABORTED}\n")).expect("written");
        })
    };
    let followed = follow(&transcripts, "late", Offset(0), LONG, None).expect("a follow");
    assert_eq!(told(followed), Some(vec![Event::Interrupted]));
    writer.join().expect("the writer");
}

/// A Follow waited on in a thread of its own, ended by closing the write
/// end of the pipe it waits on, as a connection that breaks does; it
/// tells nothing.
fn ended_by_its_breaking(transcripts: String, session: &'static str) {
    let (breaking, unbroken) = std::io::pipe().expect("a pipe");
    let (told, answered) = std::sync::mpsc::channel();
    let follower = std::thread::spawn(move || {
        use std::os::fd::AsFd;
        let followed = follow(
            &transcripts,
            session,
            Offset(0),
            LONG,
            Some(breaking.as_fd()),
        );
        told.send(followed.expect("a follow")).expect("told");
    });
    drop(unbroken);
    assert_eq!(answered.recv().expect("an answer"), Watched::Broken);
    follower.join().expect("the follower");
}

#[test]
fn a_follow_of_a_rollout_that_does_not_grow_ends_when_its_connection_breaks() {
    let sandbox = Sandbox::new("rollout-ended");
    let directory = sandbox.path();
    let day = directory.join("2026/12/19");
    std::fs::create_dir_all(&day).expect("a day");
    std::fs::write(day.join("rollout-2026-12-19T01-00-00-still.jsonl"), "")
        .expect("a rollout that is not written again");
    ended_by_its_breaking(directory.to_str().expect("a path").to_owned(), "still");
}

#[test]
fn a_follow_of_a_rollout_that_never_comes_ends_when_its_connection_breaks() {
    let sandbox = Sandbox::new("rollout-never");
    let directory = sandbox.path();
    std::fs::create_dir_all(directory.join("2026/12/19")).expect("a day");
    ended_by_its_breaking(directory.to_str().expect("a path").to_owned(), "never");
}

#[test]
fn what_the_rollout_holds_is_told_though_its_connection_broke() {
    let sandbox = Sandbox::new("rollout-told");
    let directory = sandbox.path();
    let day = directory.join("2026/12/19");
    std::fs::create_dir_all(&day).expect("a day");
    std::fs::write(
        day.join("rollout-2026-12-19T01-00-00-told.jsonl"),
        format!("{COMPLETE}\n"),
    )
    .expect("a rollout");
    let (breaking, unbroken) = std::io::pipe().expect("a pipe");
    drop(unbroken);
    use std::os::fd::AsFd;
    let followed = follow(
        directory.to_str().expect("a path"),
        "told",
        Offset(0),
        LONG,
        Some(breaking.as_fd()),
    )
    .expect("a follow");
    assert_eq!(told(followed), Some(vec![Event::TurnEnded]));
}

#[test]
fn a_rollout_once_found_is_remembered_and_not_looked_for_again() {
    let sandbox = Sandbox::new("rollout-remembered");
    let directory = sandbox.path();
    let first_day = directory.join("2026/12/19");
    std::fs::create_dir_all(&first_day).expect("a day");
    let started = format!("{STARTED}\n");
    std::fs::write(
        first_day.join("rollout-2026-12-19T01-00-00-kept.jsonl"),
        &started,
    )
    .expect("a rollout");
    let transcripts = directory.to_str().expect("a path");
    let followed = follow(transcripts, "kept", Offset(0), LONG, None).expect("a follow");
    assert_eq!(told(followed), Some(vec![Event::PromptSubmitted]));
    let path = first_day.join("rollout-2026-12-19T01-00-00-kept.jsonl");
    // A second file of the same id, which a search could find, is never
    // looked at: the rollout remembered is the one followed.
    let second_day = directory.join("2026/12/18");
    std::fs::create_dir_all(&second_day).expect("a day");
    std::fs::write(
        second_day.join("rollout-2026-12-18T01-00-00-kept.jsonl"),
        format!("{ABORTED}\n{ABORTED}\n"),
    )
    .expect("a stray");
    std::fs::write(&path, format!("{started}{COMPLETE}\n")).expect("grown");
    let followed = follow(
        transcripts,
        "kept",
        Offset(started.len() as i64),
        LONG,
        None,
    )
    .expect("a follow");
    assert_eq!(told(followed), Some(vec![Event::TurnEnded]));
}

/// A Follow given a short time, on a rollout that does not grow within
/// it: it ends Quiet, not much later than its time.
fn quiet_within_its_time(transcripts: &str, session: &str) {
    let time = Duration::from_millis(200);
    let began = Instant::now();
    let followed = follow(transcripts, session, Offset(0), time, None).expect("a follow");
    assert_eq!(followed, Watched::Quiet);
    let waited = began.elapsed();
    assert!(waited >= time, "{waited:?}");
    assert!(waited < LONG, "{waited:?}");
}

#[test]
fn a_follow_of_a_rollout_that_does_not_grow_ends_quiet_when_its_time_passes() {
    let sandbox = Sandbox::new("rollout-quiet");
    let directory = sandbox.path();
    let day = directory.join("2026/12/19");
    std::fs::create_dir_all(&day).expect("a day");
    let path = day.join("rollout-2026-12-19T01-00-00-hush.jsonl");
    // Written to, but with no whole line: no growth a Follow tells.
    std::fs::write(&path, COMPLETE).expect("a rollout with a line not yet whole");
    quiet_within_its_time(directory.to_str().expect("a path"), "hush");
}

#[test]
fn a_follow_of_a_rollout_that_never_comes_ends_quiet_when_its_time_passes() {
    let sandbox = Sandbox::new("rollout-quiet-never");
    let directory = sandbox.path();
    std::fs::create_dir_all(directory.join("2026/12/19")).expect("a day");
    quiet_within_its_time(directory.to_str().expect("a path"), "nobody");
}

/// A Follow whose rollout is not written yet, the transcripts holding
/// `days` already, the newest last: the rollout created under `created`
/// while it waits is seen, at once, with what it holds.
fn seen_under(label: &str, days: &[&str], created: &str, session: &'static str) {
    let sandbox = Sandbox::new(label);
    let directory = sandbox.path();
    for day in days {
        std::fs::create_dir_all(directory.join(day)).expect("a day");
    }
    let transcripts = directory.to_str().expect("a path").to_owned();
    let writer = {
        let day = directory.join(created);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            std::fs::create_dir_all(&day).expect("its day");
            let path = day.join(format!("rollout-2026-12-01T01-00-00-{session}.jsonl"));
            std::fs::write(&path, format!("{STARTED}\n")).expect("written");
        })
    };
    let began = Instant::now();
    let followed = follow(&transcripts, session, Offset(0), LONG, None).expect("a follow");
    assert_eq!(
        told(followed),
        Some(vec![Event::PromptSubmitted]),
        "{created}"
    );
    // Seen while that Follow waits, not when its time has passed.
    assert!(began.elapsed() < LONG / 2, "{:?}", began.elapsed());
    writer.join().expect("the writer");
}

#[test]
fn a_rollout_created_under_an_older_day_is_seen_while_its_follow_waits() {
    seen_under(
        "rollout-older-day",
        &["2026/12/17", "2026/12/18", "2026/12/19"],
        "2026/12/18",
        "older",
    );
}

#[test]
fn a_rollout_created_under_an_older_month_or_year_is_seen_while_its_follow_waits() {
    let days = ["2025/12/31", "2026/11/30", "2026/12/19"];
    seen_under("rollout-older-month", &days, "2026/11/30", "month");
    seen_under("rollout-older-year", &days, "2025/12/31", "year");
}

#[test]
fn a_rollout_created_under_a_new_day_of_an_older_month_is_seen_while_its_follow_waits() {
    seen_under(
        "rollout-new-older-day",
        &["2026/11/30", "2026/12/19"],
        "2026/11/15",
        "fresh",
    );
}
