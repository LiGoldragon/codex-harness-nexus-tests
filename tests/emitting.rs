//! Every emission, through the public surface of
//! `codex_harness::codex::emitting`, against a fake app-server: a small
//! WebSocket JSON-RPC server on a Unix socket in a sandbox of its own, which
//! answers from a script and keeps what it was asked. No live Codex. Each
//! scenario's sockets and transcripts are in sandboxes of their own.

use capsule::signal::{Directory, Milliseconds, Model, ModelId, QuintupleEffort, SextupleEffort};
use codex_harness::codex::framing::{self, Received};
use codex_harness::emission::{
    Emission, Ending_Data, Follow_Data, Following_Data, Interrupting_Data, Listing_Data,
    LoadedList_Data, Metering_Data, Outcome, RateLimitsRead_Data, Redeeming_Data,
    ResetConsume_Data, Resuming_Data, Sending_Data, Starting_Data, Stopping_Data,
    ThreadArchive_Data, ThreadResume_Data, ThreadStart_Data, ThreadUnload_Data, TurnInterrupt_Data,
    TurnStart_Data,
};
use codex_harness::signal::{Credits, Minutes, Percent, Quota, ResetsAt, Server, Socket, Window};
use codex_harness_nexus_tests::app_server::server_text;
use codex_harness_nexus_tests::Sandbox;
use harness::{Event, Offset, SessionId, Tokens, Transcripts};
use nexus::{Rejection, Unobserved};
use serde_json::{json, Value};
use std::io::Write;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use translator_contract::Emittable;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// How long a call may take, and a Follow wait, where a test does not say:
/// longer than any answer the tests wait for.
const TIME: Milliseconds = Milliseconds(10_000);

type Answer = Box<dyn Fn(&str, &Value) -> Result<Value, i64> + Send + Sync>;

/// A fake app-server: every connection is upgraded, each request answered by
/// `answer`, and a notification and a request of the server's sent before
/// each answer: the client must drop the one and decline the other.
struct FakeServer {
    sandbox: Sandbox,
    asked: Arc<Mutex<Vec<(String, Value)>>>,
    /// What the client answered the server's requests with.
    declined: Arc<Mutex<Vec<Value>>>,
    connections: Arc<AtomicU64>,
}

impl FakeServer {
    /// A server that closes each connection after it has answered `lifetime`
    /// requests, when it is given one.
    fn new(answer: Answer, lifetime: Option<usize>) -> Self {
        let sandbox = Sandbox::new(&format!(
            "emitting-fake-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let listener = UnixListener::bind(sandbox.path().join("codex.sock")).expect("socket");
        let asked = Arc::new(Mutex::new(Vec::new()));
        let declined = Arc::new(Mutex::new(Vec::new()));
        let connections = Arc::new(AtomicU64::new(0));
        let answer = Arc::new(answer);
        {
            let asked = Arc::clone(&asked);
            let declined = Arc::clone(&declined);
            let connections = Arc::clone(&connections);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(stream) = stream else { return };
                    connections.fetch_add(1, Ordering::Relaxed);
                    let heard = Heard {
                        asked: Arc::clone(&asked),
                        declined: Arc::clone(&declined),
                    };
                    let answer = Arc::clone(&answer);
                    std::thread::spawn(move || serve(stream, heard, answer, lifetime));
                }
            });
        }
        Self {
            sandbox,
            asked,
            declined,
            connections,
        }
    }

    fn server(&self) -> Server {
        self.server_within(TIME)
    }

    /// The server, called within the time given.
    fn server_within(&self, milliseconds: Milliseconds) -> Server {
        Server {
            socket: Socket(
                self.sandbox
                    .path()
                    .join("codex.sock")
                    .to_string_lossy()
                    .into_owned(),
            ),
            milliseconds,
        }
    }

    /// The requests made, without the handshake's.
    fn requests(&self) -> Vec<(String, Value)> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method != "initialize" && method != "initialized")
            .cloned()
            .collect()
    }
}

/// What a fake server's connection keeps of what the client sent.
struct Heard {
    asked: Arc<Mutex<Vec<(String, Value)>>>,
    declined: Arc<Mutex<Vec<Value>>>,
}

fn serve(mut stream: UnixStream, heard: Heard, answer: Arc<Answer>, lifetime: Option<usize>) {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if std::io::Read::read(&mut stream, &mut byte).unwrap_or(0) == 0 {
            return;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head);
    assert!(head.starts_with("GET / HTTP/1.1"), "{head}");
    assert!(head.contains("Upgrade: websocket"), "{head}");
    stream
        .write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n")
        .expect("upgrade");
    let mut answered = 0;
    while let Ok(Received::Text(text)) = framing::receive(&mut stream, signal::MAXIMUM_SIGNAL_BYTES)
    {
        let message: Value = serde_json::from_str(&text).expect("json");
        // The client's answer to a request of the server's.
        let Some(method) = message["method"].as_str().map(str::to_owned) else {
            heard.declined.lock().unwrap().push(message);
            continue;
        };
        let params = message.get("params").cloned().unwrap_or(Value::Null);
        heard
            .asked
            .lock()
            .unwrap()
            .push((method.clone(), params.clone()));
        let Some(id) = message.get("id") else {
            continue;
        };
        let reply = if method == "initialize" {
            Ok(json!({ "userAgent": "fake", "codexHome": "/fake" }))
        } else {
            answer(&method, &params)
        };
        // A notification, and a request of the server's whose id the client
        // must not take for an answer, and must decline.
        let notification = json!({ "method": "thread/started", "params": {} });
        let request = json!({ "id": id, "method": "item/commandExecution/requestApproval",
                              "params": { "threadId": "019b2f6e", "turnId": "t", "itemId": "i" } });
        let reply = match reply {
            Ok(result) => json!({ "id": id, "result": result }),
            Err(code) => json!({ "id": id, "error": { "code": code, "message": "refused" } }),
        };
        for message in [notification, request, reply] {
            if stream
                .write_all(&server_text(&message.to_string()))
                .is_err()
            {
                return;
            }
        }
        answered += 1;
        if lifetime.is_some_and(|lifetime| answered >= lifetime) {
            return;
        }
    }
}

fn session(id: &str) -> SessionId {
    SessionId(id.into())
}

fn model() -> Model {
    Model::Astra(SextupleEffort::ExtraHigh)
}

fn model_id() -> ModelId {
    ModelId("gpt-6.4-astra".into())
}

/// A server that answers every method as a working Codex does.
fn codex() -> FakeServer {
    FakeServer::new(
        Box::new(|method, params| match method {
            "thread/start" => Ok(json!({ "thread": { "id": "019b2f6e" } })),
            "thread/resume" => Ok(json!({ "thread": { "id": params["threadId"] } })),
            "thread/unsubscribe" => Ok(json!({ "status": "unsubscribed" })),
            "thread/archive" => Ok(json!({})),
            "thread/loaded/list" => match params.get("cursor").and_then(Value::as_str) {
                None => Ok(json!({ "data": ["one", "two"], "nextCursor": "page" })),
                Some(_) => Ok(json!({ "data": ["three"], "nextCursor": null })),
            },
            "turn/start" => Ok(json!({ "turn": { "id": "turn-9" } })),
            "thread/read" => Ok(json!({ "thread": { "id": params["threadId"], "turns": [
                { "id": "turn-1", "status": "completed" },
                { "id": "turn-2", "status": "inProgress" } ] } })),
            "turn/interrupt" => Ok(json!({})),
            "account/rateLimits/read" => Ok(json!({
                "rateLimits": {
                    "primary": { "usedPercent": 42, "windowDurationMins": 300, "resetsAt": 1797638400 },
                    "secondary": { "usedPercent": 81, "windowDurationMins": 10080, "resetsAt": 1798156800 } },
                "rateLimitResetCredits": { "availableCount": 2 } })),
            "account/rateLimitResetCredit/consume" => Ok(json!({ "outcome": "reset" })),
            _ => Err(-32601),
        }),
        None,
    )
}

#[test]
fn a_thread_starts_with_its_model_its_effort_and_its_directory() {
    let fake = codex();
    let started = ThreadStart_Data {
        server: fake.server(),
        directory: Directory("/home/li/primary".into()),
        model: model(),
        model_id: model_id(),
    }
    .emit();
    assert_eq!(started, Ok(Starting_Data::Started(session("019b2f6e"))));
    assert_eq!(
        fake.requests(),
        vec![(
            "thread/start".to_owned(),
            json!({ "model": "gpt-6.4-astra", "cwd": "/home/li/primary",
                    "config": { "model_reasoning_effort": "xhigh" },
                    "approvalPolicy": "never" })
        )]
    );
}

#[test]
fn every_effort_is_told_in_the_word_codex_takes() {
    let fake = codex();
    let efforts = [
        (Model::Luna(QuintupleEffort::Low), "low"),
        (Model::Luna(QuintupleEffort::Medium), "medium"),
        (Model::Luna(QuintupleEffort::High), "high"),
        (Model::Luna(QuintupleEffort::ExtraHigh), "xhigh"),
        (Model::Luna(QuintupleEffort::Max), "max"),
        (Model::Sol(SextupleEffort::Ultra), "ultra"),
    ];
    for (model, _) in &efforts {
        ThreadResume_Data {
            server: fake.server(),
            session_id: session("s"),
            model: model.clone(),
            model_id: model_id(),
        }
        .emit()
        .expect("resumed");
    }
    let words: Vec<String> = fake
        .requests()
        .iter()
        .map(|(_, params)| {
            params["config"]["model_reasoning_effort"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(words, efforts.map(|(_, word)| word.to_owned()));
}

#[test]
fn a_thread_is_resumed_unloaded_and_archived_by_its_id() {
    let fake = codex();
    assert_eq!(
        ThreadResume_Data {
            server: fake.server(),
            session_id: session("abc"),
            model: model(),
            model_id: model_id(),
        }
        .emit(),
        Ok(Resuming_Data::Resumed)
    );
    assert_eq!(
        ThreadUnload_Data {
            server: fake.server(),
            session_id: session("abc"),
        }
        .emit(),
        Ok(Stopping_Data::Stopped)
    );
    assert_eq!(
        ThreadArchive_Data {
            server: fake.server(),
            session_id: session("abc"),
        }
        .emit(),
        Ok(Ending_Data::Ended)
    );
    let requests = fake.requests();
    assert_eq!(
        requests
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["thread/resume", "thread/unsubscribe", "thread/archive"]
    );
    assert_eq!(requests[0].1["threadId"], "abc");
    assert_eq!(requests[0].1["model"], "gpt-6.4-astra");
    assert_eq!(requests[0].1["approvalPolicy"], "never");
    assert_eq!(requests[1].1, json!({ "threadId": "abc" }));
    assert_eq!(requests[2].1, json!({ "threadId": "abc" }));
}

#[test]
fn the_loaded_threads_are_listed_page_after_page() {
    let fake = codex();
    assert_eq!(
        LoadedList_Data {
            server: fake.server()
        }
        .emit(),
        Ok(Listing_Data::Loaded(vec![
            session("one"),
            session("two"),
            session("three")
        ]))
    );
    assert_eq!(fake.requests().len(), 2);
}

#[test]
fn a_message_goes_out_as_its_datom_in_one_text_item() {
    let fake = codex();
    let message = codex_harness_nexus_tests::notice("The fix is landed.");
    assert_eq!(
        TurnStart_Data {
            server: fake.server(),
            session_id: session("abc"),
            message,
        }
        .emit(),
        Ok(Sending_Data::Sent)
    );
    assert_eq!(
        fake.requests(),
        vec![(
            "turn/start".to_owned(),
            json!({ "threadId": "abc", "input": [{
                "type": "text", "text": "Notice.{\n  { Test\n    Somatic.Code }\n  r1\n  «The fix is landed.» }", "text_elements": [] }] })
        )]
    );
}

#[test]
fn an_interrupt_ends_the_turn_the_thread_runs() {
    let fake = codex();
    assert_eq!(
        TurnInterrupt_Data {
            server: fake.server(),
            session_id: session("abc"),
        }
        .emit(),
        Ok(Interrupting_Data::Interrupted)
    );
    let requests = fake.requests();
    assert_eq!(requests[0].0, "thread/read");
    assert_eq!(
        requests[1],
        (
            "turn/interrupt".to_owned(),
            json!({ "threadId": "abc", "turnId": "turn-2" })
        )
    );
}

#[test]
fn an_interrupt_of_a_thread_that_runs_no_turn_asks_nothing_more() {
    let fake = FakeServer::new(
        Box::new(|_, params| {
            Ok(json!({ "thread": { "id": params["threadId"], "turns": [
            { "id": "turn-1", "status": "completed" }] } }))
        }),
        None,
    );
    assert_eq!(
        TurnInterrupt_Data {
            server: fake.server(),
            session_id: session("abc"),
        }
        .emit(),
        Ok(Interrupting_Data::Interrupted)
    );
    assert_eq!(fake.requests().len(), 1);
}

#[test]
fn the_rate_limits_are_read_as_a_quota() {
    let fake = codex();
    assert_eq!(
        RateLimitsRead_Data {
            server: fake.server()
        }
        .emit(),
        Ok(Metering_Data::Metered(Quota {
            window_vector: vec![
                Window {
                    minutes: Minutes(300),
                    percent: Percent(42),
                    resets_at: ResetsAt(1797638400)
                },
                Window {
                    minutes: Minutes(10080),
                    percent: Percent(81),
                    resets_at: ResetsAt(1798156800)
                },
            ],
            credits: Credits(2),
        }))
    );
    // The request carries no params at all.
    assert_eq!(
        fake.requests(),
        vec![("account/rateLimits/read".to_owned(), Value::Null)]
    );
}

#[test]
fn a_reset_is_consumed_under_a_key_of_its_own_each_time() {
    let fake = codex();
    let consume = || {
        ResetConsume_Data {
            server: fake.server(),
        }
        .emit()
    };
    assert_eq!(consume(), Ok(Redeeming_Data::Redeemed));
    assert_eq!(consume(), Ok(Redeeming_Data::Redeemed));
    let requests = fake.requests();
    assert_eq!(requests[0].0, "account/rateLimitResetCredit/consume");
    assert_ne!(
        requests[0].1["idempotencyKey"],
        requests[1].1["idempotencyKey"]
    );
}

#[test]
fn a_reset_that_was_none_to_spend_is_unredeemable() {
    for outcome in ["noCredit", "nothingToReset"] {
        let fake = FakeServer::new(
            Box::new(move |_, _| Ok(json!({ "outcome": outcome }))),
            None,
        );
        assert_eq!(
            ResetConsume_Data {
                server: fake.server()
            }
            .emit(),
            Ok(Redeeming_Data::Unredeemable),
            "{outcome}"
        );
    }
}

#[test]
fn a_refusal_is_the_emissions_own_outcome_with_codexs_code() {
    let fake = FakeServer::new(Box::new(|_, _| Err(-32600)), None);
    let server = fake.server();
    assert_eq!(
        ThreadStart_Data {
            server: server.clone(),
            directory: Directory("/work".into()),
            model: model(),
            model_id: model_id(),
        }
        .emit(),
        Ok(Starting_Data::Unstarted(-32600))
    );
    assert_eq!(
        TurnStart_Data {
            server: server.clone(),
            session_id: session("abc"),
            message: codex_harness_nexus_tests::notice("x"),
        }
        .emit(),
        Ok(Sending_Data::Unsent(-32600))
    );
    assert_eq!(
        TurnInterrupt_Data {
            server: server.clone(),
            session_id: session("abc")
        }
        .emit(),
        Ok(Interrupting_Data::Uninterrupted(-32600))
    );
    assert_eq!(
        RateLimitsRead_Data {
            server: server.clone()
        }
        .emit(),
        Ok(Metering_Data::Unmetered(-32600))
    );
    assert_eq!(
        LoadedList_Data { server }.emit(),
        Ok(Listing_Data::Unlisted(-32600))
    );
}

#[test]
fn a_server_that_cannot_be_reached_is_unadmitted() {
    let sandbox = Sandbox::new("emitting-nobody");
    let server = Server {
        socket: Socket(
            sandbox
                .path()
                .join("codex.sock")
                .to_string_lossy()
                .into_owned(),
        ),
        milliseconds: TIME,
    };
    assert_eq!(
        RateLimitsRead_Data { server }.emit(),
        Err(Unobserved::Rejected(Rejection::Unadmitted))
    );
}

#[test]
fn an_answer_that_cannot_be_read_is_unanswered() {
    let fake = FakeServer::new(Box::new(|_, _| Ok(json!({ "nothing": "useful" }))), None);
    assert_eq!(
        ThreadStart_Data {
            server: fake.server(),
            directory: Directory("/work".into()),
            model: model(),
            model_id: model_id(),
        }
        .emit(),
        Err(Unobserved::Unanswered)
    );
}

#[test]
fn one_connection_lasts_across_emissions_and_a_broken_one_is_opened_anew() {
    // The server ends each connection after answering the handshake and one
    // request.
    let fake = FakeServer::new(
        Box::new(|_, _| Ok(json!({ "data": [], "nextCursor": null }))),
        Some(2),
    );
    let list = || {
        LoadedList_Data {
            server: fake.server(),
        }
        .emit()
    };
    assert_eq!(list(), Ok(Listing_Data::Loaded(vec![])));
    assert_eq!(fake.connections.load(Ordering::Relaxed), 1);
    // The connection is gone: the emission that finds it so is told it, and
    // the next one reconnects and initializes anew.
    let mut outcomes = vec![list()];
    outcomes.push(list());
    assert!(
        outcomes.contains(&Ok(Listing_Data::Loaded(vec![]))),
        "{outcomes:?}"
    );
    assert!(fake.connections.load(Ordering::Relaxed) >= 2);
    let initializations = fake
        .asked
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, _)| method == "initialize")
        .count();
    assert_eq!(
        initializations as u64,
        fake.connections.load(Ordering::Relaxed)
    );
}

#[test]
fn a_follow_reads_the_rollout_of_its_session_into_events() {
    let sandbox = Sandbox::new("emitting-follow");
    let directory = sandbox.path();
    let day = directory.join("2026/12/18");
    std::fs::create_dir_all(&day).expect("day");
    let rows = [
        r#"{"type":"event_msg","payload":{"type":"task_started","turn_id":"t"}}"#,
        r#"{"type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":48210}}}}"#,
        r#"{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t"}}"#,
    ];
    let text = format!("{}\n", rows.join("\n"));
    std::fs::write(
        day.join("rollout-2026-12-18T10-00-00-019b2f6e.jsonl"),
        &text,
    )
    .expect("rollout");
    let follow = |offset| Follow_Data {
        transcripts: Transcripts(directory.to_string_lossy().into_owned()),
        session_id: session("019b2f6e"),
        offset: Offset(offset),
        milliseconds: TIME,
    };
    let Ok(Following_Data::Followed(followed)) = follow(0).emit() else {
        panic!("a follow");
    };
    assert_eq!(
        followed.event_vector,
        vec![
            Event::PromptSubmitted,
            Event::ContextSize(Tokens(48210)),
            Event::TurnEnded
        ]
    );
    assert_eq!(followed.offset, Offset(text.len() as i64));
    // Emitted through the whole emission, as the translator's serving does.
    let whole = Emission::Follow(follow(0)).emit();
    assert!(matches!(
        whole,
        Ok(Outcome::Following(Following_Data::Followed(_)))
    ));
}

/// Transcripts under which no rollout is ever written.
fn empty_transcripts(label: &str) -> (Sandbox, Transcripts) {
    let sandbox = Sandbox::new(&format!("emitting-{label}"));
    let transcripts = Transcripts(sandbox.path().to_string_lossy().into_owned());
    (sandbox, transcripts)
}

#[test]
fn a_follow_of_a_thread_whose_connection_broke_ends_unanswered() {
    // The server ends the connection after the handshake and the start: the
    // thread it started for that connection is unloaded.
    let fake = FakeServer::new(
        Box::new(|method, _| match method {
            "thread/start" => Ok(json!({ "thread": { "id": "held-then-broken" } })),
            _ => Err(-32601),
        }),
        Some(2),
    );
    let started = ThreadStart_Data {
        server: fake.server(),
        directory: Directory("/work".into()),
        model: model(),
        model_id: model_id(),
    }
    .emit();
    assert_eq!(
        started,
        Ok(Starting_Data::Started(session("held-then-broken")))
    );
    let (_sandbox, transcripts) = empty_transcripts("broken");
    // Its rollout never comes; the broken connection ends the wait.
    let followed = Follow_Data {
        transcripts,
        session_id: session("held-then-broken"),
        offset: Offset(0),
        milliseconds: TIME,
    }
    .emit();
    assert_eq!(followed, Err(Unobserved::Unanswered));
}

#[test]
fn a_follow_whose_time_passes_with_no_growth_is_quiet() {
    let (_sandbox, transcripts) = empty_transcripts("quiet");
    let followed = Follow_Data {
        transcripts,
        session_id: session("never-written"),
        offset: Offset(0),
        milliseconds: Milliseconds(200),
    }
    .emit();
    assert_eq!(followed, Ok(Following_Data::Quiet));
}

#[test]
fn every_request_of_the_servers_is_declined_at_once() {
    let fake = codex();
    assert_eq!(
        RateLimitsRead_Data {
            server: fake.server()
        }
        .emit()
        .map(|metered| matches!(metered, Metering_Data::Metered(_))),
        Ok(true)
    );
    // The server asked once before each of its two answers, the handshake's
    // and the call's; each was declined with an error, under its own id.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while fake.declined.lock().unwrap().len() < 2 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let declined = fake.declined.lock().unwrap().clone();
    assert_eq!(declined.len(), 2, "{declined:?}");
    for answer in &declined {
        assert!(answer["id"].is_u64(), "{answer}");
        assert!(answer["error"]["code"].is_i64(), "{answer}");
        assert!(answer.get("result").is_none(), "{answer}");
    }
}

#[test]
fn a_call_that_outlasts_the_servers_time_is_unanswered() {
    let fake = FakeServer::new(
        Box::new(|method, _| {
            if method == "account/rateLimits/read" {
                std::thread::sleep(std::time::Duration::from_millis(1_500));
            }
            Ok(json!({}))
        }),
        None,
    );
    let began = std::time::Instant::now();
    assert_eq!(
        RateLimitsRead_Data {
            server: fake.server_within(Milliseconds(300)),
        }
        .emit(),
        Err(Unobserved::Unanswered)
    );
    assert!(began.elapsed() < std::time::Duration::from_millis(1_500));
}

#[test]
fn a_socket_that_hangs_holds_no_call_to_another_back() {
    // A socket that takes the connection and never answers its upgrade.
    let sandbox = Sandbox::new("emitting-hung");
    let path = sandbox.path().join("codex.sock");
    let listener = UnixListener::bind(&path).expect("socket");
    let held = std::thread::spawn(move || {
        let accepted: Vec<UnixStream> = listener.incoming().take(1).flatten().collect();
        std::thread::sleep(std::time::Duration::from_secs(3));
        drop(accepted);
    });
    let hung = Server {
        socket: Socket(path.to_string_lossy().into_owned()),
        milliseconds: Milliseconds(2_000),
    };
    let waiting = std::thread::spawn(move || RateLimitsRead_Data { server: hung }.emit());
    std::thread::sleep(std::time::Duration::from_millis(200));
    // Meanwhile another socket is called and answered at once.
    let fake = codex();
    let began = std::time::Instant::now();
    assert!(matches!(
        LoadedList_Data {
            server: fake.server()
        }
        .emit(),
        Ok(Listing_Data::Loaded(_))
    ));
    assert!(began.elapsed() < std::time::Duration::from_millis(1_500));
    // The hung one's opening ends within its time: nothing was done.
    assert_eq!(
        waiting.join().expect("the hung call"),
        Err(Unobserved::Rejected(Rejection::Unadmitted))
    );
    held.join().expect("the hung socket");
}

#[test]
fn the_pages_of_one_list_share_the_emissions_one_time() {
    // Each page is answered 300 ms after it is asked, and there are three:
    // within a time of 700 ms the third is not answered, though each call
    // alone would be.
    let fake = FakeServer::new(
        Box::new(|_, params| {
            std::thread::sleep(std::time::Duration::from_millis(300));
            match params.get("cursor").and_then(Value::as_str) {
                None => Ok(json!({ "data": ["one"], "nextCursor": "two" })),
                Some("two") => Ok(json!({ "data": ["two"], "nextCursor": "three" })),
                Some(_) => Ok(json!({ "data": ["three"], "nextCursor": null })),
            }
        }),
        None,
    );
    let began = std::time::Instant::now();
    assert_eq!(
        LoadedList_Data {
            server: fake.server_within(Milliseconds(700)),
        }
        .emit(),
        Err(Unobserved::Unanswered)
    );
    assert!(
        began.elapsed() < std::time::Duration::from_millis(900),
        "{:?}",
        began.elapsed()
    );
    assert_eq!(fake.requests().len(), 3);
}

#[test]
fn a_connection_whose_call_outlasts_its_time_is_kept_with_its_threads() {
    let fake = FakeServer::new(
        Box::new(|method, _| match method {
            "thread/start" => Ok(json!({ "thread": { "id": "held-past-a-late-answer" } })),
            "account/rateLimits/read" => {
                std::thread::sleep(std::time::Duration::from_millis(1_500));
                Ok(json!({}))
            }
            _ => Ok(json!({ "data": [], "nextCursor": null })),
        }),
        None,
    );
    assert_eq!(
        ThreadStart_Data {
            server: fake.server(),
            directory: Directory("/work".into()),
            model: model(),
            model_id: model_id(),
        }
        .emit(),
        Ok(Starting_Data::Started(session("held-past-a-late-answer")))
    );
    assert_eq!(
        RateLimitsRead_Data {
            server: fake.server_within(Milliseconds(300)),
        }
        .emit(),
        Err(Unobserved::Unanswered)
    );
    // The connection is kept: Codex unloads nothing, so the thread's Follow
    // is not told its connection broke, and its time passes quiet.
    let (_sandbox, transcripts) = empty_transcripts("kept-past-a-late-answer");
    assert_eq!(
        Follow_Data {
            transcripts,
            session_id: session("held-past-a-late-answer"),
            offset: Offset(0),
            milliseconds: Milliseconds(500),
        }
        .emit(),
        Ok(Following_Data::Quiet)
    );
    // The next emission is made on that same connection, and answered; the
    // late answer, its waiter forgotten, is dropped.
    assert_eq!(
        LoadedList_Data {
            server: fake.server(),
        }
        .emit(),
        Ok(Listing_Data::Loaded(vec![]))
    );
    assert_eq!(fake.connections.load(Ordering::Relaxed), 1);
}

#[test]
fn a_server_time_of_zero_or_less_begins_no_call() {
    let fake = codex();
    for milliseconds in [0, -1] {
        assert_eq!(
            RateLimitsRead_Data {
                server: fake.server_within(Milliseconds(milliseconds)),
            }
            .emit(),
            Err(Unobserved::Rejected(Rejection::Unadmitted)),
            "{milliseconds}"
        );
    }
    assert_eq!(fake.connections.load(Ordering::Relaxed), 0);
    // On a connection opened within a time, a call of no time is not made.
    assert!(matches!(
        LoadedList_Data {
            server: fake.server(),
        }
        .emit(),
        Ok(Listing_Data::Loaded(_))
    ));
    assert_eq!(
        RateLimitsRead_Data {
            server: fake.server_within(Milliseconds(0)),
        }
        .emit(),
        Err(Unobserved::Rejected(Rejection::Unadmitted))
    );
    assert!(fake
        .requests()
        .iter()
        .all(|(method, _)| method == "thread/loaded/list"));
}

#[test]
fn a_reset_outcome_not_known_is_unanswered() {
    let fake = FakeServer::new(
        Box::new(|_, _| Ok(json!({ "outcome": "aWordNotYetWritten" }))),
        None,
    );
    assert_eq!(
        ResetConsume_Data {
            server: fake.server()
        }
        .emit(),
        Err(Unobserved::Unanswered)
    );
}

#[test]
fn an_answer_longer_than_a_signal_is_dropped_unread_and_unanswered() {
    let fake = FakeServer::new(
        Box::new(|_, _| {
            Ok(json!({ "data": ["x".repeat(signal::MAXIMUM_SIGNAL_BYTES)], "nextCursor": null }))
        }),
        None,
    );
    assert_eq!(
        LoadedList_Data {
            server: fake.server_within(Milliseconds(2_000)),
        }
        .emit(),
        Err(Unobserved::Unanswered)
    );
}

/// A rollout row that tells a turn began, and one that tells it ended.
const BEGAN: &str = r#"{"type":"event_msg","payload":{"type":"task_started","turn_id":"t"}}"#;
const ENDED: &str = r#"{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t"}}"#;

#[test]
fn a_thread_codex_let_go_has_its_rollout_found_anew() {
    let fake = codex();
    let (sandbox, transcripts) = empty_transcripts("let-go");
    for id in ["unloaded", "archived"] {
        let first = sandbox.path().join("2026/12/18");
        std::fs::create_dir_all(&first).expect("a day");
        let found = first.join(format!("rollout-2026-12-18T01-00-00-{id}.jsonl"));
        std::fs::write(&found, format!("{BEGAN}\n")).expect("a rollout");
        let follow = || {
            Follow_Data {
                transcripts: transcripts.clone(),
                session_id: session(id),
                offset: Offset(0),
                milliseconds: TIME,
            }
            .emit()
        };
        let Ok(Following_Data::Followed(followed)) = follow() else {
            panic!("a follow of {id}");
        };
        assert_eq!(followed.event_vector, vec![Event::PromptSubmitted]);
        // Codex lets the thread go: nothing of it is remembered.
        match id {
            "unloaded" => assert_eq!(
                ThreadUnload_Data {
                    server: fake.server(),
                    session_id: session(id),
                }
                .emit(),
                Ok(Stopping_Data::Stopped)
            ),
            _ => assert_eq!(
                ThreadArchive_Data {
                    server: fake.server(),
                    session_id: session(id),
                }
                .emit(),
                Ok(Ending_Data::Ended)
            ),
        }
        // Its rollout, gone from where it was found and written again
        // under another day, is found there by the next Follow.
        std::fs::remove_file(&found).expect("removed");
        let second = sandbox.path().join("2026/12/19");
        std::fs::create_dir_all(&second).expect("a day");
        std::fs::write(
            second.join(format!("rollout-2026-12-19T01-00-00-{id}.jsonl")),
            format!("{ENDED}\n"),
        )
        .expect("a rollout");
        let Ok(Following_Data::Followed(followed)) = follow() else {
            panic!("a follow of {id} again");
        };
        assert_eq!(followed.event_vector, vec![Event::TurnEnded], "{id}");
    }
}

#[test]
fn a_thread_codex_unloaded_is_held_no_more_by_its_connection() {
    // The server ends the connection after the handshake, the start and the
    // unload.
    let fake = FakeServer::new(
        Box::new(|method, _| match method {
            "thread/start" => Ok(json!({ "thread": { "id": "unloaded-then-broken" } })),
            _ => Ok(json!({})),
        }),
        Some(3),
    );
    assert_eq!(
        ThreadStart_Data {
            server: fake.server(),
            directory: Directory("/work".into()),
            model: model(),
            model_id: model_id(),
        }
        .emit(),
        Ok(Starting_Data::Started(session("unloaded-then-broken")))
    );
    assert_eq!(
        ThreadUnload_Data {
            server: fake.server(),
            session_id: session("unloaded-then-broken"),
        }
        .emit(),
        Ok(Stopping_Data::Stopped)
    );
    std::thread::sleep(std::time::Duration::from_millis(100));
    // The connection broke, but it held the thread no more: its Follow is
    // not told so, and ends as its time passes.
    let (_sandbox, transcripts) = empty_transcripts("unloaded");
    assert_eq!(
        Follow_Data {
            transcripts,
            session_id: session("unloaded-then-broken"),
            offset: Offset(0),
            milliseconds: Milliseconds(300),
        }
        .emit(),
        Ok(Following_Data::Quiet)
    );
}
