//! The inputs and the outputs of the Notion's "By hand", read and written as
//! their datoms, through the public surface of `codex-harness-contract` and
//! the shared translator's text lane.

use capsule::signal::{Directory, Model, SextupleEffort};
use codex_harness::meta;
use codex_harness::signal::{
    Credits, Failed_Data, Input, Minutes, Observed, Output, Percent, Presence, Quota, ResetsAt,
    Send_Data, Start_Data, Window,
};
use harness::{Failure, Flow, SessionId, State, Tokens};
use loom::{Aspect, Domain, Faculty, ThreadName};
use shared_translator::{decode, encode};
use translator_serving::{Budgeting, ValidTextBudget};

const SESSION: &str = "019b2f6e-8c41-7d2a-9e55-3f0a6c1d4b72";
const OTHER: &str = "019a77d0-2e19-7c3b-8f04-51b9d6e2a3c8";

fn read<Value: datom_codec::Composing>(text: &str) -> Value {
    decode::<Value>(text, &mut ValidTextBudget::MAXIMUM.budget()).expect(text)
}

fn session(id: &str) -> SessionId {
    SessionId(id.into())
}

fn thread_name(domain: &str) -> ThreadName {
    ThreadName {
        domain: Domain(domain.into()),
        aspect: Aspect::Somatic(Faculty("Code".into())),
    }
}

#[test]
fn the_inputs_of_the_notion_are_read() {
    assert_eq!(
        read::<Input>(
            "Start.{
              { Capsule Somatic.Code }
              Astra.Medium
              /home/li/primary }"
        ),
        Input::Start(Start_Data {
            thread_name: thread_name("Capsule"),
            model: Model::Astra(SextupleEffort::Medium),
            directory: Directory("/home/li/primary".into()),
        })
    );
    assert_eq!(
        read::<Input>(&format!(
            "Send.{{ {SESSION} Notice.{{ {{ Test Somatic.Code }} r1 «The fix is landed.» }} }}"
        )),
        Input::Send(Send_Data {
            session_id: session(SESSION),
            message: codex_harness_nexus_tests::notice("The fix is landed."),
        })
    );
    assert_eq!(read::<Input>("List"), Input::List);
    assert_eq!(read::<Input>("Subscribe"), Input::Subscribe);
    assert_eq!(read::<Input>("Meter"), Input::Meter);
    assert_eq!(read::<Input>("Redeem"), Input::Redeem);
    for (text, input) in [
        (
            "HarnessReset",
            Input::HarnessReset as fn(SessionId) -> Input,
        ),
        ("Stop", Input::Stop),
        ("Resume", Input::Resume),
        ("End", Input::End),
        ("Interrupt", Input::Interrupt),
    ] {
        assert_eq!(
            read::<Input>(&format!("{text}.{SESSION}")),
            input(session(SESSION))
        );
    }
}

#[test]
fn the_outputs_of_the_notion_are_written_and_read_back() {
    let listed = Output::Listed(vec![
        Observed {
            session_id: session(SESSION),
            thread_name: thread_name("Capsule"),
            model: Model::Astra(SextupleEffort::Medium),
            state: State::Flowing(Flow::Working),
            tokens: Tokens(48_210),
            presence: Presence::Up,
        },
        Observed {
            session_id: session(OTHER),
            thread_name: thread_name("Loom"),
            model: Model::Sol(SextupleEffort::High),
            state: State::Flowing(Flow::Rested),
            tokens: Tokens(131_540),
            presence: Presence::Down,
        },
    ]);
    let written = format!(
        "Listed.[
          {{ {SESSION} {{ Capsule Somatic.Code }} Astra.Medium Flowing.Working 48210 Up }}
          {{ {OTHER} {{ Loom Somatic.Code }} Sol.High Flowing.Rested 131540 Down }} ]"
    );
    assert_eq!(read::<Output>(&written), listed);
    assert_eq!(read::<Output>(&encode(&listed)), listed);
    let metered = Output::Metered(Quota {
        window_vector: vec![
            Window {
                minutes: Minutes(300),
                percent: Percent(42),
                resets_at: ResetsAt(1_797_638_400),
            },
            Window {
                minutes: Minutes(10_080),
                percent: Percent(81),
                resets_at: ResetsAt(1_798_156_800),
            },
        ],
        credits: Credits(1),
    });
    assert_eq!(
        read::<Output>(
            "Metered.{
              [ { 300 42 1797638400 }
                { 10080 81 1798156800 } ]
              1 }"
        ),
        metered
    );
    assert_eq!(read::<Output>(&encode(&metered)), metered);
    for (text, output) in [
        ("Adopted", Output::Adopted),
        ("Stopped", Output::Stopped),
        ("Resumed", Output::Resumed),
        ("Reset", Output::Reset),
        ("Ended", Output::Ended),
        ("Sent", Output::Sent),
        ("Interrupted", Output::Interrupted),
        ("Redeemed", Output::Redeemed),
        ("Unredeemable", Output::Unredeemable),
        ("Unknown", Output::Unknown),
        ("Unlaunchable", Output::Unlaunchable),
        ("Down", Output::Down),
        ("Refused.-32600", Output::Refused(-32600)),
    ] {
        assert_eq!(read::<Output>(text), output);
        assert_eq!(encode(&output), text);
    }
    assert_eq!(
        read::<Output>(&format!("Started.{SESSION}")),
        Output::Started(session(SESSION))
    );
    assert_eq!(
        read::<Output>("Unobserved.Unanswered"),
        Output::Unobserved(nexus::Unobserved::Unanswered)
    );
    let failed = Output::Failed(Failed_Data {
        session_id: session(SESSION),
        failure: Failure("stream disconnected before completion".into()),
    });
    assert_eq!(
        read::<Output>(&format!(
            "Failed.{{ {SESSION} «stream disconnected before completion» }}"
        )),
        failed
    );
    assert_eq!(read::<Output>(&encode(&failed)), failed);
}

#[test]
fn the_meta_inputs_of_the_notion_are_read_and_answered_as_they_were_asked() {
    // Each is read as the Notion writes it; the encoder breaks a struct of
    // two fields over lines where one is not a plain word, which reads as
    // the same.
    for (asked, answered, encoded) in [
        (
            "Configure.Server.{ /example/run/codex.sock 60000 }",
            "Configured.Server.{ /example/run/codex.sock 60000 }",
            "Configured.Server.{ /example/run/codex.sock 60000 }",
        ),
        (
            "Configure.Transcripts./example/codex/sessions",
            "Configured.Transcripts./example/codex/sessions",
            "Configured.Transcripts./example/codex/sessions",
        ),
        (
            "Configure.Latest.{ Astra.Medium gpt-6.4-astra }",
            "Configured.Latest.{ Astra.Medium gpt-6.4-astra }",
            "Configured.Latest.{\n  Astra.Medium\n  gpt-6.4-astra }",
        ),
        (
            "Configure.FollowTime.600000",
            "Configured.FollowTime.600000",
            "Configured.FollowTime.600000",
        ),
    ] {
        let meta::Input::Configure(set) = read::<meta::Input>(asked);
        assert_eq!(
            read::<meta::Output>(answered),
            meta::Output::Configured(set.clone())
        );
        assert_eq!(
            read::<meta::Output>(encoded),
            read::<meta::Output>(answered)
        );
        assert_eq!(encode(&meta::Output::Configured(set)), encoded);
    }
}

#[test]
fn a_configure_that_could_not_be_kept_is_unconfigured() {
    assert_eq!(
        read::<meta::Output>("Unconfigured"),
        meta::Output::Unconfigured
    );
    assert_eq!(encode(&meta::Output::Unconfigured), "Unconfigured");
}
