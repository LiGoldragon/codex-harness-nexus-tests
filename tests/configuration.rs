//! The tool that writes the Nexus's first Matrix file, run from the Codex
//! Harness package: the archive it writes is the one the Nexus reads, and it
//! writes none where one is there. Each scenario is in a sandbox of its own.

use capsule::signal::{
    Latest, Latests, Milliseconds, Model, ModelId, QuintupleEffort, SextupleEffort,
};
use codex_harness::matrix::Configuration;
use codex_harness::signal::{Server, Socket};
use codex_harness_nexus_tests::{package_binary, Sandbox};
use codex_harness_nexus_wire::matrix_file::MatrixFile;
use harness::{SessionId, Transcripts};
use std::process::Command;

/// One Latest for every variant of Model, each at one of its efforts.
const EVERY_LATEST: &str = "[ { Fable.Low claude-fable-5-2 } { Opus.Medium claude-opus-5-5 } \
     { Sonnet.High claude-sonnet-5-5 } { Haiku.Max claude-haiku-5-5 } \
     { Astra.Medium gpt-6.3-astra } { Sol.Ultra gpt-6.2-sol } \
     { Luna.ExtraHigh gpt-6-luna } { Terra.Low gpt-6.1-terra } ]";

fn tool(arguments: &[&str]) -> std::process::Output {
    Command::new(package_binary("codex-harness-configuration"))
        .args(arguments)
        .output()
        .expect("run the tool")
}

fn latest(model: Model, id: &str) -> Latest {
    Latest {
        model,
        model_id: ModelId(id.into()),
    }
}

fn configuration() -> Configuration {
    Configuration {
        server: Server {
            socket: Socket("/run/codex.sock".into()),
            milliseconds: Milliseconds(60_000),
        },
        transcripts: Transcripts("/home/li/.codex/sessions".into()),
        milliseconds: Milliseconds(45_000),
        latests: Latests(vec![
            latest(Model::Fable(QuintupleEffort::Low), "claude-fable-5-2"),
            latest(Model::Opus(QuintupleEffort::Medium), "claude-opus-5-5"),
            latest(Model::Sonnet(QuintupleEffort::High), "claude-sonnet-5-5"),
            latest(Model::Haiku(QuintupleEffort::Max), "claude-haiku-5-5"),
            latest(Model::Astra(SextupleEffort::Medium), "gpt-6.3-astra"),
            latest(Model::Sol(SextupleEffort::Ultra), "gpt-6.2-sol"),
            latest(Model::Luna(QuintupleEffort::ExtraHigh), "gpt-6-luna"),
            latest(Model::Terra(SextupleEffort::Low), "gpt-6.1-terra"),
        ]),
    }
}

#[test]
fn the_file_it_writes_is_the_matrix_the_nexus_reads() {
    let sandbox = Sandbox::new("configuration-written");
    let directory = sandbox.path();
    let file = directory.join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    let output = tool(&[
        file.to_str().expect("path"),
        &format!("{{ {{ /run/codex.sock 60000 }} /home/li/.codex/sessions {EVERY_LATEST} 45000 }}"),
    ]);
    assert!(output.status.success(), "{output:?}");
    let matrix = MatrixFile::at(&file).read().expect("the archive");
    assert_eq!(matrix.configuration, configuration());
    assert!(matrix.sessions.0.is_empty() && matrix.resets.0.is_empty());
    assert!(!directory
        .join(format!(
            "{}.next",
            codex_harness_nexus_wire::MATRIX_FILE_NAME
        ))
        .exists());
}

#[test]
fn a_file_that_is_there_is_refused_and_left_as_it_is() {
    let sandbox = Sandbox::new("configuration-kept");
    let directory = sandbox.path();
    let path = directory.join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    let file = MatrixFile::at(&path);
    let mut kept = codex_harness_nexus_wire::matrix_file::Matrix::of(configuration());
    kept.resets.0.push(SessionId("019b2f6e".into()));
    file.write(&kept).expect("a file");
    let before = std::fs::read(&path).expect("the file");
    let output = tool(&[
        path.to_str().expect("path"),
        &format!("{{ {{ /run/other.sock 5000 }} /other/sessions {EVERY_LATEST} 5000 }}"),
    ]);
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(std::fs::read(&path).expect("the file"), before);
    // A file of any other format is refused all the same.
    std::fs::write(&path, b"an earlier format").expect("written");
    let output = tool(&[
        path.to_str().expect("path"),
        &format!("{{ {{ /run/codex.sock 60000 }} /sessions {EVERY_LATEST} 60000 }}"),
    ]);
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(
        std::fs::read(&path).expect("the file"),
        b"an earlier format"
    );
}

#[test]
fn a_configuration_may_hold_a_latest_for_some_models_and_one_for_a_variant_at_most() {
    let sandbox = Sandbox::new("configuration-partial");
    let directory = sandbox.path();
    let file = directory.join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    let output = tool(&[
        file.to_str().expect("path"),
        "{ { /run/codex.sock 60000 } /sessions [ { Haiku.Low claude-haiku-5-5 } { Astra.Low gpt-6.2-astra } { Astra.Ultra gpt-6.3-astra } ] 60000 }",
    ]);
    assert!(output.status.success(), "{output:?}");
    let matrix = MatrixFile::at(&file).read().expect("the archive");
    assert_eq!(
        matrix.configuration.latests,
        Latests(vec![
            latest(Model::Haiku(QuintupleEffort::Low), "claude-haiku-5-5"),
            latest(Model::Astra(SextupleEffort::Ultra), "gpt-6.3-astra"),
        ])
    );
}

#[test]
fn what_is_not_a_configuration_writes_nothing() {
    let sandbox = Sandbox::new("configuration-refused");
    let directory = sandbox.path();
    let file = directory.join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    let output = tool(&[
        file.to_str().expect("path"),
        "{ { /run/codex.sock 60000 } /sessions [ Haiku ] 60000 }",
    ]);
    assert!(!output.status.success());
    // A configuration of the 1.1 form, its Server a bare socket and no
    // times given, is not one: every value is given here.
    let old = tool(&[
        file.to_str().expect("path"),
        "{ /run/codex.sock /sessions [ { Haiku.Low claude-haiku-5-5 } ] }",
    ]);
    assert!(!old.status.success());
    // Nor one that leaves out the Follow time.
    let untimed = tool(&[
        file.to_str().expect("path"),
        "{ { /run/codex.sock 60000 } /sessions [ { Haiku.Low claude-haiku-5-5 } ] }",
    ]);
    assert!(!untimed.status.success());
    assert!(!file.exists());
    assert!(!tool(&[]).status.success());
}
