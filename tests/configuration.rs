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
    assert_eq!(
        names(directory),
        vec![codex_harness_nexus_wire::MATRIX_FILE_NAME.to_owned()]
    );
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

#[test]
fn a_follow_time_of_zero_or_less_is_refused_and_nothing_is_written() {
    let sandbox = Sandbox::new("configuration-unfollowable");
    let directory = sandbox.path();
    let file = directory.join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    for milliseconds in ["0", "-1", "-60000"] {
        let output = tool(&[
            file.to_str().expect("path"),
            &format!("{{ {{ /run/codex.sock 60000 }} /sessions {EVERY_LATEST} {milliseconds} }}"),
        ]);
        assert!(!output.status.success(), "{milliseconds}: {output:?}");
        // Refused as a Follow time, not as text that is no configuration.
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("zero or less"),
            "{milliseconds}: {output:?}"
        );
        assert!(!file.exists(), "{milliseconds}");
        assert!(names(directory).is_empty(), "{milliseconds}");
    }
    // The least time above zero is written.
    let output = tool(&[
        file.to_str().expect("path"),
        &format!("{{ {{ /run/codex.sock 60000 }} /sessions {EVERY_LATEST} 1 }}"),
    ]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        MatrixFile::at(&file)
            .read()
            .expect("the archive")
            .configuration
            .milliseconds,
        Milliseconds(1)
    );
}

/// A file another writer has in the directory, whatever it is called.
const ANOTHER_WRITERS_FILE: &str = "another-writers-file";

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

#[test]
fn a_file_that_is_there_is_refused_before_the_tool_writes_anything_of_its_own() {
    let sandbox = Sandbox::new("configuration-beside-staging");
    let directory = sandbox.path();
    let name = codex_harness_nexus_wire::MATRIX_FILE_NAME;
    let path = directory.join(name);
    MatrixFile::at(&path)
        .write(&codex_harness_nexus_wire::matrix_file::Matrix::of(
            configuration(),
        ))
        .expect("a file");
    // The Nexus is writing its next Matrix: its staging file is there.
    let staging = directory.join(ANOTHER_WRITERS_FILE);
    std::fs::write(&staging, b"the Nexus's bytes in flight").expect("staged");
    let before = std::fs::read(&path).expect("the file");
    let output = tool(&[
        path.to_str().expect("path"),
        &format!("{{ {{ /run/other.sock 5000 }} /other/sessions {EVERY_LATEST} 5000 }}"),
    ]);
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(std::fs::read(&path).expect("the file"), before);
    assert_eq!(
        std::fs::read(&staging).expect("the staging file"),
        b"the Nexus's bytes in flight"
    );
    assert_eq!(
        names(directory),
        vec![ANOTHER_WRITERS_FILE.to_owned(), name.to_owned()]
    );
}

#[test]
fn a_server_time_of_zero_or_less_is_refused_and_nothing_is_written() {
    let sandbox = Sandbox::new("configuration-server-unkept");
    let directory = sandbox.path();
    let file = directory.join(codex_harness_nexus_wire::MATRIX_FILE_NAME);
    for milliseconds in ["0", "-1", "-60000"] {
        let output = tool(&[
            file.to_str().expect("path"),
            &format!("{{ {{ /run/codex.sock {milliseconds} }} /sessions {EVERY_LATEST} 45000 }}"),
        ]);
        assert!(!output.status.success(), "{milliseconds}: {output:?}");
        // Refused as a Server time, not as text that is no configuration.
        let said = String::from_utf8_lossy(&output.stderr);
        assert!(
            said.contains("Server time") && said.contains("zero or less"),
            "{milliseconds}: {output:?}"
        );
        assert!(!file.exists(), "{milliseconds}");
        assert!(names(directory).is_empty(), "{milliseconds}");
    }
    // The least time above zero is written.
    let output = tool(&[
        file.to_str().expect("path"),
        &format!("{{ {{ /run/codex.sock 1 }} /sessions {EVERY_LATEST} 45000 }}"),
    ]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        MatrixFile::at(&file)
            .read()
            .expect("the archive")
            .configuration
            .server
            .milliseconds,
        Milliseconds(1)
    );
}
