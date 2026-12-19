//! The Codex Harness Nexus's contracts, through the public surface of
//! `codex-harness-contract`: what each contract's digest covers, and what
//! each socket greets and refuses.

use harness::SessionId;
use loom::ThreadName;
use signal::{ContractDigest, Contracted, Greeting, Handshake, HandshakeReceipt};

/// These two values identify the 1.3 wire to outside clients: the public
/// socket's greeting and the meta socket's, each the digest of its `Input`
/// composed with that of its `Output`.
#[test]
fn both_sockets_greet_the_release_peer() {
    assert_eq!(
        <codex_harness::signal::Input as Greeting>::GREETING,
        ContractDigest(310_933_609_081_210_913)
    );
    assert_eq!(
        <codex_harness::meta::Input as Greeting>::GREETING,
        ContractDigest(-7_711_053_364_229_943_004)
    );
    assert_eq!(
        <codex_harness::signal::Input as Greeting>::greeting().contract_digest,
        <codex_harness::signal::Input as Greeting>::GREETING
    );
}

/// The greeting is the `Input`'s digest composed with the `Output`'s, so a
/// change in either moves it.
#[test]
fn a_greeting_is_the_inputs_digest_composed_with_the_outputs() {
    assert_eq!(
        <codex_harness::signal::Input as Greeting>::GREETING,
        Handshake::composed(
            <codex_harness::signal::Input as Contracted>::CONTRACT_DIGEST,
            &[<codex_harness::signal::Output as Contracted>::CONTRACT_DIGEST],
        ),
    );
    assert_eq!(
        <codex_harness::meta::Input as Greeting>::GREETING,
        Handshake::composed(
            <codex_harness::meta::Input as Contracted>::CONTRACT_DIGEST,
            &[<codex_harness::meta::Output as Contracted>::CONTRACT_DIGEST],
        ),
    );
}

/// The public `Input`'s digest covers what it names from the harness, the
/// Loom, the Capsule and the message contract (message 0.2.0, from
/// signal-message-nexus), so a change in any of them changes the greeting.
#[test]
fn the_public_input_covers_what_it_names() {
    let thread = <ThreadName as Contracted>::CONTRACT_DIGEST;
    let model = <capsule::signal::Model as Contracted>::CONTRACT_DIGEST;
    let directory = <capsule::signal::Directory as Contracted>::CONTRACT_DIGEST;
    let session = <SessionId as Contracted>::CONTRACT_DIGEST;
    assert_eq!(
        <codex_harness::signal::Input as Contracted>::CONTRACT_DIGEST,
        Handshake::composed(
            ContractDigest(3_639_345_579_779_455_865),
            &[
                thread,
                model,
                directory,
                session,
                thread,
                model,
                directory,
                session,
                session,
                session,
                session,
                session,
                <message::signal::Message as Contracted>::CONTRACT_DIGEST,
                session,
            ],
        ),
    );
}

/// The Matrix bears a digest of its own, which the file does not carry.
#[test]
fn the_matrix_bears_its_own_digest() {
    assert_eq!(
        <codex_harness::matrix::Configuration as Contracted>::CONTRACT_DIGEST,
        ContractDigest(-8_339_553_434_683_042_459)
    );
}

#[test]
fn a_peer_on_another_contract_is_refused_with_the_current_greeting() {
    let other = Handshake {
        contract_digest: ContractDigest(1),
    };
    let public = <codex_harness::signal::Input as Greeting>::GREETING;
    let meta = <codex_harness::meta::Input as Greeting>::GREETING;
    assert_eq!(
        <codex_harness::signal::Input as Greeting>::receipt(&other),
        HandshakeReceipt::ContractMismatch(public)
    );
    assert_eq!(
        <codex_harness::signal::Input as Greeting>::receipt(
            &<codex_harness::meta::Input as Greeting>::greeting()
        ),
        HandshakeReceipt::ContractMismatch(public)
    );
    assert_eq!(
        <codex_harness::meta::Input as Greeting>::receipt(
            &<codex_harness::signal::Input as Greeting>::greeting()
        ),
        HandshakeReceipt::ContractMismatch(meta)
    );
    assert_eq!(
        <codex_harness::signal::Input as Greeting>::receipt(
            &<codex_harness::signal::Input as Greeting>::greeting()
        ),
        HandshakeReceipt::Greeted(public)
    );
}
