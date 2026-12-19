//! The Codex Harness Nexus's contracts, through the public surface of
//! `codex-harness-contract`: what each contract's digest covers, and what
//! each socket greets and refuses.

use signal::{ContractDigest, Contracted, Handshake, HandshakeReceipt};

/// These two values identify the 1.2 wire to outside clients: the public
/// socket's greeting and the meta socket's, each the digest of its contract
/// and of the contracts it imports.
#[test]
fn both_sockets_greet_the_release_peer() {
    assert_eq!(
        codex_harness::signal::Input::greeting().contract_digest,
        ContractDigest(8_241_496_181_835_172_281)
    );
    assert_eq!(
        codex_harness::meta::Input::greeting().contract_digest,
        ContractDigest(-9_000_598_215_315_280_011)
    );
}

/// The public contract covers what it imports, so a change in the harness,
/// the Loom, the Capsule or the message contract changes the greeting.
#[test]
fn the_public_contract_covers_what_it_imports() {
    assert_eq!(
        codex_harness::signal::DIGEST,
        Handshake::composed(
            ContractDigest(2_953_397_253_674_528_591),
            &[
                nexus::DIGEST,
                harness::DIGEST,
                loom::DIGEST,
                capsule::signal::DIGEST,
                message::signal::DIGEST,
            ],
        ),
    );
}

#[test]
fn a_peer_on_another_contract_is_refused_with_the_current_digest() {
    let other = Handshake {
        contract_digest: ContractDigest(1),
    };
    assert_eq!(
        codex_harness::signal::Input::receipt(&other),
        HandshakeReceipt::ContractMismatch(codex_harness::signal::DIGEST)
    );
    assert_eq!(
        codex_harness::signal::Input::receipt(&codex_harness::meta::Input::greeting()),
        HandshakeReceipt::ContractMismatch(codex_harness::signal::DIGEST)
    );
    assert_eq!(
        codex_harness::meta::Input::receipt(&codex_harness::signal::Input::greeting()),
        HandshakeReceipt::ContractMismatch(codex_harness::meta::DIGEST)
    );
}
