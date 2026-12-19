# Codex Harness Nexus tests

The tests of the [Codex Harness Nexus](https://github.com/LiGoldragon/codex-harness-nexus)
1.2.1, apart from its code. They run through the public surface of its crates
(`codex-harness-contract`, `codex-harness-nexus-wire`, `codex-harness-nexus`,
`codex-harness-nexus-translator`), taken by git at the one rev the workspace
pins, and through the Codex Harness package built from that same rev. Each
scenario that touches the filesystem holds a `Sandbox` (`src/lib.rs`): a
directory of its own under the temporary directory, removed when the
scenario ends.

This branch, `notion-harness`, holds the tests of the 1.2 line alone. The
scenarios of the old line (its hooks, its store and its pair) stay on `main`.

The pin is written in the workspace dependencies of `Cargo.toml`. The four
codex-harness-nexus crates are taken by git at `63c60da`, the commit of 1.2.1
on that repository's `notion-harness` branch. The shared libraries (the
Capsule's contract, the Loom and the message contract at capsule-nexus
`7710542`, the harness library at `1baa0d9`, signal, nexus, translator,
datom-codec) are pinned at the revs the codex-harness-nexus repository holds.

A new codex-harness-nexus commit is tested by changing that rev, then
`cargo update -p codex-harness-contract` (the lock) and `nix run
github:LiGoldragon/build-base#crate2nix -- generate` (`Cargo.nix`).

## What runs

- `tests/contract.rs`: the greeting of each socket, what the public
  contract's digest covers, and the refusal of a peer on another contract.
- `tests/wire.rs`: the socket names and the Matrix file's name.
- `tests/matrix_file.rs`: the Matrix written and read, what changes beyond
  the offsets, a file of an earlier format refused, the first Matrix created
  only where there is none, a variant written twice keeping the last.
- `tests/daemon.rs`: the Nexus (`Codex`) answering the public and the meta
  signal over a scripted emitter, its loops read through
  `Codex::sessions_followed`, its subscriptions through the public serving.
- `tests/framing.rs` (feature `text`): a WebSocket frame written and read
  back, a message in fragments, a ping, and an upgrade told by its status.
- `tests/rollout.rs` (feature `text`): a rollout's rows read into events, and
  a rollout followed, waited for and remembered
  (`rollout::remembered_rollout`), a Follow ending Quiet when its time passes
  and Broken when its connection breaks.
- `tests/emitting.rs` (feature `text`): every emission against a fake
  app-server on a Unix socket of its own.
- `tests/datoms.rs` (feature `text`): the inputs and outputs of the Notion's
  "By hand", read and written as datoms.
- `tests/configuration.rs` (feature `text`): the tool that writes the first
  Matrix file, run from the Codex Harness package.
- `proof/live-codex.sh`: the live proof, run by hand on a Codex app-server of
  its own, its bin directory the package's.

## Running

```sh
nix build --no-link -L .#checks.x86_64-linux.default            # every test, with every feature
CODEX_HARNESS_NEXUS_PACKAGE=$(nix build --no-link --print-out-paths .#codex-harness) \
  cargo test --locked --all-features                             # by hand
```

The scenarios that run a process of the package need
`CODEX_HARNESS_NEXUS_PACKAGE`, its directory; the flake sets it for each
check.
