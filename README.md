# Codex Harness Nexus tests

The tests of the [Codex Harness Nexus](https://github.com/LiGoldragon/codex-harness-nexus)
1.3.0, apart from its code. They run through the public surface of its crates
(`codex-harness-contract`, `codex-harness-nexus-wire`, `codex-harness-nexus`,
`codex-harness-nexus-translator`), taken by git at the one rev the workspace
pins, and through the Codex Harness package built from that same rev. Each
scenario that touches the filesystem holds a `Sandbox` (`src/lib.rs`): a
directory of its own under the temporary directory, removed when the
scenario ends.

This branch, `notion-harness`, holds the tests of the 1.2 and 1.3 lines alone. The
scenarios of the old line (its hooks, its store and its pair) stay on `main`.

The pin is written in the workspace dependencies of `Cargo.toml`. The four
codex-harness-nexus crates are named at `04885fe`, the commit of Codex 1.3.0, pushed to its
`notion-harness` branch. The shared libraries are
the revs of the repin 82n3: signal `1ba7c85` (18.0.0), nexus `b066d9d`
(nexus 0.18.0, nexus-serving 0.13.0), the translator sub-crates together at
`ff0629a` (translator-contract 0.7.0, translator-serving 0.15.2) with the
translator root at `6c878ba`, the Capsule's contract at capsule-nexus
`f779ba5` (1.3.1), `message` (0.2.0) and `loom` (1.3.0) at signal-message-nexus
`865d0e4`, the harness library at `66a018e` (1.1.0), and datom-codec
`f95ddde`.

A new codex-harness-nexus commit is tested by changing that rev, then
`cargo update -p codex-harness-contract` (the lock) and `nix run
github:LiGoldragon/build-base#crate2nix -- generate` (`Cargo.nix`).

## What runs

- `tests/contract.rs`: the greeting of each socket (`<Input as Greeting>::GREETING`:
  public `310933609081210913`, meta `-7711053364229943004`), a greeting as its
  `Input`'s digest composed with its `Output`'s, what the public `Input`'s
  digest covers (message 0.2.0 among it), the Matrix's own digest, and the
  refusal of a peer on another contract.
- `tests/wire.rs`: the socket names and the Matrix file's name.
- `tests/matrix_file.rs`: the Matrix written and read, what changes beyond
  the rows (what cannot be read again), a file of an earlier format refused, the first Matrix created
  only where there is none, a variant written twice keeping the last, and a
  Follow time or a Server time of zero or less (`TimeNotKept`, naming which)
  neither created nor read.
- `tests/daemon.rs`: the Nexus (`Codex`) answering the public and the meta
  signal over a scripted emitter, read as it tells it: every session through
  a Subscribe, what it keeps through its Matrix file, its loops by the
  Follows they emit, its subscriptions through the public serving; every
  failure told, each session's newest change alone;
  its start (`Codex::begin`), each socket listed before any session is
  followed, then each session's rows after the offset written read again;
  a row writing no file; a List where only a socket that cannot be reached
  puts its sessions Down; a Follow that ends with no outcome reading Down,
  and one that ends `Unfollowed` followed again by a `Configure.Transcripts`
  or a `HarnessReset`; a Stop, an End and a Send that cross a reset, the
  order Codex did them in read from the script; a reset kept waiting out a
  turn begun by `Sent`; a Follow time or a Server time of zero or less
  `Unconfigured`, the previous one kept.
- `tests/framing.rs` (feature `text`): a WebSocket frame written and read
  back, a message in fragments, a ping, a message longer than its bound
  dropped unheld, and an upgrade told by its status. A server's frames are
  written by the fake app-server's framing, `src/lib.rs`'s `app_server`.
- `tests/rollout.rs` (feature `text`): a rollout's rows read into events, and
  a rollout followed, waited for and remembered, a Follow ending Quiet when its time passes
  and Broken when its connection breaks, and a rollout created under any
  day's directory seen while its Follow waits.
- `tests/emitting.rs` (feature `text`): every emission against a fake
  app-server on a Unix socket of its own: one time for an emission's calls,
  a connection kept, with its threads, when a call outlasts it, a Server
  time of zero (no call begun: `Unadmitted` where the connect is not begun,
  `Unanswered` on a socket already reached), and
  what the translator keeps of a thread let go.
- `tests/listing.rs` (feature `text`): the Nexus's List over the translator's
  own `LoadedList` emission against a fake app-server (`FailingServer`,
  `src/lib.rs`) that is reached and then is late or refuses: a late
  `initialize`, a refused upgrade, a late upgrade (the deadline spent in the
  handshake) and a slow second page are `Unanswered`, a refused `initialize`
  is `Unlisted` with Codex's code, and the sessions stay as they were; a
  socket that cannot be connected to is the control, `Unadmitted`, and its
  sessions go Down.
- `tests/datoms.rs` (feature `text`): the inputs and outputs of the Notion's
  "By hand", read and written as datoms.
- `tests/configuration.rs` (feature `text`): the tool that writes the first
  Matrix file, run from the Codex Harness package, refusing a Follow time or a Server time of
  zero or less, and a file there before it writes anything of its own.
- `tests/process.rs` (feature `text`): the package's pair run as a process
  over a fake app-server: the Nexus not starting on a Matrix whose Follow
  time or Server time is zero or less, and no input answered before it has asked each socket
  what it holds, and a dropped pair leaving no Nexus or translator process
  behind (the pair's group read from `/proc`, ended with `killpg`; a failure
  to end it is told on standard error). `src/lib.rs` holds the fake app-server (`FakeServer`) it
  shares with `tests/emitting.rs`.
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
