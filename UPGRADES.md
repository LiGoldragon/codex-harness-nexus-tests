# Upgrades

## 0.4.1 — the audit 98s8's findings 1, 3 and 4

No greeting moves, and no pin: still `04885fe`. Tests and notes only.

- **Finding 1: the subscription test no longer races.**
  `a_subscription_opens_on_every_session_and_carries_each_change` took the
  first `Changed` after one `Followed` of two events and asserted it was
  `(Working, Tokens(7))`; the Nexus tells each event's change in turn, and
  the subscriber can take the first (`Working`, `Tokens(0)`) before the
  second is put. It now reads `Changed` values until the session is `Working`
  with 7 tokens, within the test's timeout, and asserts that state is
  reached; what the Nexus promises is the newest, never a missed newest.
- **Finding 3:** the 0.4.0 entry named the translator as 0.14.1, which no lock
  holds; it now says sub-crates at `ff0629a`, root 0.14.0 at `6c878ba`.
- **Finding 4:** `Pair`'s end now reaps the pair's leader (`child.wait()`)
  whatever `killpg` answers; a `killpg` failure and a wait failure are still
  told on standard error.
- Cargo.lock and Cargo.nix are regenerated for the version.

## 0.4.0 — the tests of Codex Harness Nexus 1.3.0: the repin of 82n3, and the pair's group ended with killpg

Follows the code's 1.3.0 (ethos-zero 52.0.1, signal 18, nexus 0.18, translator
sub-crates at `ff0629a`, root 0.14.0 at `6c878ba`). **Both greetings move**, and the tests pin the new values; 147 tests
(144 before: two more in `tests/contract.rs`, one in `tests/process.rs`).

| Greeting | 0.3.6 (1.2.8) | 0.4.0 (1.3.0) |
|---|---|---|
| public socket | `8241496181835172281` | `310933609081210913` |
| meta socket | `-9000598215315280011` | `-7711053364229943004` |

- **The repin's rules.** `tests/contract.rs` reads `<X as Greeting>::GREETING`
  and `::greeting()`/`::receipt()` (`Contracted` is read only for a type's own
  `CONTRACT_DIGEST`); the per-file `DIGEST` constants are gone, so the
  public `Input`'s digest is checked as its pinned own digest composed with
  the digests of what it names (message 0.2.0 among them), the greeting as
  the `Input`'s composed with the `Output`'s, and the Matrix's own
  `Configuration` digest (`-8339553434683042459`) is pinned. The ten emission
  structs the tests build are named as the emission names them
  (`ThreadStart`, ..., `Follow`; they were `..._Data`); the outcomes keep
  their `_Data` names.
- **The pair's group is ended with `killpg` (audit yv3h).** `Pair`'s drop no
  longer runs the `kill` program and ignores what it says: it sends `SIGKILL`
  to the pair's process group with `nix::sys::signal::killpg` (as translator's
  contract crate does, at `ff0629a`), waits for the pair, and tells a failure
  on standard error (a group already gone, `ESRCH`, has nothing left to end).
  `nix` 0.30 (feature `signal`) is a dependency of the `text` feature.
- **A dropped pair leaves nothing behind (yv3h).** New test
  `a_dropped_pair_leaves_no_nexus_or_translator_process_behind`: it starts the
  pair, waits for the public socket, reads the group from `/proc` (a Nexus
  and a translator are in it), drops the pair, and waits for the group to be
  empty.
- **The message version is named alike** in every comment: `message` 0.2.0
  and `loom` 1.3.0, from signal-message-nexus `865d0e4`.
- **Pins.** codex-harness-nexus is named at `04885fe` (Codex 1.3.0, on its
  `notion-harness` branch), was `d4c29f6`; ethos-zero `ffd49c2` (through the
  crates, in the lock); signal `1ba7c85`; nexus `b066d9d`; translator
  sub-crates together at `ff0629a`, root `6c878ba`; harness-nexus-library
  `66a018e`; capsule-nexus `f779ba5` (1.3.1); signal-message-nexus `865d0e4`;
  datom-codec `f95ddde` and protos `e1d7e96` unchanged. Cargo.lock and
  Cargo.nix are regenerated.

## 0.3.6 — the tests of Codex Harness Nexus 1.2.8

Follows the code's 1.2.8: the Capsule's contract is repinned to capsule-nexus
`e536d5d` (Capsule 1.2.5), and `message` and `loom` to message-nexus `78a777c`,
the same as the code, so the lock holds one revision of each. No greeting
moves.

| Greeting | 0.3.5 | tested |
|---|---|---|
| public socket | `8241496181835172281` | `8241496181835172281` |
| meta socket | `-9000598215315280011` | `-9000598215315280011` |

- Pins: codex-harness-nexus `d4c29f6` (Codex 1.2.8; the four crates),
  capsule-nexus `e536d5d` (capsule), message-nexus `78a777c` (loom, message).
  Cargo.nix is regenerated. 144 tests, as before.

## 0.3.5 — the pair's whole process group is ended

No greeting moves, and no pin: still `86308d0`. `tests/process.rs` started
the `codex-harness-pair` launcher and killed only it, so the Nexus and its
translator it had started outlived a test. Each pair now starts in a process
group of its own (`process_group(0)`), and `Pair`'s drop kills the whole group
with `kill -KILL -- -PID` before it kills and waits for the launcher; a pair
that ended on its own, one that was ended by a failed assertion and one that
was dropped are all cleared. As in message-nexus-tests. Nothing else in the
repository starts a process that outlives its test: `src/lib.rs` starts
threads only, and the one other `Command` (`tests/configuration.rs`) runs to
its end. 144 tests, as before.

## 0.3.4 — the tests of Codex Harness Nexus 1.2.7

Follows the code's 1.2.7 (harness-nexus 1.6.0): a socket reached but slow
stays as it was, and a Server time above zero. No greeting moves.

| Greeting | 0.3.3 | tested |
|---|---|---|
| public socket | `8241496181835172281` | `8241496181835172281` |
| meta socket | `-9000598215315280011` | `-9000598215315280011` |

- Renames followed: `MatrixFileError::FollowTimeNotKept` is `TimeNotKept {
  path, time, milliseconds }` with `codex_harness::Time` (`Follow`, `Server`);
  `tests/matrix_file.rs` matches the new variant.
- Changed expectations: a Server time of zero or less is no longer kept.
  `tests/daemon.rs`: `Configure.Server` with one is `Unconfigured` and the
  previous Server stays (above zero, `Configured`). `tests/configuration.rs`:
  the tool refuses one, exits with an error naming the Server time and
  writes nothing (it wrote and reported one before). `tests/emitting.rs`: a
  socket that hangs on its upgrade and a call of no time on a connection
  already open are `Unanswered`, not `Unadmitted`; a connect not begun for
  want of time is still `Unadmitted`.
- New: `tests/listing.rs` (feature `text`, 6): the Nexus's List over the real
  `LoadedList` emission. A late `initialize`, a refused upgrade, a late
  upgrade and a slow page 2 of `thread/loaded/list` are `Unanswered` and the
  sessions stay as they were; a refused `initialize` is `Unlisted(code)` and
  the sessions stay; a socket that cannot be connected to is `Unadmitted` and
  its Up session goes Down (control). `src/lib.rs`: `app_server::FailingServer`
  and `Handshake`, a fake app-server whose handshake fails.
- New: `tests/matrix_file.rs` (2): `read` and `create` refuse a Server time of
  zero or less with `TimeNotKept` and `Time::Server`, and `create` writes no
  file. `tests/process.rs` (1): the Nexus does not start on such a file and
  leaves it as it was; a time of 1 starts it.
- Pins: the codex-harness-nexus crates are pinned to `86308d0`, the commit of
  1.2.7 on that repository's `notion-harness` branch (the 1.2.6 pin was
  `1903f01`). Every other pin is as in 0.3.3.
- 144 tests (135 before): 6 listing, 2 matrix_file, 1 process (and two
  replaced, daemon and configuration, one for one).

## 0.3.3 — the tests of Codex Harness Nexus 1.2.6

Closes the Codex test gaps of the audit of the bqvi fixes (efhx, finding 3),
and follows the code's 1.2.6, which writes no staging name. No greeting
moves.

| Greeting | 0.3.2 | tested |
|---|---|---|
| public socket | `8241496181835172281` | `8241496181835172281` |
| meta socket | `-9000598215315280011` | `-9000598215315280011` |

- `tests/process.rs` (new, feature `text`): the Codex Harness package's pair
  run as a process. The Nexus does not start on a Matrix whose Follow time is
  0, -1 or the least integer (the pair ends, saying "no Matrix to start
  from" and "zero or less", opens no socket and leaves the file as it was);
  a Follow time of 1 starts it. With a fake app-server holding back its
  answer to `thread/loaded/list`, the Nexus's public socket is not open and
  a meta input made meanwhile is not answered; both are only once Codex has
  answered, and the session it lists loaded is Up.
- `tests/daemon.rs`: a Resume follows again a session whose Follow ended
  `Unfollowed` on its own.
- `tests/emitting.rs`: a thread Codex archived is held no more by its
  connection (the unload's scenario, for an archive).
- `src/lib.rs`: the fake app-server of `tests/emitting.rs` (`FakeServer`) is
  moved here, in `app_server`, so `tests/process.rs` shares it.
- `tests/matrix_file.rs`, `tests/configuration.rs`: no scenario names the
  Nexus's `<file>.next` any more (1.2.6 writes no staging name): a write or a
  first write leaves nothing of its own beside the file, another writer's
  file in the directory is left as it is, and a `<file>.next` that 1.2.5 left
  is not used and not removed.
- Pins: the codex-harness-nexus crates are pinned to `1903f01`, the commit of
  1.2.6 on that repository's `notion-harness` branch (the 1.2.5 pin was
  `8592cec`). All 135 tests pass against it. Every other pin is as in 0.3.2.
- 135 tests (130 before): 2 process, 1 daemon, 1 emitting, 1 matrix_file
  (and none removed).

## 0.3.2 — the tests of Codex Harness Nexus 1.2.5

The Codex Harness Nexus takes the real Message and Loom library, from
message-nexus (`2192306`), and the Capsule at capsule-nexus 1.2.4 (`e2edf14`),
in place of the capsule-nexus stand-ins. The tests' own capsule, loom and
message pins move to the same revs. The one `Message` is
`Message.[ Order.Letter Question.Letter Verbatim.Letter Paraphrased.Letter
Notice.Letter Result.Letter ]`, `Letter.{ Sender RequestId String }`.

| Greeting | 0.3.1 | tested |
|---|---|---|
| public socket | `2931359523892457800` | `8241496181835172281` |
| meta socket | `4752401567656786409` | `-9000598215315280011` |

- `tests/contract.rs`: the two greetings are the new ones.
- `src/lib.rs`: `notice(text)` is the one Notice the scenarios send, a Letter
  from `{ Test Somatic.Code }` answering `r1`. `tests/daemon.rs`,
  `tests/emitting.rs` and `tests/datoms.rs` send it where they sent
  `Notice.String`; the datom of a Send reads `Notice.{ { Test Somatic.Code }
  r1 «The fix is landed.» }`, and a turn's text is that datom written in
  Datom's layout (`tests/emitting.rs`).
- `proof/live-codex.sh`: its two Sends carry a Letter.
- Pins: capsule-nexus `e2edf14` (capsule), message-nexus `2192306` (loom,
  message). The codex-harness-nexus crates are pinned to `8592cec`, the commit of
  1.2.5 on that repository's `notion-harness` branch (the 1.2.4 pin,
  `8083f4b`, is replaced).

## 0.3.1 — the tests of Codex Harness Nexus 1.2.4

Holds the scenarios of x9rw, the fix audit's N5 and N9 to N13, on
harness-nexus 1.5.0 and codex-harness-nexus 1.7.0 (Notion), pinned at
`8083f4b`, the 1.2.4 commit. The 1.2.2 and 1.2.3 scenarios below, for what
1.2.2 builds and what 1.2.3 fixes of the audit of the tranche 2 fixes (6nbp),
stay as they were written. No greeting moves.

| Greeting | tested |
|---|---|
| public socket | `2931359523892457800` |
| meta socket | `4752401567656786409` |

- `tests/daemon.rs`: at its start the Nexus lists each socket a session is
  kept on before it follows any, a session Up only where Codex lists it
  loaded; a socket that gives no list (refusing, not reached, unanswered)
  leaves its sessions Down; a list no translator took is emitted again until
  one does, while a `List` still counts it as listing nothing; a Nexus that
  keeps no session emits nothing at its start; a `Configure.FollowTime` of
  zero or less is `Unconfigured` and changes nothing. The two scenarios that
  start a Nexus again (`begin`) script the list it now makes first.
- `tests/matrix_file.rs`: a Matrix whose Follow time is zero or less is not
  created, and a file that holds one is not read and is left as it is.
- `tests/configuration.rs`: the tool refuses a Follow time of zero or less
  and writes nothing.
- `tests/rollout.rs`: a rollout created under an older day, an older month,
  an older year or a new day of an older month is seen while its Follow
  waits.
- The codex-harness crates are pinned to `8083f4b`, the commit of 1.2.4 on
  codex-harness-nexus's `notion-harness` branch (the 1.2.2 pin, `63c60da`,
  is replaced).

For 1.2.3:

- The crates keep no surface for tests alone, so the scenarios read the
  Nexus as it tells it: `tests/daemon.rs` reads every session through a
  Subscribe (`observed`), what is kept through the Matrix file (`written`),
  and whether a loop goes on by the Follows it emits (`follows_stay`), where
  it read `Codex::observed`, `Codex::matrix` and `Codex::sessions_followed`.
  `tests/rollout.rs` reads remembering by what a Follow watches, where it read
  `rollout::remembered_rollout`. A fake app-server's framing, a server's
  unmasked frames, is `src/lib.rs`'s `app_server`, where it was
  `framing::server_frame` and `server_text`.
- `tests/daemon.rs`: every failure reaches the subscriber beside the
  session's newest change (N12); a reset due whose model has no Latest is
  dropped and publishes nothing (N12); a `HarnessReset` follows its session
  where no loop does (N13); a Server time of zero is kept (N9).
- `tests/emitting.rs`: the pages of one list share the emission's one time;
  a connection whose call outlasts its time is recycled, its thread's Follow
  told, and the next emission opens a new one (N10); a Server time of zero
  or less begins no call, on no connection or an open one (N9); an unknown
  outcome of a reset's consume is unanswered; an answer longer than a signal
  is dropped and unanswered; a thread Codex unloaded or archived has its
  rollout found anew, and is held no more by its connection (N13).
- `tests/framing.rs`: a message longer than its bound is dropped, whole or in
  fragments, and the next is read; a length a peer states is not allocated
  (N13).
- `tests/matrix_file.rs` and `tests/configuration.rs`: a first Matrix leaves
  the Nexus's staging file as it is, and the tool refuses a file there
  before it writes anything of its own (N5); the tool writes a Server time of
  zero and reports it (N9).

For 1.2.4 (Notion codex-harness-nexus 1.7.0 and harness-nexus 1.5.0):

- `tests/daemon.rs`: the scripted emitter answers each emission with the
  first answer scripted of its kind (or one that tells it unobserved), keeps
  what it answered in the order it answered it, can hold one emission's
  answer until the test opens it (`Scripted::hold`), and can end a Follow
  with any `Unobserved` (`Followed::unobserved`).
- New: a row writes no file, and is written with the next change that
  cannot be read again; a Nexus that starts again reads the rows after the
  offset written again, and a session Down has its rows read once then
  rests; a List tells every session, and only a socket that cannot be
  reached puts its sessions Down (at the start too); a Follow that ends with
  no outcome in any way takes its session Down; one that ends `Unfollowed`
  is followed again by a `Configure.Transcripts` and by a kept
  `HarnessReset`; a reset kept waits out a turn begun by `Sent`; a Stop, an
  End and a Send that cross a reset hold, and go to the harness brought up.
- Changed to the Notion: the scenarios that read rows, work in flight or an
  adopted session's offset from the file (a row writes no file now); the
  list at the start and a `List` no translator took (as they were); the
  start's Follows (a session Down is read once).
- `tests/emitting.rs`: a connection whose call outlasts its time is kept,
  with its threads, and the next emission is made on it, where 1.2.3
  recycled it.
- `tests/matrix_file.rs`: `changed_beyond_rows`, where it was
  `changed_beyond_offsets`.
- `tests/datoms.rs`: the Notion's by-hand Follow time, 600000.

## 0.3.0 — the tests of Codex Harness Nexus 1.2.1, in a repository of their own

The tests move here from codex-harness-nexus (audit A4, vision testing),
which removes them in 1.2.1. On this branch, `notion-harness`, they replace
the scenarios of the old line (0.2.0 and before: its hooks, its store and its
pair), which stay on `main`. Nothing of what they test changes: the 96 tests
that ran there run here, and pass.

| Greeting | tested |
|---|---|
| public socket | `2931359523892457800` |
| meta socket | `4752401567656786409` |

- The workspace is on the build base, as codex-harness-nexus is, and takes
  the codex-harness crates by git and the shared libraries at the pins that
  repository uses: capsule-nexus `7710542` (the Capsule's contract, the Loom
  and the message contract), harness-nexus-library `1baa0d9`, signal
  `f8483cd`, nexus `7708f8f`, translator `ec49803` and `1c5c8f1`,
  datom-codec `f95ddde`. The codex-harness crates are taken by git at
  `63c60da`, the 1.2.1 commit on codex-harness-nexus's `notion-harness`
  branch.
- Every test goes through a crate's public surface or a binary of the package
  built from the pinned rev. The daemon's tests run over its public `Emitter`,
  the script a local type; what they read inside the crate before, they read
  through what codex-harness-nexus 1.2.1 exposes: `Codex::sessions_followed`,
  the framing's opcodes and bits (`TEXT`, `CONTINUATION`, `CLOSE`, `PING`,
  `PONG`, `FINAL`, `MASKED`), and `rollout::remembered_rollout`.
- Each scenario on the filesystem holds a `Sandbox`, removed when it ends:
  the daemon's Matrix files, the Matrix files, the rollouts' transcripts, and
  the fake app-servers' sockets.
- The configuration tool's tests run it from the package
  (`CODEX_HARNESS_NEXUS_PACKAGE`), as the flake sets it.
- `proof/live-codex.sh`, the live proof, moves here; its bin directory is the
  package's, whose `codex-harness-pair` takes the place alone.
