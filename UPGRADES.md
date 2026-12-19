# Upgrades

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
