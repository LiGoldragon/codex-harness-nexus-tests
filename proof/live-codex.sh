#!/usr/bin/env bash
# The live proof of the Codex Harness Nexus 1.2.4, on a Codex app-server of its own.
#
#   proof/live-codex.sh <bin-dir> [<directory>]
#
# <bin-dir> holds codex-harness, codex-harness-meta, codex-harness-configuration,
# codex-harness-pair, codex-harness-nexus and codex-harness-translator: the bin/
# of the Codex Harness package of the pinned rev (`nix build --no-link
# --print-out-paths .#codex-harness`), whose codex-harness-pair takes the place
# alone and starts that package's daemon and translator on its bounds.
# <directory> is where the thread works (a temporary directory when not given).
#
# The app-server is started here, listening on a Unix socket of a temporary
# directory, with a Codex home of its own: it is not the user's daemon and
# shares nothing with it. With no login, no turn can be billed: a Start, a
# List, a Stop, a Resume, an End and a Subscribe are answered, a Send is
# taken and its turn fails, a Meter is refused. With CODEX_LOGIN_FROM naming
# a Codex home, its auth.json alone is copied into the private home (removed
# with it on exit), so the model answers and the quota is read; nothing of
# that home is changed.
# The configuration tool writes the first Matrix file with every value: the
# Server's socket and how long a call to it may take (CODEX_CALL_MILLISECONDS,
# 60000 when not given), the transcripts, the Latests, and how long a Follow
# waits for its rollout to grow (CODEX_FOLLOW_MILLISECONDS, 600000 when not
# given); a second run of the tool on the same file is refused. Both times
# are configured again on meta, the Follow time at half of it, and a Follow
# that passes it with no growth answers Quiet and is emitted again while its
# session's harness is up.
# The configuration holds a Latest for every model but Luna: a Start of Luna
# is answered Unlaunchable, and keeps nothing. Astra's Latest is written at
# Low, then replaced by a Configure.Latest written at Medium; the thread, started
# at Astra.Low, runs on the id of the replacement (a rollout shows it, logged in).
# On exit, whatever happened, the pair and the app-server are stopped.
set -euo pipefail

bin=${1:?usage: live-codex.sh <bin-dir> [<directory>]}
base=$(mktemp -d)
directory=${2:-$base/work}
mkdir -p "$directory"

export XDG_RUNTIME_DIR=$base/run
export XDG_STATE_HOME=$base/state
export XDG_CONFIG_HOME=$base/config
mkdir -p "$XDG_RUNTIME_DIR" "$XDG_STATE_HOME" "$XDG_CONFIG_HOME/nexus"
export CODEX_HOME=$base/codex-home
mkdir -p "$CODEX_HOME"
if [[ -n ${CODEX_LOGIN_FROM:-} ]]; then
  install -m 600 "$CODEX_LOGIN_FROM/auth.json" "$CODEX_HOME/auth.json"
fi

place_name=proof
runtime_place=$XDG_RUNTIME_DIR/nexus/$place_name
state_place=$XDG_STATE_HOME/nexus/$place_name
mkdir -p "$runtime_place" "$state_place"
printf '{ %s }\n' "$place_name" >"$XDG_CONFIG_HOME/nexus/codex-harness.datom"

server_pid=
pair_pid=
subscribe_pid=
cleanup() {
  status=$?
  set +e
  for pid in "$subscribe_pid" "$pair_pid" "$server_pid"; do
    [[ -z $pid ]] || { kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; }
  done
  rm -rf "$base"
  exit "$status"
}
trap cleanup EXIT

say() { printf '%s\n' "$*"; }
ask() { # ask <command> <datom>: runs it, prints the datom and its answer, keeps the answer
  reply=$("$bin/$1" "$2")
  say "$1 '$2'"
  say "  $reply"
}

socket=$base/codex.sock
codex app-server --listen "unix://$socket" >"$base/server.log" 2>&1 &
server_pid=$!
for _ in $(seq 1 100); do
  [[ -S $socket ]] && break
  sleep .1
done
[[ -S $socket ]] || { cat "$base/server.log" >&2; exit 1; }

transcripts=$CODEX_HOME/sessions
call_milliseconds=${CODEX_CALL_MILLISECONDS:-60000}
follow_milliseconds=${CODEX_FOLLOW_MILLISECONDS:-600000}
configuration="{ { $socket $call_milliseconds } $transcripts [ { Fable.Low claude-fable-5-2 } { Opus.Low claude-opus-5-5 } { Sonnet.Low claude-sonnet-5-5 } { Haiku.Low claude-haiku-5-5 } { Astra.Low gpt-5.5 } { Sol.Low gpt-5.5 } { Terra.Low gpt-5.5 } ] $follow_milliseconds }"
"$bin/codex-harness-configuration" "$state_place/codex-harness-matrix.signal" "$configuration"
# Only the Nexus writes over its Matrix file: a second first configuration is refused.
if "$bin/codex-harness-configuration" "$state_place/codex-harness-matrix.signal" "$configuration" 2>/dev/null; then
  echo "the configuration tool wrote over a Matrix file" >&2; exit 1
fi
say "codex-harness-configuration refuses a place that has its Matrix file"
place="{ $place_name $runtime_place $state_place }"
"$bin/codex-harness-pair" "$place" >"$base/pair.log" 2>&1 &
pair_pid=$!
for _ in $(seq 1 200); do
  [[ -S $runtime_place/codex-harness.sock && -S $runtime_place/codex-harness-translator.sock ]] && break
  kill -0 "$pair_pid" 2>/dev/null || { cat "$base/pair.log" >&2; exit 1; }
  sleep .05
done
[[ -S $runtime_place/codex-harness.sock ]] || { cat "$base/pair.log" >&2; exit 1; }

ask codex-harness-meta "Configure.Server.{ $socket $call_milliseconds }"
ask codex-harness-meta "Configure.Transcripts.$transcripts"
ask codex-harness-meta "Configure.FollowTime.$((follow_milliseconds / 2))"
astra_id=${CODEX_ASTRA_ID:-gpt-6.3-astra}
ask codex-harness-meta "Configure.Latest.{ Astra.Medium $astra_id }"

"$bin/codex-harness" Subscribe >"$base/subscribe.log" 2>&1 &
subscribe_pid=$!

ask codex-harness "Start.{ { Proof Somatic.Code } Astra.Low $directory }"
[[ $reply == Started.* ]] || { echo "no thread started" >&2; cat "$base/pair.log" >&2; exit 1; }
session=${reply#Started.}
ask codex-harness List
[[ $reply == *"$session"* && $reply == *Up* ]] || { echo "the thread is not listed up" >&2; exit 1; }
# A model with no Latest is not launched, and nothing is kept for it.
ask codex-harness "Start.{ { Proof Somatic.Code } Luna.Low $directory }"
[[ $reply == Unlaunchable ]] || { echo "a Start of a model with no Latest was not Unlaunchable" >&2; exit 1; }
ask codex-harness List
[[ $(grep -o 'Somatic.Code' <<<"$reply" | wc -l) -eq 1 ]] || { echo "the Unlaunchable Start kept a session" >&2; exit 1; }
ask codex-harness "Send.{ $session Notice.{ { Test Somatic.Code } r1 «The fix is landed. Answer with the one word: ready» } }"
if [[ -n ${CODEX_LOGIN_FROM:-} ]]; then
  # Logged in, the turn runs: wait until Subscribe tells it rested.
  rested=
  for _ in $(seq 1 "${CODEX_TURN_SECONDS:-180}"); do
    grep -q 'Flowing.Rested' "$base/subscribe.log" && { rested=yes; break; }
    sleep 1
  done
  [[ -n $rested ]] || { echo "the turn did not end" >&2; cat "$base/subscribe.log" >&2; exit 1; }
  say "the turn ended: Subscribe told Flowing.Rested"
fi
if [[ -n ${CODEX_LOGIN_FROM:-} ]]; then
  # The thread ran on the Latest of its variant, whatever the effort it was started at.
  rollouts=$(grep -rl "$astra_id" "$transcripts" 2>/dev/null | wc -l)
  say "rollouts that name $astra_id: $rollouts"
  [[ $rollouts -ge 1 ]] || { echo "no rollout names $astra_id" >&2; exit 1; }
fi
ask codex-harness "Interrupt.$session"
ask codex-harness "HarnessReset.$session"
ask codex-harness "Stop.$session"
ask codex-harness "Send.{ $session Notice.{ { Test Somatic.Code } r1 «Still there?» } }"
# A harness that is down is reset at once: nothing is done.
ask codex-harness "HarnessReset.$session"
[[ $reply == Reset ]] || { echo "the HarnessReset of a session whose harness is down was not Reset" >&2; exit 1; }
ask codex-harness "Resume.$session"
ask codex-harness List
ask codex-harness Meter
ask codex-harness "End.$session"
ask codex-harness List
sleep 1
say "Subscribe saw:"
sed 's/^/  /' "$base/subscribe.log"
[[ $(grep -c '^Subscribed' "$base/subscribe.log") -eq 1 ]] || { echo "Subscribed was told more than once" >&2; exit 1; }
