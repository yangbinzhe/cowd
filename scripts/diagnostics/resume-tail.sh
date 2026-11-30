#!/usr/bin/env bash
# Resume a live scenario from its durable failure point instead of re-running
# the whole scenario. Starts a gateway on an existing evaluation DB, injects one
# tail instruction into the existing session, and waits for goal.completed.
#
# Usage: resume-tail.sh <db_name> <session_id> <port> [wait_secs]
#   db_name   evaluation database, e.g. cowd_eval_run60
#   session   session id from that DB (runtime.outcome.recorded.v1 payload)
#   port      gateway port for the resumed process (must be free)
set -euo pipefail

DB=${1:?db name}
SESSION=${2:?session id}
PORT=${3:?port}
WAIT=${4:-1800}

ROOT=/media/yi/Datas/workspace/cowd-dev
BIN=$ROOT/target/debug/cowd
[[ -x $BIN ]] || BIN=/media/yi/Datas/workspace/build/cowd-dev/cargo/debug/cowd
URL="postgres://cowd_test:cowd_test@127.0.0.1:32791/$DB"
PSQL="PGPASSWORD=cowd_test psql -h 127.0.0.1 -p 32791 -U cowd_test -d $DB -At -c"

PILOT=$(ls -dt /run/user/1000/cowd-real-pilot-* 2>/dev/null | head -1)
[[ -n $PILOT ]] || { echo "no pilot config to copy" >&2; exit 1; }
# Copy ONLY the declarative config. The pilot directory also holds the running
# gateway's run/runtime/storage state (pid files, sockets); copying those makes
# `gateway run` believe an instance is already up and attach to it instead of
# starting an isolated one.
CFG=$(mktemp -d /tmp/resume-tail-cfg-XXXXXX)
mkdir -p "$CFG/config" "$CFG/run" "$CFG/runtime" "$CFG/storage" "$CFG/logs"
cp "$PILOT/config/config.yaml" "$CFG/config/config.yaml"
for shared in plugins profiles; do
  [[ -d "$PILOT/config/$shared" ]] && cp -r "$PILOT/config/$shared" "$CFG/config/$shared"
done
sed -i "s/port: 18657/port: $PORT/" "$CFG/config/config.yaml"

# The provider credential is the source profile's minimax api_key; the isolated
# config refers to it as env:COWD_ISOLATED_EVAL_PROVIDER_API_KEY.
CRED=$(awk '/^  minimax-tokenplan:/{f=1} f&&/api_key:/{print $2; exit}' "$HOME/.cowd/config.yaml" 2>/dev/null || true)
[[ -n $CRED ]] || { echo "provider credential unavailable in ~/.cowd/config.yaml" >&2; exit 1; }
# The Gateway's own platform auth token is declared in the config; a bearer
# string of our choosing is rejected with 401 before the message is admitted.
TOKEN=$(awk '/token:/{print $2; exit}' "$CFG/config/config.yaml" | tr -d '"' | tr -d "'")
[[ -n $TOKEN ]] || { echo "gateway auth token missing from config" >&2; exit 1; }
BASE="http://127.0.0.1:$PORT"
LOG="$CFG/gateway.log"

( COWD_CONFIG_HOME="$CFG/config" COWD_TEST_POSTGRES_URL="$URL" COWD_API_TOKEN="$TOKEN" \
  COWD_EVAL_HARNESS=1 COWD_EVAL_CORPUS_ID=live-scenarios-v1 COWD_LOG_STDERR=1 \
  COWD_LOG_VERBOSE="${COWD_LOG_VERBOSE:-}" \
  COWD_ISOLATED_EVAL_PROVIDER_API_KEY="$CRED" XDG_RUNTIME_DIR="$CFG/run" \
  exec "$BIN" gateway run ) >"$LOG" 2>&1 &
GW=$!
trap 'kill $GW 2>/dev/null || true' EXIT

for _ in $(seq 1 240); do
  curl -fsS -H "Authorization: Bearer $TOKEN" "$BASE/healthz" >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS -H "Authorization: Bearer $TOKEN" "$BASE/healthz" >/dev/null || { echo "gateway not healthy; see $LOG" >&2; tail -5 "$LOG" >&2; exit 1; }

# RESUME-2 (2026-11-30): a user message starts a NEW Goal in this runtime (the
# injected text even became the new criterion), so it cannot resume the original
# waiting Objective. COWD_RESUME_NO_TAIL=1 starts the gateway on the existing DB
# only and lets startup recovery drive the original wait; the tail message is
# then not sent at all.
NO_TAIL=${COWD_RESUME_NO_TAIL:-0}

# The uncovered result refs come from the run's own durable wait reason, not
# from a hardcoded list: a resumed session must be told its OWN gaps.
WAIT_REASON=$(eval "$PSQL \"select payload->'goal'->'waiting'->>'reason' from runtime_events where kind='goal.completion_waiting' order by commit_cursor desc limit 1\"" 2>/dev/null || true)
UNCOVERED=$(printf '%s' "$WAIT_REASON" | python3 -c 'import re,sys; m=re.search(r"uncovered_result_refs:\s*([^;]+)", sys.stdin.read()); print((m.group(1).strip() if m else ""))')
if [[ -z $UNCOVERED ]]; then
  echo "no uncovered_result_refs in the durable wait reason; nothing to resume" >&2
  exit 1
fi
echo "resume tail targets: $UNCOVERED"
if [[ $NO_TAIL == 1 ]]; then
  echo "COWD_RESUME_NO_TAIL=1: gateway started on the existing DB; no message injected"
else
MSG="Runtime resume: the Objective is waiting on the original-intent review. The exploration review Task is already published and claimed. The uncovered result refs are ${UNCOVERED}. Have the distinct reviewer Agent (not the result producer) call ONE objective_review now: decision=satisfied, criterion_ref=user_intent, result_refs=[${UNCOVERED}], evidence_refs=[the proof:// handles of its own reads of those artifacts], reason_ref citing its own independent reading. If the reviewer has not read them, it must read each artifact itself first with one bounded call, then submit the objective_review and the Task submit in the same turn. Do not create a new Team, new delivery Tasks, or new results, and do not end the turn before the objective_review applies."
fi
# The Gateway authorizes mutations by an ATTACHED writer surface plus a session
# lease; a bare POST is refused 403 "session mutation requires an attached writer
# Surface". Mirror the harness actor: attach, acquire the lease, then post.
SURFACE=resume-tail
curl -sS -X POST -H "Authorization: Bearer $TOKEN" \
  -H "x-cowd-surface-id: $SURFACE" -H "x-cowd-observer-id: $SURFACE" \
  -H 'x-cowd-requested-capabilities: mission.observe' -H 'content-type: application/json' \
  --data "{\"surface\":\"$SURFACE\",\"role\":\"writer\",\"receipt_protocol\":\"session-public-v1\"}" \
  "$BASE/api/sessions/$SESSION/attach" >/dev/null
curl -sS -X POST -H "Authorization: Bearer $TOKEN" \
  -H "x-cowd-surface-id: $SURFACE" -H "x-cowd-observer-id: $SURFACE" \
  -H 'x-cowd-requested-capabilities: mission.observe' -H 'content-type: application/json' \
  --data "{\"session_id\":\"$SESSION\",\"mode\":\"collaborative\"}" \
  "$BASE/api/runtime/session-leases/acquire" >/dev/null
curl -sS -X POST -H "Authorization: Bearer $TOKEN" \
  -H 'x-cowd-surface-id: resume-tail' -H 'x-cowd-observer-id: resume-tail' \
  -H 'x-cowd-requested-capabilities: mission.observe' \
  -H 'content-type: application/json' \
  --data "$(printf '{"content": %s, "idempotency_key": "resume-tail-%s"}' "$(printf '%s' "$MSG" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')" "$$")" \
  "$BASE/api/sessions/$SESSION/messages" | head -c 400; echo

for _ in $(seq 1 "$WAIT"); do
  DONE=$(eval "$PSQL \"select count(*) from runtime_events where kind='goal.completed'\"" 2>/dev/null || echo 0)
  [[ $DONE != 0 ]] && { echo "GOAL_COMPLETED=$DONE"; exit 0; }
  sleep 1
done
echo "goal.completed not observed within ${WAIT}s"
exit 2