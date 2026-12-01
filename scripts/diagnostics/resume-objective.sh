#!/usr/bin/env bash
# Resume a waiting Objective through the runtime resume capability
# (POST /api/runtime/objectives/:id/resume) on a COPY of an evaluation DB.
# Usage: resume-objective.sh <db> <session> <objective> <port> [wait_secs]
set -euo pipefail
DB=${1:?db}; SESSION=${2:?session}; OBJECTIVE=${3:?objective}; PORT=${4:?port}; WAIT=${5:-600}
ROOT=/media/yi/Datas/workspace/cowd-dev
BIN=${COWD_BIN:-/media/yi/Datas/workspace/build/cowd-dev/cargo/debug/cowd}
URL="postgres://cowd_test:cowd_test@127.0.0.1:32791/$DB"
PSQL="PGPASSWORD=cowd_test psql -h 127.0.0.1 -p 32791 -U cowd_test -d $DB -At -c"
PILOT=$(ls -dt /run/user/1000/cowd-real-pilot-* 2>/dev/null | head -1)
[[ -n $PILOT ]] || { echo "no pilot config" >&2; exit 1; }
CFG=$(mktemp -d /tmp/resume-obj-cfg-XXXXXX)
mkdir -p "$CFG/config" "$CFG/run" "$CFG/runtime" "$CFG/storage" "$CFG/logs"
cp "$PILOT/config/config.yaml" "$CFG/config/config.yaml"
for shared in plugins profiles; do [[ -d "$PILOT/config/$shared" ]] && cp -r "$PILOT/config/$shared" "$CFG/config/$shared"; done
sed -i "s/port: 18657/port: $PORT/" "$CFG/config/config.yaml"
CRED=$(awk "/^  minimax-tokenplan:/{f=1} f&&/api_key:/{print \$2; exit}" "$HOME/.cowd/config.yaml" 2>/dev/null || true)
[[ -n $CRED ]] || { echo "credential unavailable" >&2; exit 1; }
TOKEN=$(awk "/token:/{print \$2; exit}" "$CFG/config/config.yaml" | tr -d "\"\"")
BASE="http://127.0.0.1:$PORT"; LOG="$CFG/gateway.log"
( COWD_CONFIG_HOME="$CFG/config" COWD_TEST_POSTGRES_URL="$URL" COWD_API_TOKEN="$TOKEN" \
  COWD_EVAL_HARNESS=1 COWD_EVAL_CORPUS_ID=live-scenarios-v1 COWD_LOG_STDERR=1 \
  COWD_ISOLATED_EVAL_PROVIDER_API_KEY="$CRED" XDG_RUNTIME_DIR="$CFG/run" \
  COWD_RESUME_DRIVE=1 exec "$BIN" gateway run ) >"$LOG" 2>&1 &
GW=$!; trap "kill $GW 2>/dev/null || true" EXIT
for _ in $(seq 1 240); do curl -fsS -H "Authorization: Bearer $TOKEN" "$BASE/healthz" >/dev/null 2>&1 && break; sleep 1; done
curl -fsS -H "Authorization: Bearer $TOKEN" "$BASE/healthz" >/dev/null || { echo "gateway unhealthy"; tail -5 "$LOG" >&2; exit 1; }
echo "gateway healthy at $BASE"
SURFACE=resume-objective
curl -sS -X POST -H "Authorization: Bearer $TOKEN" -H "x-cowd-surface-id: $SURFACE" -H "x-cowd-observer-id: $SURFACE" \
  -H "x-cowd-requested-capabilities: mission.observe" -H "content-type: application/json" \
  --data "{\"surface\":\"$SURFACE\",\"role\":\"writer\",\"receipt_protocol\":\"session-public-v1\"}" \
  "$BASE/api/sessions/$SESSION/attach" >/dev/null
curl -sS -X POST -H "Authorization: Bearer $TOKEN" -H "x-cowd-surface-id: $SURFACE" -H "x-cowd-observer-id: $SURFACE" \
  -H "x-cowd-requested-capabilities: mission.observe" -H "content-type: application/json" \
  --data "{\"session_id\":\"$SESSION\",\"mode\":\"collaborative\"}" \
  "$BASE/api/runtime/session-leases/acquire" >/dev/null
curl -sS -X POST -H "Authorization: Bearer $TOKEN" -H "x-cowd-surface-id: $SURFACE" -H "x-cowd-observer-id: $SURFACE" \
  -H "x-cowd-requested-capabilities: mission.observe" -H "content-type: application/json" \
  --data "{\"content\":\"Runtime resume: continue the Objective from its durable wait. Call objective_complete_request if the completion request is still owed; otherwise accept the review carrier with task_review when the runtime asks for the user_intent review. Do not create new Teams, Tasks or results.\"}" \
  "$BASE/api/runtime/objectives/$OBJECTIVE/resume" | head -c 800; echo
for _ in $(seq 1 "$WAIT"); do
  DONE=$(PGPASSWORD=cowd_test psql -h 127.0.0.1 -p 32791 -U cowd_test -d "$DB" -At -c "select count(*) from runtime_events where kind='goal.completed'" 2>/dev/null || echo 0)
  [[ $DONE != 0 ]] && { echo "GOAL_COMPLETED=$DONE"; exit 0; }
  sleep 1
done
echo "goal.completed not observed within ${WAIT}s"