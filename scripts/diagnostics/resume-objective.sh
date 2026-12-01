#!/usr/bin/env bash
# Resume a waiting Objective through the runtime resume capability on a COPY
# of an evaluation DB. The isolated Gateway uses the same StepFun token-plan
# route and private credential file as the real harness evaluation.
# Usage: resume-objective.sh <db> <session> <objective> <port> [wait_secs]
set -euo pipefail
DB=${1:?db}; SESSION=${2:?session}; OBJECTIVE=${3:?objective}; PORT=${4:?port}; WAIT=${5:-600}
ROOT=/media/yi/Datas/workspace/cowd-dev
BIN=${COWD_BIN:-/media/yi/Datas/workspace/build/cowd-dev/cargo/debug/cowd}
URL="postgres://cowd_test:cowd_test@127.0.0.1:32791/$DB"
CRED_FILE=${COWD_EVAL_CREDENTIAL_FILE:-/home/yi/.config/cowd-eval/credentials.env}
[[ -f "$CRED_FILE" ]] || { echo "evaluation credential file unavailable" >&2; exit 1; }
set -a; source "$CRED_FILE"; set +a
: "${COWD_EVAL_MODEL:?missing COWD_EVAL_MODEL}"
: "${COWD_EVAL_API_KEY:?missing COWD_EVAL_API_KEY}"
read -r PROVIDER_BASE_URL PROVIDER_PROTOCOL < <(python3 - <<'PY'
import yaml
cfg=yaml.safe_load(open('/home/yi/.cowd/config.yaml'))
p=cfg['providers']['step-plan']
print(p['base_url'], p.get('protocol','completions'))
PY
)
CFG=$(mktemp -d /tmp/resume-obj-cfg-XXXXXX)
mkdir -p "$CFG/config" "$CFG/run" "$CFG/runtime" "$CFG/storage" "$CFG/logs"
TOKEN="resume-objective-${RANDOM}-${RANDOM}"
cat >"$CFG/config/config.yaml" <<EOF
model: "$COWD_EVAL_MODEL"
workspace: "$ROOT"
model_context_windows:
  "$COWD_EVAL_MODEL": 262144
providers:
  step-plan:
    base_url: "$PROVIDER_BASE_URL"
    protocol: "$PROVIDER_PROTOCOL"
    api_key: env:COWD_ISOLATED_EVAL_PROVIDER_API_KEY
    models:
      - "$COWD_EVAL_MODEL"
runtime:
  background:
    evolution: false
    growth: false
  control:
    agent:
      max_parallel_agents: 42
  resources:
    provider:
      global:
        minimum: 12
        target: 64
        maximum: 256
        interactiveReserve: 8
permissions:
  default_mode: danger-full-access
memory:
  enabled: true
storage:
  backend: postgres
  postgres:
    logicalIdentity: cowd-resume-objective-test
    secretRef: env:COWD_TEST_POSTGRES_URL
gateway:
  enabled: true
  session_reset: none
  capacity:
    runtime_stack_bytes: 16777216
  platforms:
    - platformType: api_server
      enabled: true
      host: 127.0.0.1
      port: $PORT
      auth:
        enabled: true
        token: "$TOKEN"
EOF
BASE="http://127.0.0.1:$PORT"; LOG="$CFG/gateway.log"
( cd "$ROOT"
  COWD_CONFIG_HOME="$CFG/config" COWD_TEST_POSTGRES_URL="$URL" COWD_API_TOKEN="$TOKEN" \
  COWD_EVAL_HARNESS=1 COWD_EVAL_CORPUS_ID=live-scenarios-v1 COWD_LOG_STDERR=1 \
  COWD_ISOLATED_EVAL_PROVIDER_API_KEY="$COWD_EVAL_API_KEY" XDG_RUNTIME_DIR="$CFG/run" \
  COWD_AGENT_MODEL_WORKER="$COWD_EVAL_MODEL" COWD_AGENT_MODEL_REVIEWER="$COWD_EVAL_MODEL" \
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
  --data "{\"content\":\"Runtime resume: continue the Objective from its durable wait. Follow the runtime-provided next-step instruction; do not create new Teams, Tasks or results.\"}" \
  "$BASE/api/runtime/objectives/$OBJECTIVE/resume" | head -c 800; echo
for _ in $(seq 1 "$WAIT"); do
  DONE=$(PGPASSWORD=cowd_test psql -h 127.0.0.1 -p 32791 -U cowd_test -d "$DB" -At -c "select count(*) from runtime_events where kind='goal.completed'" 2>/dev/null || echo 0)
  [[ $DONE != 0 ]] && { echo "GOAL_COMPLETED=$DONE"; exit 0; }
  sleep 1
done
echo "goal.completed not observed within ${WAIT}s"
