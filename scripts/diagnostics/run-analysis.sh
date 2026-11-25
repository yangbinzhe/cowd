#!/usr/bin/env bash
# Deep post-run analysis for one live scenario run.
#
#   bash scripts/diagnostics/run-analysis.sh <evidence-run-dir> <database> [container]
#
# It answers, from durable evidence only: did the run close, where did it stop,
# which failure class dominated, did reviews stay unverified, did the content GC
# reclaim anything, and what did the run cost. Read-only.
set -u
dir="${1:?usage: run-analysis.sh <evidence-run-dir> <database> [container]}"
db="${2:?usage: run-analysis.sh <evidence-run-dir> <database> [container]}"
container="${3:-cowd-eval-pg}"
q() {
  local out
  if ! out=$(docker exec "$container" psql -U postgres -d "$db" -t -A -F'|' -c "$1" 2>/dev/null); then
    echo "  [query failed: ${1:0:100}]"
    return 0
  fi
  printf '%s\n' "$out"
}
j() { jq -r "$1" "$2" 2>/dev/null; }

report=$(ls -1 "$dir"/runs/*/report.json 2>/dev/null | head -1)
scenario=$(ls -1 "$dir"/runs/*/live-scenarios/*.json 2>/dev/null | head -1)
echo "== run: $dir"
echo "== database: $db (container $container)"

echo "-- gate: required failed items"
[ -n "$report" ] && j '.report_gate.items[] | select(.required==true and .status=="failed") | .name' "$report" | tr '\n' ' '; echo
echo "-- scenario: status / failure code"
[ -n "$scenario" ] && j '[.status, (.failure_diagnostics.failure.code // "none")] | @tsv' "$scenario"
[ -n "$scenario" ] && j '.failure_diagnostics.failure.reason' "$scenario" | cut -c1-300

echo "-- root turns: terminal status | terminal_reason | rows"
q "select coalesce(payload->>'status','?'), left(coalesce(payload->'outcome'->>'terminal_reason',''),180), count(*) from runtime_events where kind='runtime.strategy.outcome' group by 1,2 order by 3 desc limit 6"
echo "-- root turns: terminal_record presence (recorded|absent) by terminal event"
q "select coalesce(payload->>'recorded','?'), count(*) from runtime_events where kind like '%terminal%record%' group by 1 order by 2 desc limit 4"

echo "-- agent turns: outcome | rows"
q "select case when payload->'evaluation'->>'failure' is null then 'succeeded' else 'failed' end, count(*) from runtime_events where kind='agent.run_evaluated' group by 1 order by 2 desc"
echo "-- agent turns: top failure reasons (truncated)"
q "select left(coalesce(payload->'evaluation'->>'failure', payload->>'failure'),160), count(*) from runtime_events where kind='agent.run_evaluated' and coalesce(payload->'evaluation'->>'failure', payload->>'failure') is not null group by 1 order by 2 desc limit 6"

echo "-- nodes: to-status | failure message | rows"
q "select payload->>'to', left(coalesce(payload->'result'->'failure'->>'message', payload->>'terminal_detail', payload->>'reason',''),170), count(*) from runtime_events where kind='execution_node.transitioned' and payload->>'to' in ('blocked','failed') group by 1,2 order by 3 desc limit 10"

echo "-- checked-append / identity diagnostics seen in node failures"
q "select left(regexp_replace(coalesce(payload->'result'->'failure'->>'message', payload->>'terminal_detail',''), '^.*?(checked transaction sources are not held|bound provider step requires matching durable wire evidence|original call custody|original Synthesize terminal owner|terminal_presentation_cancelled)', '\\1'), 200), count(*) from runtime_events where kind='execution_node.transitioned' and (coalesce(payload->'result'->'failure'->>'message', payload->>'terminal_detail','')) ~ '(checked transaction sources|wire evidence|call custody|terminal owner|terminal_presentation_cancelled)' group by 1 order by 2 desc limit 8"

echo "-- review shadow verdicts: would_accept | refusal | rows"
q "select payload->>'would_accept', left(coalesce(payload->>'refusal',''),110), count(*) from runtime_events where kind='agentic.review_verdict_shadowed' group by 1,2 order by 3 desc limit 10"
echo "-- reviews: unverified | empty reads"
q "select count(*) filter (where payload->'review_verification'->>'unverified_reason' is not null), count(*) filter (where payload->'review_verification'->>'unverified_reason' is not null and jsonb_typeof(payload->'review_verification'->'reads')='array' and jsonb_array_length(payload->'review_verification'->'reads')=0) from runtime_events where kind='agentic.action_applied'"

echo "-- checkpoints: rows | total table bytes"
q "select (select count(*) from runtime_projection_checkpoints), (select coalesce(pg_total_relation_size('runtime_projection_checkpoints'),0))"
echo "-- content GC evidence: deletions recorded"
q "select count(*) from runtime_events where kind like '%garbage%' or kind like '%artifact.retire%' or kind like '%artifact.deleted%'"

echo "-- tool execution deadlines observed (started but abandoned by deadline)"
q "select count(*) from runtime_events where kind='tool.invocation.failed' and coalesce(payload->>'output_preview','') like '%tool_execution_timeout%'"

echo "== storage and timing metrics"
bash "$(dirname "$0")/turn-metrics.sh" "$db" "$container"