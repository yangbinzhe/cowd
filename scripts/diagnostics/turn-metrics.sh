#!/usr/bin/env bash
# Turn-level metrics for one Cowd eval database.
#
# This is the S0 measurement gate: every later version claims a delta against
# these numbers, so they must be reproducible with one command and no model
# calls. It only reads; it never writes.
#
#   bash scripts/diagnostics/turn-metrics.sh <database> [psql-container]
#
# Defaults match the local eval recipe (cowd-live-pg container, postgres user).
set -euo pipefail

db="${1:?usage: turn-metrics.sh <database> [container]}"
container="${2:-cowd-eval-pg}"

q() {
  docker exec "$container" psql -U postgres -d "$db" -t -A -F'|' -c "$1"
}

echo "== database: $db (container $container)"

echo "-- events: rows / encoded bytes / payload bytes"
q "select count(*), coalesce(sum(encoded_bytes),0), coalesce(sum(length(payload::text)),0) from runtime_events"

echo "-- top event kinds by encoded bytes (kind|rows|kb|share)"
q "select kind, count(*), (sum(encoded_bytes)/1024)::bigint, round(100.0*sum(encoded_bytes)/(select sum(encoded_bytes) from runtime_events),1) from runtime_events group by 1 order by sum(encoded_bytes) desc limit 10"

echo "-- activity bindings: bound_rows|distinct_digests|binding_table_bytes|inline_payload_copies"
q "select count(*) filter (where activity_binding_digest is not null), count(distinct activity_binding_digest), (select coalesce(sum(length(binding::text)),0) from runtime_event_activity_bindings), count(*) filter (where payload ? '_runtime_activity_binding') from runtime_events"

echo "-- step_bound tool catalog: rows|tools_text_bytes|share_of_payload_pct"
q "select count(*), coalesce(sum(length((payload->'tools')::text)),0), round(100.0*coalesce(sum(length((payload->'tools')::text)),0)/nullif((select sum(length(payload::text)) from runtime_events),0),1) from runtime_events where kind='model.step_bound'"

echo "-- embedded-base64 duplication (writes|distinct|blob_bytes|distinct_bytes|redundant_bytes)"
q "with m as (select m[1] as blob from runtime_events, regexp_matches(payload::text,'([A-Za-z0-9+/=]{200,})','g') m), d as (select md5(blob) h, max(blob) blob from m group by 1) select (select count(*) from m), (select count(*) from d), (select sum(length(blob)) from m), (select sum(length(blob)) from d), (select coalesce(sum(length(blob)),0) from m) - (select coalesce(sum(length(blob)),0) from d)"

echo "-- authorization binding: rows|binding_bytes|intra_event_duplicate_step_binding_bytes"
q "select count(*), coalesce(sum(length((payload->>'_call_refusal_binding'))),0), coalesce(sum(case when (payload->'_call_refusal_binding'->'step_binding')::text = (payload->'_call_refusal_binding'->'request'->'step_binding')::text then length((payload->'_call_refusal_binding'->'step_binding')::text) else 0 end),0) from runtime_events where kind='authorization.capability_assessed'"

echo "-- per-turn wall vs provider time (turn|wall_s|provider_s|share_pct; a root above 100 means agents overlapped providers while the root waited)"
q "select payload->'live'->>'turn_id', round((max((payload->'live'->'latency'->>'harness_elapsed_ms')::numeric))/1000,1), round((max((payload->'live'->'latency'->>'provider_wall_ms')::numeric))/1000,1), round(100.0*max((payload->'live'->'latency'->>'provider_wall_ms')::numeric)/nullif(max((payload->'live'->'latency'->>'harness_elapsed_ms')::numeric),0),1) from runtime_projection_checkpoints where payload->'live'->'latency' is not null group by 1 order by 2 desc nulls last limit 8"

echo "-- tool invocations (tool|started|completed|failed)"
q "select payload->>'tool_name', count(*) filter (where kind='tool.invocation.started'), count(*) filter (where kind='tool.invocation.completed'), count(*) filter (where kind='tool.invocation.failed') from runtime_events where kind like 'tool.invocation.%' group by 1 order by 4 desc, 2 desc"

echo "-- reviews: unverified_rows|unverified_with_empty_reads"
q "select count(*) filter (where payload->'review_verification'->>'unverified_reason' is not null), count(*) filter (where payload->'review_verification'->>'unverified_reason' is not null and jsonb_typeof(payload->'review_verification'->'reads')='array' and jsonb_array_length(payload->'review_verification'->'reads')=0) from runtime_events where kind='agentic.action_applied'"

echo "-- artifacts: objects|logical_bytes|table_bytes|unreferenced_checkpoint_bytes"
q "select (select count(*) from artifact_objects), (select coalesce(sum(bytes),0) from artifact_objects), (select pg_total_relation_size('artifact_objects')), (select coalesce(sum(a.bytes),0) from artifact_records a where a.media_type='application/json' and not exists (select 1 from runtime_projection_checkpoints c where c.payload::text like '%'||a.sha256||'%'))"

echo "-- table sizes (top 8)"
q "select relname, pg_total_relation_size(c.oid) from pg_class c join pg_namespace n on n.oid=c.relnamespace where n.nspname='public' and c.relkind='r' order by pg_total_relation_size(c.oid) desc limit 8"
