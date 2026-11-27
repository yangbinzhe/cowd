#!/usr/bin/env python3
# Per-run metrics: chain/rounds, deviations, token/time distribution, task completion.
# Usage: COWD_TEST_POSTGRES_URL=postgres://... python3 scripts/diagnostics/run-metrics.py [report.json]
import glob, json, os, subprocess, sys

url = os.environ.get("COWD_TEST_POSTGRES_URL")
if not url:
    raise SystemExit("set COWD_TEST_POSTGRES_URL to the run's evidence database")

report = sys.argv[1] if len(sys.argv) > 1 else None
if not report:
    candidates = sorted(glob.glob("target/acceptance/real-qwen/runs/*/report.json"), key=os.path.getmtime, reverse=True)
    report = candidates[0] if candidates else None

def psql(sql):
    out = subprocess.run(["psql", url, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql],
                         capture_output=True, text=True)
    if out.returncode != 0:
        return ["psql-error: " + out.stderr.strip().splitlines()[-1][:200]]
    return [line for line in out.stdout.splitlines() if line.strip()]

print("== report ==")
if report and os.path.exists(report):
    data = json.load(open(report))
    live = (data.get("live_gateway_scenarios") or {}).get("scenarios") or []
    scenario = live[0] if live else {}
    fd = scenario.get("failure_diagnostics") or {}
    def find(key):
        stack=[data]
        while stack:
            cur=stack.pop()
            if isinstance(cur,dict):
                if key in cur and not isinstance(cur[key],(dict,list)): return cur[key]
                stack.extend(cur.values())
            elif isinstance(cur,list): stack.extend(cur)
        return None
    print("status", data.get("status"))
    print("elapsed_ms", find("total_elapsed_ms"), "provider_rounds", find("provider_rounds"),
          "tool_calls", find("tool_calls"), "tokens", find("total_tokens"))
    print("scenario", scenario.get("scenario_id"), "elapsed_ms", scenario.get("elapsed_ms"),
          "error", scenario.get("error"))
    print("agentic_progress", json.dumps(fd.get("agentic_progress"), ensure_ascii=False))
    if fd.get("failure"):
        print("failure", json.dumps(fd["failure"], ensure_ascii=False)[:600])
else:
    print("report not found (pass path explicitly)")

print("\n== chain ==")
for line in psql("""
    SELECT 'events', count(*)::text FROM runtime_events
    UNION ALL SELECT 'commits', count(*)::text FROM runtime_commits
    UNION ALL SELECT 'first_ts', to_char(to_timestamp(min(created_at_ms)/1000.0),'HH24:MI:SS') FROM runtime_events
    UNION ALL SELECT 'last_ts', to_char(to_timestamp(max(created_at_ms)/1000.0),'HH24:MI:SS') FROM runtime_events
    """):
    print(line)

print("\n== top kinds ==")
for line in psql("SELECT kind,count(*) FROM runtime_events GROUP BY 1 ORDER BY 2 DESC LIMIT 12"):
    print(line)

print("\n== rounds / commits ==")
for line in psql("""
    SELECT 'model_steps', count(*)::text FROM runtime_events WHERE kind IN ('model.item_completed','model.step_bound')
    UNION ALL SELECT 'provider_rounds_est', count(DISTINCT transaction_id)::text FROM runtime_events WHERE kind='model.item_completed'
    UNION ALL SELECT 'tx_event_distribution', string_agg(bucket||':'||n, ' ' ORDER BY bucket) FROM (
      SELECT CASE WHEN events <= 3 THEN events ELSE 4 END AS bucket, count(*) AS n FROM (
        SELECT transaction_id, count(*) AS events FROM runtime_events GROUP BY 1) t GROUP BY 1) d
    """):
    print(line)

print("\n== task completion actions ==")
for line in psql("SELECT coalesce(payload->'envelope'->'action'->>'kind','(none)'), count(*) FROM runtime_events WHERE kind='agentic.action_applied' GROUP BY 1 ORDER BY 2 DESC"):
    print(line)

print("\n== completion chain ==")
for line in psql("""
    SELECT 'objective_complete_request', count(*)::text FROM runtime_events WHERE kind='agentic.action_applied' AND payload->'envelope'->'action'->>'kind'='objective_complete_request'
    UNION ALL SELECT 'objective_review', count(*)::text FROM runtime_events WHERE kind='agentic.action_applied' AND payload->'envelope'->'action'->>'kind'='objective_review'
    UNION ALL SELECT 'goal_completed', count(*)::text FROM runtime_events WHERE kind='goal.completed'
    UNION ALL SELECT 'completion_waiting', count(*)::text FROM runtime_events WHERE kind='goal.completion_waiting'
    """):
    print(line)
print("hint: grep the run's gateway.log for cowd::completion_drive and cowd::objective_review_instruction to confirm those runtime paths fired")


print("\n== review apply health (A/B2 acceptance) ==")
for line in psql("""
    SELECT 'review_phase_events', count(*)::text FROM runtime_events WHERE kind='agentic.review_apply.phase'
    UNION ALL SELECT 'review_phase_evidence_validated_p50_ms', coalesce((percentile_cont(0.5) WITHIN GROUP (ORDER BY (payload->>'elapsed_ms')::int))::int,0)::text FROM runtime_events WHERE kind='agentic.review_apply.phase' AND payload->>'phase'='evidence_validated'
    UNION ALL SELECT 'review_phase_evidence_built_p95_ms', coalesce((percentile_cont(0.95) WITHIN GROUP (ORDER BY (payload->>'elapsed_ms')::int))::int,0)::text FROM runtime_events WHERE kind='agentic.review_apply.phase' AND payload->>'phase'='evidence_built'
    UNION ALL SELECT 'review_fail_total', count(*)::text FROM runtime_events WHERE kind='tool.invocation.failed' AND payload->>'tool_name'='task_review'
    UNION ALL SELECT 'review_fail_cut_changed', count(*)::text FROM runtime_events WHERE kind='tool.invocation.failed' AND payload->>'tool_name'='task_review' AND payload->>'output_preview' LIKE '%cut changed%'
    UNION ALL SELECT 'review_fail_custody', count(*)::text FROM runtime_events WHERE kind='tool.invocation.failed' AND payload->>'tool_name'='task_review' AND payload->>'output_preview' LIKE '%custody%'
    UNION ALL SELECT 'review_fail_form', count(*)::text FROM runtime_events WHERE kind='tool.invocation.failed' AND payload->>'tool_name'='task_review' AND (payload->>'output_preview' LIKE '%review_requirement_not_in_objective%' OR payload->>'output_preview' LIKE '%rework_without_declared_criterion%')
    UNION ALL SELECT 'review_verdicts', count(*)::text FROM runtime_events WHERE kind='agentic.action_applied' AND payload->'envelope'->'action'->>'kind'='task_review'
    UNION ALL SELECT 'review_verdict_unverified', count(*)::text FROM runtime_events WHERE kind='agentic.action_applied' AND payload->'envelope'->'action'->>'kind'='task_review' AND payload->'envelope'->'action'->>'unverified_reason' IS NOT NULL
    UNION ALL SELECT 'task_attempt_fail_review', count(*)::text FROM runtime_events WHERE kind='agentic.action_applied' AND payload->'envelope'->'action'->>'kind'='task_attempt_fail' AND payload->'envelope'->'action'->'input'->>'mode'='review'
    UNION ALL SELECT 'task_attempt_fail_review_custody', count(*)::text FROM runtime_events WHERE kind='agentic.action_applied' AND payload->'envelope'->'action'->>'kind'='task_attempt_fail' AND payload->'envelope'->'action'->'input'->>'mode'='review' AND payload->'envelope'->'action'->'input'->>'reason' LIKE '%custody%'
    """):
    print(line)
print("\n== phase timeline ==")
for line in psql("""
    SELECT kind, count(*)::text,
           to_char(to_timestamp(min(created_at_ms)/1000.0),'HH24:MI:SS'),
           to_char(to_timestamp(max(created_at_ms)/1000.0),'HH24:MI:SS'),
           ((max(created_at_ms)-min(created_at_ms))/1000)::text
    FROM runtime_events
    WHERE kind IN ('goal.created','model.item_completed','execution.effect.intent','execution.effect.receipt',
                   'goal.completion_waiting','agentic.action_applied','goal.completed',
                   'conversation.turn.terminal_recorded','runtime.outcome.recorded.v1')
    GROUP BY kind ORDER BY min(created_at_ms)
    """):
    print(line)

print("\n== v59 refs ==")
for line in psql("""
    SELECT 'tool_batch_ref_events', count(*)::text FROM runtime_events WHERE payload::text LIKE '%cowd_tool_batch_ref_v1%'
    UNION ALL SELECT 'tools_ref_marker_visible_in_events', count(*)::text FROM runtime_events WHERE payload::text LIKE '%__cowd_tools_ref__%'
    UNION ALL SELECT 'tool_batch_manifest', count(*)::text FROM runtime_events WHERE kind='execution_node.agent_batch_manifest'
    UNION ALL SELECT 'tools_ref_bodies', count(*)::text FROM artifact_objects WHERE compact_body IS NOT NULL AND position('__cowd_tools_ref__' IN encode(compact_body,'escape')) > 0
    UNION ALL SELECT 'tools_ref_pointers', coalesce(sum(jsonb_array_length(jsonb_path_query_array(convert_from(compact_body,'UTF8')::jsonb, '$.**.__cowd_tools_ref__'))),0)::text FROM artifact_objects WHERE compact_body IS NOT NULL AND position('__cowd_tools_ref__' IN encode(compact_body,'escape')) > 0
    UNION ALL SELECT 'tools_ref_referenced_bytes', coalesce(sum((jsonb_path_query_first(convert_from(compact_body,'UTF8')::jsonb, '$.**.__cowd_tools_ref__.bytes') #>> '{}')::bigint),0)::text FROM artifact_objects WHERE compact_body IS NOT NULL AND position('__cowd_tools_ref__' IN encode(compact_body,'escape')) > 0
    """):
    print(line)
print("note: readers expand tools-catalog pointers, so a marker is normally invisible in runtime_events.payload; the content plane rows above are the written form. bodies/pointers/referenced_bytes > 0 proves the writer fired.")

print("\n== deviations ==")
for line in psql("""
    SELECT 'goal_interventions', count(*) FROM runtime_events WHERE kind='goal.intervention'
    UNION ALL SELECT 'completion_waiting', count(*) FROM runtime_events WHERE kind='goal.completion_waiting'
    UNION ALL SELECT 'graph_recovered', count(*) FROM runtime_events WHERE kind='execution_graph.recovered'
    UNION ALL SELECT 'graph_replanned', count(*) FROM runtime_events WHERE kind='execution_graph.node_transitioned_and_replanned'
    UNION ALL SELECT 'goal_completed', count(*) FROM runtime_events WHERE kind='goal.completed'
    UNION ALL SELECT 'turn_terminal', count(*) FROM runtime_events WHERE kind='conversation.turn.terminal_recorded'
    """):
    print(line)
for line in psql("SELECT left(payload->'goal'->'waiting'->>'reason',300) FROM runtime_events WHERE kind='goal.completion_waiting' ORDER BY commit_cursor"):
    print("completion_gap:", line)

print("\n== token/time by turn (outcome records) ==")
for line in psql("""
    SELECT coalesce(payload->>'turn_id',''), count(*),
           sum(coalesce((payload->'usage'->>'input_tokens')::bigint,0)),
           sum(coalesce((payload->'usage'->>'output_tokens')::bigint,0)),
           sum(coalesce((payload->'timing'->>'duration_ms')::bigint,0))
    FROM runtime_events WHERE kind='runtime.outcome.recorded.v1' GROUP BY 1
    """):
    print(line)
