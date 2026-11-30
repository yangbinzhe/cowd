#!/usr/bin/env python3
"""Where did a run's wall time go? Read-only."""
import os
import subprocess
from collections import defaultdict

URL = os.environ.get("COWD_TEST_POSTGRES_URL")
if not URL:
    raise SystemExit("set COWD_TEST_POSTGRES_URL to the run database")


def rows(sql):
    out = subprocess.run(["psql", URL, "-At", "-F", "\x1f", "-c", sql],
                         capture_output=True, text=True)
    if out.returncode != 0:
        raise SystemExit("psql: " + out.stderr.strip().splitlines()[-1][:300])
    return [line.split("\x1f") for line in out.stdout.splitlines() if line.strip()]


events = rows("select created_at_ms, kind::text, coalesce(payload->>'tool_name',''), coalesce(payload->>'tool_call_id',''), coalesce(payload->'identity'->>'goal_ref', payload->>'execution_id', payload->>'graph_id', '-') from runtime_events order by commit_cursor")
if not events:
    raise SystemExit("no events")
first, last = int(events[0][0] or 0), int(events[-1][0] or 0)
print("events=%d span=%.1fs" % (len(events), (last - first) / 1000.0))

# A-8: a model step belongs to the execution that ran it. Summing every step
# into one bucket hid that most of a run's span is one agent's steps.
steps = []
steps_by_graph = defaultdict(list)
pending = None
for ts, kind, tool, call, graph in events:
    t = int(ts or 0)
    if kind == "model.step_bound":
        pending = (t, graph)
    elif kind == "model.item_completed" and pending:
        started, owner = pending
        duration = (t - started) / 1000.0
        steps.append(duration)
        steps_by_graph[owner].append(duration)
        pending = None

tool_start = {}
tools = defaultdict(list)
for ts, kind, tool, call, graph in events:
    t = int(ts or 0)
    if kind == "tool.invocation.started":
        tool_start[call] = t
    elif kind in ("tool.invocation.completed", "tool.invocation.failed") and call in tool_start:
        tools[tool or "?"].append((t - tool_start.pop(call)) / 1000.0)

gaps = []
for i in range(1, len(events)):
    delta = (int(events[i][0] or 0) - int(events[i - 1][0] or 0)) / 1000.0
    if delta >= 10:
        gaps.append((delta, events[i - 1][1], events[i][1]))


def summary(label, values):
    if not values:
        print("%s: none" % label)
        return
    total = sum(values)
    print("%s: n=%d sum=%.1fs avg=%.1fs max=%.1fs" % (label, len(values), total, total / len(values), max(values)))


summary("model steps", steps)
for graph, values in sorted(steps_by_graph.items(), key=lambda kv: -sum(kv[1]))[:6]:
    print("  step owner %-46s n=%3d sum=%7.1fs" % (graph[:46], len(values), sum(values)))
print("tool calls:")
for name, values in sorted(tools.items(), key=lambda kv: -sum(kv[1])):
    print("  %-24s n=%3d sum=%7.1fs max=%7.1fs" % (name, len(values), sum(values), max(values)))
print("largest gaps between durable events:")
for delta, before, after in sorted(gaps, reverse=True)[:10]:
    print("  %7.1fs  after %s -> before %s" % (delta, before, after))

stages = rows("select created_at_ms, coalesce(payload->>'phase',''), coalesce(payload->>'action_id','?') from runtime_events where kind='agentic.review_apply.phase' order by commit_cursor")
if stages:
    print("review apply phases (per action):")
    by_action = defaultdict(list)
    for ts, phase, action in stages:
        by_action[action].append((int(ts or 0), phase))
    for action, items in by_action.items():
        items.sort()
        print("  action %s" % action[:28])
        prev_t, prev_phase = None, None
        for t, phase in items:
            if prev_t is not None:
                print("    %7.1fs  %s -> %s" % ((t - prev_t) / 1000.0, prev_phase or "start", phase or "?"))
            prev_t, prev_phase = t, phase