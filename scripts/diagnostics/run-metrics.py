#!/usr/bin/env python3
"""Replay the cost-and-lifecycle subset of metrics schema revision 1.

This is a partial diagnostics replay, not a full scenario-metrics replay: the
Database events do not contain agent/team/task projections or wall-time
distributions. Report comparison covers every field emitted here and fails if
one is missing; it never claims equality for fields outside this explicit scope.

Usage:
  COWD_TEST_POSTGRES_URL=postgres://... python3 scripts/diagnostics/run-metrics.py [report.json]
  COWD_TEST_POSTGRES_URL=postgres://... python3 scripts/diagnostics/run-metrics.py --baseline run120

The database replay is read-only. Historical reports are not rewritten and their
legacy metric fields are never used as fallback evidence.
"""
import argparse
import json
import os
import subprocess
import sys

METRICS_SCHEMA_REVISION = 1
EVENT_KINDS = (
    "model_items", "model.item_completed", "model.step_bound", "context.provider_request_packed",
    "context.provider_attempt_outcome", "context.model_input_observed",
    "tool.invocation.started", "tool.invocation.completed", "tool.invocation.failed",
    "tool.invocation.denied", "tool.invocation.refused", "tool.call.rejected_before_dispatch",
)
TERMINAL_RANK = {
    "tool.invocation.started": 0,
    "tool.invocation.completed": 1,
    "tool.invocation.failed": 2,
    "tool.invocation.denied": 3,
    "tool.invocation.refused": 3,
    "tool.call.rejected_before_dispatch": 4,
}
BUCKET = {
    "tool.invocation.started": "started",
    "tool.invocation.completed": "completed",
    "tool.invocation.failed": "failed",
    "tool.invocation.denied": "refused",
    "tool.invocation.refused": "refused",
    "tool.call.rejected_before_dispatch": "rejected_before_dispatch",
}


def psql(url, sql):
    result = subprocess.run(
        ["psql", url, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())
    return [line for line in result.stdout.splitlines() if line.strip()]


def load_events(url):
    kinds = ",".join("'" + kind + "'" for kind in EVENT_KINDS)
    rows = psql(url, "SELECT coalesce(jsonb_agg(jsonb_build_object("
               "'event_id',event_id,'kind',kind,'payload',payload,"
               "'created_at_ms',created_at_ms) ORDER BY commit_cursor),'[]'::jsonb) "
               "FROM runtime_events WHERE kind IN (" + kinds + ")")
    events = json.loads(rows[0])
    # Offline decoder for sealed pre-revision evidence only. Current Runtime
    # writers emit model_items and no legacy event kind is accepted.
    for event in events:
        if event.get("kind") == "model.item_completed":
            event["kind"] = "model_items"
    return events


def unique_events(events):
    seen = set()
    result = []
    for event in events:
        payload = event.get("payload") or {}
        identity = event.get("event_id")
        if not identity:
            stable = payload.get("invocation_id") or payload.get("item_id")
            if stable:
                identity = str(event.get("kind")) + ":" + str(stable)
        if identity is None or identity not in seen:
            result.append(event)
            if identity is not None:
                seen.add(identity)
    return result


def observation_ratio(numerator, denominator):
    return round(numerator / denominator, 2) if denominator else 0.0


def interval_overlap_ms(intervals):
    boundaries = []
    for start, end in intervals:
        if end > start:
            boundaries.extend(((start, 1), (end, -1)))
    boundaries.sort()
    active = 0
    previous = None
    overlap = 0
    for at, delta in boundaries:
        if previous is not None and active >= 2:
            overlap += at - previous
        active += delta
        previous = at
    return overlap


def replay_metrics(events):
    events = unique_events(events)
    rounds = set()
    items = set()
    states = {}
    inputs = set()
    input_occurrences = 0
    contents = {}
    acquisitions = set()
    observations = 0
    intervals = []
    packed = {}
    outcomes = {}
    input_tokens = output_tokens = cache_create = cache_read = 0
    usage_records = 0
    usage_unknown = 0
    cache_dimensions_unknown = 0
    for event in events:
        kind = event.get("kind")
        payload = event.get("payload") or {}
        if kind == "model.step_bound":
            identity = ((payload.get("provider_attempt") or {}).get("attempt_id")
                        or (payload.get("identity") or {}).get("step_id")
                        or event.get("event_id"))
            if identity:
                rounds.add(identity)
        elif kind == "model_items":
            identity = payload.get("item_id") or event.get("event_id")
            if identity:
                items.add(identity)
        elif kind == "context.model_input_observed":
            observations += 1
            acquisition = payload.get("acquisition") or {}
            call_id = (acquisition.get("origin") or {}).get("call_id") or acquisition.get("call_id")
            if call_id:
                acquisitions.add(call_id)
        elif kind in ("context.provider_request_packed", "context.provider_attempt_outcome"):
            target = packed if kind.endswith("packed") else outcomes
            if payload.get("request_id"):
                target[payload["request_id"]] = event

        if kind not in TERMINAL_RANK:
            continue
        identity = payload.get("invocation_id") or payload.get("tool_call_id") or event.get("event_id")
        if not identity:
            continue
        if kind == "tool.invocation.started":
            if payload.get("tool_name") and payload.get("input_hash"):
                input_occurrences += 1
                inputs.add((payload["tool_name"], payload["input_hash"]))
        if kind == "tool.invocation.completed":
            sha = (payload.get("runtime_raw_content_v1") or {}).get("sha256")
            if payload.get("tool_name") and sha:
                key = (payload["tool_name"], sha)
                contents[key] = contents.get(key, 0) + 1
        start, end = payload.get("started_at_ms"), payload.get("ended_at_ms")
        if isinstance(start, int) and isinstance(end, int):
            intervals.append((start, max(start, end)))
        if TERMINAL_RANK[kind] > TERMINAL_RANK.get(states.get(identity), -1):
            states[identity] = kind

    buckets = {name: 0 for name in ("started", "completed", "failed", "rejected_before_dispatch", "refused")}
    for kind in states.values():
        buckets[BUCKET[kind]] += 1
    wait_ms = wait_samples = 0
    attempt_ids = set(packed) | set(outcomes)
    usage_unknown += sum(1 for request_id in packed if request_id not in outcomes)
    cache_dimensions_unknown = usage_unknown
    for request_id, outcome in outcomes.items():
        request = packed.get(request_id)
        if request and isinstance(request.get("created_at_ms"), int) and isinstance(outcome.get("created_at_ms"), int):
            wait_ms += max(0, outcome["created_at_ms"] - request["created_at_ms"])
            wait_samples += 1
        outcome_payload = outcome.get("payload") or {}
        usage = outcome_payload.get("usage") or {}
        if (outcome_payload.get("usage_status") == "known"
                and isinstance(usage.get("input_tokens"), int)
                and isinstance(usage.get("output_tokens"), int)):
            input_tokens += usage["input_tokens"]
            output_tokens += usage["output_tokens"]
            cache_create += usage.get("cache_creation_input_tokens") or 0
            cache_read += usage.get("cache_read_input_tokens") or 0
            usage_records += 1
            if (outcome_payload.get("cache_dimensions_status") != "known"
                    or not isinstance(usage.get("cache_creation_input_tokens"), int)
                    or not isinstance(usage.get("cache_read_input_tokens"), int)):
                cache_dimensions_unknown += 1
        else:
            usage_unknown += 1
            cache_dimensions_unknown += 1
    return {
        "metrics_schema_revision": METRICS_SCHEMA_REVISION,
        "provider_rounds": len(rounds),
        "provider_attempt_count": len(attempt_ids),
        "usage_unknown_attempts": usage_unknown,
        "provider_attempt_cache_dimensions_unknown_count": cache_dimensions_unknown,
        "model_items": len(items),
        **buckets,
        "tool_calls": sum(buckets.values()),
        "duplicate_input_calls": input_occurrences - len(inputs),
        "duplicate_content_acquisitions": sum(count - 1 for count in contents.values()),
        "content_acquisitions": len(acquisitions),
        "model_observations": observations,
        "observation_per_acquisition": observation_ratio(observations, len(acquisitions)),
        "physical_tool_overlap_ms": interval_overlap_ms(intervals),
        "provider_wait_ms": wait_ms,
        "provider_wait_samples": wait_samples,
        "prompt_bytes": sum((event.get("payload") or {}).get("model_visible_prompt_bytes") or 0 for event in packed.values()),
        "schema_bytes": sum(((event.get("payload") or {}).get("prompt_composition") or {}).get("tool_array_bytes") or 0 for event in packed.values()),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_input_tokens": cache_create,
        "cache_read_input_tokens": cache_read,
        "cache_tokens": cache_create + cache_read,
        "total_tokens": input_tokens + output_tokens + cache_create + cache_read,
        "token_usage_records": usage_records,
        "provider_usage_records": usage_records,
    }


def report_metrics(report):
    if not report or not os.path.exists(report):
        return None
    with open(report, encoding="utf-8") as handle:
        data = json.load(handle)
    scenarios = (data.get("live_gateway_scenarios") or {}).get("scenarios") or []
    canonical = [scenario.get("metrics") for scenario in scenarios
                 if (scenario.get("metrics") or {}).get("metrics_schema_revision") == METRICS_SCHEMA_REVISION]
    if not canonical:
        return None
    keys = ("provider_rounds", "provider_attempt_count", "usage_unknown_attempts",
            "provider_attempt_cache_dimensions_unknown_count",
            "input_tokens", "output_tokens", "cache_creation_input_tokens",
            "cache_read_input_tokens", "cache_tokens", "total_tokens",
            "token_usage_records", "provider_usage_records",
            "model_items", "started", "completed", "failed",
            "rejected_before_dispatch", "refused", "tool_calls", "duplicate_input_calls",
            "duplicate_content_acquisitions", "content_acquisitions", "model_observations",
            "physical_tool_overlap_ms", "provider_wait_ms", "provider_wait_samples",
            "prompt_bytes", "schema_bytes")
    missing = sorted({key for metrics in canonical for key in keys if key not in metrics})
    if missing:
        raise ValueError("canonical report metrics missing replay fields: " + ",".join(missing))
    result = {key: sum(metrics[key] for metrics in canonical) for key in keys}
    result["metrics_schema_revision"] = METRICS_SCHEMA_REVISION
    result["observation_per_acquisition"] = observation_ratio(result["model_observations"], result["content_acquisitions"])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", nargs="?")
    parser.add_argument("--baseline", choices=("run120", "run125", "run130", "rs126", "v0110_run1"))
    args = parser.parse_args()
    url = os.environ.get("COWD_TEST_POSTGRES_URL")
    if not url:
        raise SystemExit("set COWD_TEST_POSTGRES_URL to the run's evidence database")
    metrics = replay_metrics(load_events(url))
    print("replay_scope cost_and_lifecycle_v1 (partial diagnostics; excludes projection and wall-time fields)")
    print(json.dumps(metrics, ensure_ascii=False, indent=2, sort_keys=True))
    stored = report_metrics(args.report)
    if stored is not None:
        differences = {key: (stored.get(key), metrics.get(key)) for key in metrics
                       if key not in stored or stored.get(key) != metrics.get(key)}
        print("report_cost_lifecycle_replay_matches", not differences)
        if differences:
            print(json.dumps(differences, indent=2, sort_keys=True))
            return 1
    elif args.report:
        print("report has no canonical metrics; database replay only")
    if args.baseline:
        expected = BASELINES[args.baseline]
        differences = {key: (expected.get(key), metrics.get(key)) for key in expected
                       if expected.get(key) != metrics.get(key)}
        print("baseline", args.baseline, "matches", not differences)
        if differences:
            print(json.dumps(differences, indent=2, sort_keys=True))
            return 1
    return 0


BASELINES = {
    "run120": {"provider_rounds":55,"model_items":221,"started":0,"completed":97,"failed":20,"rejected_before_dispatch":3,"refused":0,"tool_calls":120,"duplicate_input_calls":17,"duplicate_content_acquisitions":15,"content_acquisitions":32,"model_observations":156,"observation_per_acquisition":4.88,"physical_tool_overlap_ms":91914},
    "run125": {"provider_rounds":104,"model_items":357,"started":2,"completed":141,"failed":23,"rejected_before_dispatch":6,"refused":0,"tool_calls":172,"duplicate_input_calls":26,"duplicate_content_acquisitions":19,"content_acquisitions":46,"model_observations":301,"observation_per_acquisition":6.54,"physical_tool_overlap_ms":320957},
    "run130": {"provider_rounds":134,"model_items":542,"started":3,"completed":240,"failed":28,"rejected_before_dispatch":0,"refused":21,"tool_calls":292,"duplicate_input_calls":72,"duplicate_content_acquisitions":52,"content_acquisitions":103,"model_observations":650,"observation_per_acquisition":6.31,"physical_tool_overlap_ms":567401},
    "rs126": {"provider_rounds":57,"model_items":199,"started":0,"completed":87,"failed":8,"rejected_before_dispatch":1,"refused":1,"tool_calls":97,"duplicate_input_calls":8,"duplicate_content_acquisitions":8,"content_acquisitions":32,"model_observations":140,"observation_per_acquisition":4.38,"physical_tool_overlap_ms":14296},
    "v0110_run1": {"provider_rounds":114,"model_items":424,"started":4,"completed":193,"failed":16,"rejected_before_dispatch":9,"refused":3,"tool_calls":225,"duplicate_input_calls":58,"duplicate_content_acquisitions":41,"content_acquisitions":95,"model_observations":553,"observation_per_acquisition":5.82,"physical_tool_overlap_ms":163801},
}

if __name__ == "__main__":
    sys.exit(main())
