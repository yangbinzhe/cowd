#!/usr/bin/env python3
"""Measure the composition of provider wire requests for one eval run.

Every model step sends a provider request; the runtime stores the exact wire body
as a durable artifact (media_type application/vnd.cowd.provider-wire-request+json).
This script reads those bodies back and reports the bytes spent on the tool
schema array, the input items, and the workspace instruction file (AGENTS.md),
so a claim like "37% of every request is the tool catalog" can be re-checked
against a run instead of trusted.

Usage:
  scripts/diagnostics/wire-composition.py --db cowd_eval_run39 [--json out.json]

The script only reads: artifact_records + artifact_objects. It never writes to
the database. psql must be on PATH (it is, in this checkout's test env).
"""
from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import statistics
import subprocess
import sys
import tempfile

PG = dict(host="127.0.0.1", port="32791", user="cowd_test", password="cowd_test")


def psql(db: str, sql: str) -> str:
    env = dict(os.environ)
    env["PGPASSWORD"] = PG["password"]
    cmd = ["psql", "-h", PG["host"], "-p", str(PG["port"]), "-U", PG["user"], "-d", db, "-At", "-c", sql]
    out = subprocess.run(cmd, check=True, capture_output=True, text=True, env=env)
    return out.stdout


def export(db: str) -> str:
    """Client-side \\copy of every provider-wire body; returns the file path."""
    handle = tempfile.NamedTemporaryFile(suffix=".csv", delete=False)
    path = handle.name
    handle.close()
    query = (
        "select r.artifact_id, replace(encode(o.compact_body,'base64'), E'\\n', '') "
        "from artifact_records r join artifact_objects o on o.sha256 = r.sha256 "
        "where r.media_type like '%provider-wire-request%'")
    psql(db, f"\\copy ({query}) to '{path}' with (format csv, delimiter '|')")
    return path


def fetch_bodies(db: str):
    """Yield (artifact_id, wire_body_bytes) for every provider-wire artifact."""
    path = export(db)
    try:
        csv.field_size_limit(1 << 30)
        with open(path, newline="") as handle:
            for row in csv.reader(handle, delimiter="|"):
                if len(row) != 2:
                    continue
                yield row[0], base64.b64decode(row[1])
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def composition(body: dict):
    body = body["provider_request"]["wire_request"]["body"]
    tools = body.get("tools") or []
    items = body.get("input") or []
    tools_bytes = sum(len(json.dumps(t, ensure_ascii=False).encode()) for t in tools)
    input_bytes = sum(len(json.dumps(m, ensure_ascii=False).encode()) for m in items)
    rendered = json.dumps(items, ensure_ascii=False)
    return {
        "tool_count": len(tools),
        "tools_bytes": tools_bytes,
        "input_bytes": input_bytes,
        "input_items": len(items),
        "agents_md": "AGENTS.md" in rendered or "AOCI" in rendered,
        "total_bytes": tools_bytes + input_bytes,
    }


def stats(values):
    if not values:
        return {"min": 0, "avg": 0, "p95": 0, "max": 0, "sum": 0, "n": 0}
    ordered = sorted(values)
    p95 = ordered[min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1))))]
    return {
        "min": ordered[0],
        "avg": int(statistics.mean(values)),
        "p95": p95,
        "max": ordered[-1],
        "sum": sum(values),
        "n": len(values),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", required=True)
    parser.add_argument("--json", default=None)
    args = parser.parse_args()
    rows = []
    skipped = 0
    for artifact_id, raw in fetch_bodies(args.db):
        try:
            rows.append(composition(json.loads(raw)))
        except Exception:
            skipped += 1
    if not rows:
        print(f"no provider-wire artifacts in {args.db}")
        return 1
    summary = {
        "db": args.db,
        "requests": len(rows),
        "skipped": skipped,
        "tools_bytes": stats([r["tools_bytes"] for r in rows]),
        "input_bytes": stats([r["input_bytes"] for r in rows]),
        "input_items": stats([r["input_items"] for r in rows]),
        "tool_count": stats([r["tool_count"] for r in rows]),
        "total_bytes": stats([r["total_bytes"] for r in rows]),
        "requests_with_agents_md": sum(1 for r in rows if r["agents_md"]),
    }
    total = summary["total_bytes"]["sum"] or 1
    summary["tools_share_percent"] = round(100.0 * summary["tools_bytes"]["sum"] / total, 1)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(summary, handle, indent=2, ensure_ascii=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())