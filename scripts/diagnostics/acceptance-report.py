#!/usr/bin/env python3
"""Acceptance report for one live_one_team_execution run.

Reads the run database and prints the closure chain a reviewer needs:
  request -> waiting -> carrier -> objective_review applied -> goal.completed
with a PASS/FAIL verdict. It never mutates the database.

Usage: COWD_TEST_POSTGRES_URL=postgres://... python3 scripts/diagnostics/acceptance-report.py
"""
import os
import subprocess
import sys

URL = os.environ.get("COWD_TEST_POSTGRES_URL")
if not URL:
    raise SystemExit("set COWD_TEST_POSTGRES_URL to the run database")


def psql(sql: str) -> str:
    out = subprocess.run(["psql", URL, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql],
                         capture_output=True, text=True)
    if out.returncode != 0:
        return "psql-error: " + out.stderr.strip().splitlines()[-1][:200]
    return out.stdout.strip()


def one(select: str, where: str) -> str:
    return psql(f"select coalesce((select {select} from runtime_events where {where} limit 1), 0)")


request = one("count(*)", "kind = 'agentic.action_applied' and payload->'envelope'->'action'->>'kind' = 'objective_complete_request'")
waiting = one("count(*)", "kind = 'goal.completion_waiting'")
completed = one("count(*)", "kind = 'goal.completed'")
reviews = one("count(*)", "kind = 'agentic.action_applied' and payload->'envelope'->'action'->>'kind' = 'objective_review'")
carrier = one("count(*)", "kind = 'agentic.action_applied' and payload->'envelope'->'action'->>'kind' = 'task_publish' and payload->'envelope'->'action'->'input'->>'purpose' = 'exploration'")
published = one("count(*)", "kind = 'agentic.action_applied' and payload->'envelope'->'action'->>'kind' = 'task_publish'")
accepted = one("count(*)", "kind = 'agentic.action_applied' and payload->'envelope'->'action'->>'kind' = 'task_review' and payload->'envelope'->'action'->'input'->>'decision' = 'accept'")
failed = one("count(*)", "kind = 'agentic.action_applied' and payload->'envelope'->'action'->>'kind' = 'task_attempt_fail'")
terminal = psql("select payload->'goal'->>'completion' || ' | ' || coalesce(payload->'goal'->'terminal'->>'kind', '-') from runtime_events where kind = 'goal.completed' order by commit_cursor desc limit 1")

print("== closure chain ==")
print(f"objective_complete_request | {request}")
print(f"goal.completion_waiting   | {waiting}")
print(f"exploration carrier       | {carrier}")
print(f"objective_review applied  | {reviews}")
print(f"goal.completed            | {completed}")
print("")
print("== work ==")
print(f"tasks published / accepted / attempt_failed | {published} / {accepted} / {failed}")
print(f"terminal                  | {terminal or '-'}")
print("")
passed = completed not in ("0", "") and reviews not in ("0", "") and bool(terminal)
print("VERDICT:", "PASS goal.completed" if passed else "FAIL no goal.completed")
sys.exit(0 if passed else 1)