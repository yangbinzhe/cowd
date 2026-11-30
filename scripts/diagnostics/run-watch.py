#!/usr/bin/env python3
"""Run watchdog: stop an eval run the moment it cannot make progress.

The 2026-11-30 RUN-A lesson: polling alone is not process control. A run that
parked in completion_waiting without a review, kept refusing the same citation,
or stopped writing events must be stopped and diagnosed immediately instead of
being waited out for the full 90-minute window.

Usage: run-watch.py --db DB [--stall-min 10] [--review-wait-min 15] [--interval 30]
Exit: 0 PASS, 3 stopped by a rule, 4 db error.
"""
import argparse, json, os, subprocess, sys, time

KNOWN_REFUSALS = (
    "proof child does not match",
    "review citation refused",
    "is not verified",
    "does not belong to its original physical producer",
    "no delegated parent",
)


def psql(db, sql):
    env = dict(os.environ, PGPASSWORD=os.environ.get("PGPASSWORD", "cowd_test"))
    return subprocess.run(
        ["psql", "-h", "127.0.0.1", "-p", "32791", "-U", "cowd_test", "-d", db, "-At", "-c", sql],
        capture_output=True, text=True, env=env, timeout=60,
    ).stdout.strip()


def count(db, kind):
    try:
        return int(psql(db, "select count(*) from runtime_events where kind=%s" % repr(kind)) or 0)
    except ValueError:
        return 0


def latest_ms(db):
    try:
        return int(psql(db, "select coalesce(max(created_at_ms),0) from runtime_events") or 0)
    except ValueError:
        return 0


def refusal_since(db, since_ms):
    row = psql(db, "select coalesce(payload->>%s, %s) from runtime_events where kind=%s and created_at_ms >= %d order by commit_cursor desc limit 1" % (repr("output_preview"), repr(""), repr("tool.invocation.failed"), since_ms))
    for marker in KNOWN_REFUSALS:
        if marker in row:
            return row[:300]
    return ""


def timeline(script, db):
    if os.path.exists(script):
        try:
            subprocess.run([sys.executable, script, db], timeout=120)
        except Exception:
            pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--interval", type=int, default=30)
    ap.add_argument("--stall-min", type=int, default=10)
    ap.add_argument("--review-wait-min", type=int, default=15)
    ap.add_argument("--timeline-script", default="scripts/diagnostics/run-timeline.py")
    args = ap.parse_args()

    started = time.time()
    started_ms = int(started * 1000)
    last_ms = -1
    last_change = started
    waiting_since = None

    while True:
        now = time.time()
        completed = count(args.db, "goal.completed")
        if completed:
            print(json.dumps({"watch": "pass", "goal_completed": completed, "elapsed_s": int(now - started)}))
            return 0

        refusal = refusal_since(args.db, started_ms)
        if refusal:
            print(json.dumps({"watch": "stopped", "rule": "known_refusal", "text": refusal, "elapsed_s": int(now - started)}, ensure_ascii=False))
            timeline(args.timeline_script, args.db)
            return 3

        waiting = count(args.db, "goal.completion_waiting")
        reviews = count(args.db, "tool.invocation.started")
        if waiting:
            waiting_since = waiting_since or now
            if now - waiting_since > args.review_wait_min * 60 and reviews == 0:
                print(json.dumps({"watch": "stopped", "rule": "no_review_after_waiting", "waited_s": int(now - waiting_since)}, ensure_ascii=False))
                timeline(args.timeline_script, args.db)
                return 3

        fresh = latest_ms(args.db)
        if fresh != last_ms:
            last_ms = fresh
            last_change = now
        elif now - last_change > args.stall_min * 60:
            print(json.dumps({"watch": "stopped", "rule": "event_stall", "stalled_s": int(now - last_change)}, ensure_ascii=False))
            timeline(args.timeline_script, args.db)
            return 3

        print(json.dumps({"watch": "running", "waiting": waiting, "review_tool_starts": reviews, "elapsed_s": int(now - started)}), flush=True)
        time.sleep(args.interval)


if __name__ == "__main__":
    sys.exit(main())