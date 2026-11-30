#!/usr/bin/env bash
# Replay one recorded run's failing review step instead of re-running the whole
# 90-minute scenario. Copies the run database to a scratch database, so the
# original evidence is never mutated.
#
# Usage: scripts/diagnostics/replay-review.sh <source-db> [scratch-db]
set -euo pipefail

src="${1:?usage: replay-review.sh <source-db> [scratch-db]}"
dst="${2:-cowd_eval_replay_$(date +%s)}"

echo "== copy ${src} -> ${dst} =="
psql "${COWD_TEST_POSTGRES_URL%/*}/postgres" -At -c "drop database if exists ${dst} with (force)" >/dev/null
psql "${COWD_TEST_POSTGRES_URL%/*}/postgres" -At -c "create database ${dst} template ${src}" >/dev/null
psql "${COWD_TEST_POSTGRES_URL%/*}/${dst}" -At -c "select count(*) from runtime_events"

echo "== scratch database ready: ${dst} =="
echo "point the replay test at it:"
echo "  COWD_TEST_POSTGRES_URL=${COWD_TEST_POSTGRES_URL%/*}/${dst} \\"
echo "    cargo test -p runtime --test replay_review -- --ignored --nocapture"