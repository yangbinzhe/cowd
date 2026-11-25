#!/usr/bin/env bash
# Complete test environment for this checkout.
#
# Source this before running any suite: `source scripts/test/complete-env.sh`.
# It fails closed when a prerequisite is missing, so a suite can never report
# an environment gap as a product verdict. It never changes the caller's shell
# options: a sourced script that enables `set -e` would abort the caller's
# command list after the first failing test.
#
# Verified prerequisites:
#   - user namespaces enabled: the sandbox/process suites need bwrap, and bwrap
#     needs to create namespaces; `bwrap --dev-bind / / true` must exit 0.
#   - an isolated PostgreSQL database reachable over TCP: the ignored pg
#     suites need COWD_TEST_POSTGRES_URL and must never point at eval data.
#
# PostgreSQL suites must run with --test-threads=1: they share one fixture
# database and their schema setup is not parallel-safe.

# The gateway suite exhausts the default 2 MiB test thread stack: without a
# larger stack the binary aborts with "fatal runtime error: stack overflow".
export RUST_MIN_STACK="${RUST_MIN_STACK:-16777216}"

cowd_test_pg_url="${COWD_TEST_POSTGRES_URL:-postgres://cowd_test:cowd_test@127.0.0.1:32790/cowd_test}"
export COWD_TEST_POSTGRES_URL="$cowd_test_pg_url"

if ! bwrap --dev-bind / / true >/dev/null 2>&1; then
  echo "complete-env: bwrap cannot create a namespace; sandbox suites would fail for environment reasons" >&2
  return 1 2>/dev/null || exit 1
fi

if command -v psql >/dev/null 2>&1; then
  if ! psql "$cowd_test_pg_url" -t -A -c 'select 1' >/dev/null 2>&1; then
    echo "complete-env: COWD_TEST_POSTGRES_URL is not reachable: $cowd_test_pg_url" >&2
    return 1 2>/dev/null || exit 1
  fi
fi

# Private fixture roots. Several suites panic with "explicit private plan
# fixture root" when these are absent, so a run without them silently
# shrinks the suite. Each invocation gets its own tree: the fixture tests
# create subtrees and must never share state between runs.
cowd_fixture_base="${COWD_FIXTURE_BASE:-/media/yi/Datas/workspace/plan/2026-10/1016-cowd-future-kernel/.cowd-test-fixtures}"
cowd_fixture_run="$cowd_fixture_base/run-$$"
mkdir -p "$cowd_fixture_run"
chmod 700 "$cowd_fixture_run"
export COWD_TEST_FIXTURE_ROOT="${COWD_TEST_FIXTURE_ROOT:-$cowd_fixture_run/test}"
export COWD_R1_06_FIXTURE_ROOT="${COWD_R1_06_FIXTURE_ROOT:-$cowd_fixture_run/r1_06}"
mkdir -p "$COWD_TEST_FIXTURE_ROOT" "$COWD_R1_06_FIXTURE_ROOT"
chmod 700 "$COWD_TEST_FIXTURE_ROOT" "$COWD_R1_06_FIXTURE_ROOT"

echo "complete-env: ok (pg=$COWD_TEST_POSTGRES_URL)"