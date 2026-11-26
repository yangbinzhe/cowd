#!/usr/bin/env bash
# Report which runtime event kinds carry the most duplicated payload bytes.
# Usage: COWD_TEST_POSTGRES_URL=postgres://... bash scripts/diagnostics/payload-duplication.sh
set -euo pipefail
: "${COWD_TEST_POSTGRES_URL:?set COWD_TEST_POSTGRES_URL to the evidence database}"
psql "$COWD_TEST_POSTGRES_URL" -v ON_ERROR_STOP=1 <<'SQL'
WITH e AS (
  SELECT kind, payload::text AS text,
         sha256(convert_to(payload::text, 'UTF8')) AS digest
  FROM runtime_events
), per_digest AS (
  SELECT kind, digest, count(*) AS copies, sum(length(text))::bigint AS bytes
  FROM e GROUP BY kind, digest
)
SELECT kind,
       count(*) AS distinct_payloads,
       sum(copies) AS events,
       pg_size_pretty(sum(bytes)) AS payload_bytes,
       pg_size_pretty(sum(CASE WHEN copies > 1 THEN bytes - bytes / copies ELSE 0 END)) AS redundant_bytes
FROM per_digest
GROUP BY kind
ORDER BY sum(CASE WHEN copies > 1 THEN bytes - bytes / copies ELSE 0 END) DESC NULLS LAST
LIMIT 15;
SQL

echo
echo 'nested tool_batch zlib bodies (payload_ref.sha256):'
psql "$COWD_TEST_POSTGRES_URL" -v ON_ERROR_STOP=1 <<'SQL'
WITH bodies AS (
  SELECT (payload->'ticket'->>'payload_ref')::jsonb->>'sha256' AS sha,
         ((payload->'ticket'->>'payload_ref')::jsonb->>'decoded_bytes')::bigint AS bytes
  FROM runtime_events
  WHERE payload->'ticket'->>'payload_ref' LIKE '%cowd_tool_batch_zlib_v1%'
), per_sha AS (
  SELECT sha, count(*) AS copies, max(bytes) AS bytes FROM bodies GROUP BY sha
)
SELECT count(*) AS distinct_bodies,
       sum(copies) AS writes,
       pg_size_pretty(sum(bytes * copies)) AS logical_body_bytes,
       pg_size_pretty((sum(bytes * copies) - sum(bytes))::bigint) AS redundant_body_bytes
FROM per_sha;
SQL

echo
echo 'nested tools arrays (payload.**.tools):'
psql "$COWD_TEST_POSTGRES_URL" -v ON_ERROR_STOP=1 <<'SQL'
WITH t AS (
  SELECT jsonb_path_query(payload, '$.**.tools') AS tools FROM runtime_events
), d AS (
  SELECT DISTINCT tools FROM t
)
SELECT count(*) AS occurrences,
       pg_size_pretty(sum(length(tools::text))::bigint) AS logical_tools_bytes,
       pg_size_pretty((sum(length(tools::text)) - (SELECT coalesce(sum(length(x::text)),0) FROM d x))::bigint) AS redundant_tools_bytes
FROM t;
SQL
