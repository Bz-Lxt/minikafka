#!/usr/bin/env bash
set -uo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$ROOT/docker-compose.yml}"
# One compose project per run (PID-scoped) so concurrent verify scripts don't
# collide on the same project name. The base image is multi-arch and follows
# the host, so both amd64 and arm64 machines can run this.
PROJECT="gogo-verify-3-$$"
HOST_PORT="${HOST_PORT:-18137}"
BASE_URL="http://127.0.0.1:${HOST_PORT}"

cleanup() {
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

# 段1: bring the service up with the repo's own compose. A build/start failure
# is an environment problem (exit 2), not a bug reproduction. The base image is
# the official multi-arch golang image; do not pin --platform.
if ! docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d --wait; then
  echo "[EXPECT] docker compose up succeeded"
  echo "[ACTUAL] compose up failed"
  exit 2
fi

# Sanity: the broker must be healthy before the check.
if ! curl -sf -o /dev/null --max-time 5 "${BASE_URL}/health"; then
  echo "[EXPECT] GET /health 200 before check"
  echo "[ACTUAL] /health not reachable"
  exit 2
fi

# 段2: produce several distinct messages into one partition, then read them
# back through the public read endpoint. The read path returns every message;
# when a later message overwrites the buffer an earlier message still points
# into, the earlier values collapse to the last message's value.
if ! curl -sf -o /dev/null --max-time 5 -X POST "${BASE_URL}/api/v1/topics" \
    -H 'Content-Type: application/json' \
    -d '{"name":"verify","partitions":1}'; then
  echo "[EXPECT] POST /api/v1/topics 201 (topic created)"
  echo "[ACTUAL] creating topic failed"
  exit 2
fi

produce() {
  local v="$1"
  curl -s -o /dev/null --max-time 5 -X POST "${BASE_URL}/api/v1/produce" \
    -H 'Content-Type: application/json' \
    -d "{\"topic\":\"verify\",\"value\":\"${v}\",\"partition\":0}" >/dev/null 2>&1
}

# Distinct values with no substring overlap so the grep extraction is safe.
VAL_A="alpha"
VAL_B="bravo"
VAL_C="charlie"
produce "$VAL_A"
produce "$VAL_B"
produce "$VAL_C"

# Give the writes a moment to settle, then read them back.
sleep 1
resp=""
for _attempt in 1 2 3 4 5; do
  resp="$(curl -s --max-time 5 "${BASE_URL}/api/v1/topics/verify/messages?partition=0&offset=0&limit=10" || true)"
  case "$resp" in *"\"messages\""*) break ;; esac
  sleep 1
done

# 段3: extract the returned message values in order and assert they survived.
# On a clean build the three distinct values come back in order. On the broken
# read path, earlier values are overwritten by the last message's value, so
# the distinct-value count drops to one.
if [ -z "$resp" ]; then
  echo "[EXPECT] GET /api/v1/topics/verify/messages returns JSON with messages"
  echo "[ACTUAL] empty response"
  exit 2
fi

vals="$(printf '%s' "$resp" | grep -o '"value":"[^"]*"' | sed 's/.*"value":"//; s/"$//')"
count="$(printf '%s\n' "$vals" | grep -c . || true)"
uniq="$(printf '%s\n' "$vals" | sort -u | grep -c . || true)"

if [ "$count" -ne 3 ]; then
  echo "[EXPECT] read returns 3 messages"
  echo "[ACTUAL] read returned ${count} messages"
  exit 1
fi

if [ "$uniq" -lt 3 ]; then
  echo "[EXPECT] 3 distinct message values (alpha / bravo / charlie)"
  echo "[ACTUAL] ${uniq} distinct value(s) -- earlier messages overwritten by the last"
  exit 1
fi

echo "[EXPECT] 3 distinct message values (alpha / bravo / charlie)"
echo "[ACTUAL] ${count} messages, ${uniq} distinct value(s)"
exit 0
