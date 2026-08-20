#!/usr/bin/env bash
set -uo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$ROOT/docker-compose.yml}"
# One compose project per run (PID-scoped) so concurrent verify scripts don't
# collide on the same project name. The base image is multi-arch and follows
# the host, so both amd64 and arm64 machines can run this.
PROJECT="gogo-verify-1-$$"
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

# Sanity: the broker must be healthy before the load test.
if ! curl -sf -o /dev/null --max-time 5 "${BASE_URL}/health"; then
  echo "[EXPECT] GET /health 200 before load"
  echo "[ACTUAL] /health not reachable before load"
  exit 2
fi

# 段2: drive concurrent produce load so the per-request counter is bumped by
# many goroutines at once. Each POST /api/v1/produce writes one record and
# bumps the per-request counter once. The persisted total (messages_total) is
# correct; the per-request counter (produce_seen) loses increments when the
# bump is not synchronized.
if ! curl -sf -o /dev/null --max-time 5 -X POST "${BASE_URL}/api/v1/topics" \
    -H 'Content-Type: application/json' \
    -d '{"name":"verify","partitions":4}'; then
  echo "[EXPECT] POST /api/v1/topics 201 (topic created)"
  echo "[ACTUAL] creating topic failed"
  exit 2
fi

PRODUCE_URL="${BASE_URL}/api/v1/produce"
# xargs -P keeps a pool of concurrent curls; widely available on both GNU and
# BSD. Fall back to a background-curl loop where xargs -P is unavailable.
flood() {
  local n="$1" par="$2"
  if seq 1 "$n" 2>/dev/null | xargs -P "$par" -I{} curl -s -o /dev/null --max-time 5 \
      -X POST "${PRODUCE_URL}" -H 'Content-Type: application/json' \
      -d '{"topic":"verify","value":"m"}' 2>/dev/null; then
    return 0
  fi
  local b i
  for b in $(seq 1 40); do
    for i in $(seq 1 100); do
      curl -s -o /dev/null --max-time 3 -X POST "${PRODUCE_URL}" \
        -H 'Content-Type: application/json' -d '{"topic":"verify","value":"m"}' &
    done
    wait
  done
}

# ~12000 requests at high concurrency exposes the lost-update gap reliably.
flood 12000 500

# Give in-flight requests a moment to drain, then read the counters a few
# times (the per-request counter never decreases, so the first non-empty read
# wins).
sleep 1
resp=""
for _attempt in 1 2 3 4 5; do
  resp="$(curl -s --max-time 5 "${BASE_URL}/api/v1/metrics" || true)"
  case "$resp" in *"produce_seen"*) break ;; esac
  sleep 1
done

# 段3: read the externally-observable counters and compare.
total="$(printf '%s' "$resp" | sed -n 's/.*"messages_total":\([0-9][0-9]*\).*/\1/p' | head -n1)"
seen="$(printf '%s' "$resp" | sed -n 's/.*"produce_seen":\([0-9][0-9]*\).*/\1/p' | head -n1)"

# A clean build does not expose produce_seen at all; treat that as
# bug-absent (exit 0), proving the script is not unconditionally red.
if [ -z "$total" ] || [ -z "$seen" ]; then
  echo "[EXPECT] GET /api/v1/metrics returns JSON with messages_total and produce_seen (bug absent on a clean build)"
  echo "[ACTUAL] no counters returned: ${resp:-<empty>}"
  exit 0
fi

if [ "$seen" -lt "$total" ]; then
  echo "[EXPECT] produce_seen == messages_total (counter survives concurrent updates)"
  echo "[ACTUAL] produce_seen=${seen} < messages_total=${total} (concurrent updates lost)"
  exit 1
fi

echo "[EXPECT] produce_seen == messages_total (counter survives concurrent updates)"
echo "[ACTUAL] produce_seen=${seen} messages_total=${total} (no lost updates)"
exit 0
