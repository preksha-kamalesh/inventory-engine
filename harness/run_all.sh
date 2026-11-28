#!/usr/bin/env bash
# harness/run_all.sh — Reproducible validation workflow from a clean Git checkout.
# Requires only Docker and Docker Compose v2. No local Python or PostgreSQL.
#
# Usage:
#   bash harness/run_all.sh [RESULTS_DIR]
#
# If RESULTS_DIR is not given, one is created under harness/results-<timestamp>.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

# ── Compose binary ──────────────────────────────────────────────────────────
if command -v docker-compose &>/dev/null; then
  DC=(docker-compose)
elif docker compose version &>/dev/null 2>&1; then
  DC=(docker compose)
else
  echo "FATAL: neither docker-compose nor 'docker compose' found" >&2
  exit 1
fi

# ── Project name and results directory ──────────────────────────────────────
TIMESTAMP="$(date +%Y%m%d-%H%M%S)"
PROJECT="inv-val-${TIMESTAMP}"
RESULTS="${1:-${ROOT}/harness/results-${TIMESTAMP}}"
mkdir -p "$RESULTS"

COMPOSE_FILES=(-f docker-compose.yml -f docker-compose.validation.yml)
DC_CMD=("${DC[@]}" -p "$PROJECT" "${COMPOSE_FILES[@]}")

echo "========================================"
echo "  Inventory Engine — Full Validation"
echo "========================================"
echo "project  = $PROJECT"
echo "results  = $RESULTS"
echo "compose  = ${DC[*]} ${COMPOSE_FILES[*]}"
echo "started  = $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "========================================"
echo ""

# ── Helper: timestamp for log prefixes ──────────────────────────────────────
ts() { date -u +%H:%M:%S; }

# ── Cleanup on exit ─────────────────────────────────────────────────────────
cleanup() {
  local exit_code=$?
  echo ""
  echo "[$(ts)] Collecting service logs..."
  "${DC_CMD[@]}" logs --no-color --timestamps > "$RESULTS/docker-compose.log" 2>&1 || true
  echo "[$(ts)] Tearing down project $PROJECT..."
  "${DC_CMD[@]}" down -v --remove-orphans 2>&1 || true
  echo "[$(ts)] Cleanup complete."
  exit $exit_code
}
trap cleanup EXIT

# ── Stage 1: Reset ──────────────────────────────────────────────────────────
echo "[$(ts)] Stage 1: Resetting compose project and volumes..."
"${DC_CMD[@]}" down -v --remove-orphans 2>&1 | tail -5
echo "[$(ts)] Stage 1: DONE"
echo ""

# ── Stage 2: Build and start ────────────────────────────────────────────────
echo "[$(ts)] Stage 2: Building images..."
"${DC_CMD[@]}" build 2>&1
echo "[$(ts)] Stage 2: Starting services..."
"${DC_CMD[@]}" up -d postgres mock-payment app-1 app-2 haproxy 2>&1
echo "[$(ts)] Stage 2: Waiting for health checks (up to 90s)..."

HEALTH_START=$SECONDS
while true; do
  # Count services that are NOT healthy yet
  NOT_HEALTHY=0
  for svc in postgres mock-payment app-1 app-2; do
    HEALTH=$("${DC_CMD[@]}" ps --format '{{.Health}}' "$svc" 2>/dev/null || echo "unknown")
    if [ "$HEALTH" != "healthy" ]; then
      NOT_HEALTHY=$((NOT_HEALTHY + 1))
    fi
  done
  if [ "$NOT_HEALTHY" -eq 0 ]; then
    break
  fi
  ELAPSED=$((SECONDS - HEALTH_START))
  if [ "$ELAPSED" -ge 90 ]; then
    echo "FATAL: services did not become healthy within 90s" >&2
    "${DC_CMD[@]}" ps 2>&1
    exit 1
  fi
  sleep 2
done
"${DC_CMD[@]}" ps 2>&1
echo "[$(ts)] Stage 2: DONE"
echo ""

# ── Stage 3: Seed fixtures ─────────────────────────────────────────────────
echo "[$(ts)] Stage 3: Seeding standard fixture (205 nodes, 50 SKUs, ~1200 sellable)..."
"${DC_CMD[@]}" --profile harness run --rm data-gen 2>&1 | tee "$RESULTS/seed.json"
echo ""
echo "[$(ts)] Stage 3: DONE"
echo ""

# ── Stage 4: Greedy baseline comparison ────────────────────────────────────
# Runs on fresh inventory (reserved=0, sold=0) before any load.
echo "[$(ts)] Stage 4: Running greedy baseline comparison..."
"${DC_CMD[@]}" --profile harness run --rm \
  --entrypoint python \
  invariant-checker \
  harness/greedy_baseline.py \
    --database-url "postgresql://inventory:inventory@postgres:5432/inventory" \
    --app-url http://haproxy:8080 \
  2>&1 | tee "$RESULTS/greedy_baseline.txt"
GREEDY_EXIT=${PIPESTATUS[0]}
if [ "$GREEDY_EXIT" -ne 0 ]; then
  echo "FATAL: greedy baseline failed with exit $GREEDY_EXIT" >&2
  exit 1
fi
echo "[$(ts)] Stage 4: DONE"
echo ""

# ── Stage 5: Full test suite ───────────────────────────────────────────────
# Run API/domain/harness tests with replicas up, then stop replicas for the
# in-process worker tests (reconciler/sweeper) so live background loops do
# not race with test fixtures, then restart replicas and wait for healthy.
echo "[$(ts)] Stage 5: Running complete test suite..."
"${DC_CMD[@]}" --profile tests run --rm \
  -e CHECKOUT_TEST_FAULT_POINT= \
  tests pytest -v tests \
    --ignore=tests/test_reconciler_integration.py \
    --ignore=tests/test_sweeper_integration.py \
  2>&1 | tee "$RESULTS/pytest.txt"

echo "[$(ts)] Stopping app-1 and app-2 and refreshing mock-payment for isolated worker tests..."
"${DC_CMD[@]}" stop app-1 app-2 2>&1
"${DC_CMD[@]}" restart mock-payment 2>&1
while [ "$("${DC_CMD[@]}" ps --format '{{.Health}}' mock-payment 2>/dev/null || echo unknown)" != "healthy" ]; do
  sleep 1
done
"${DC_CMD[@]}" --profile tests run --rm --no-deps \
  -e CHECKOUT_TEST_FAULT_POINT= \
  tests pytest -v tests/test_reconciler_integration.py tests/test_sweeper_integration.py \
  2>&1 | tee -a "$RESULTS/pytest.txt"

echo "[$(ts)] Restarting app-1 and app-2..."
"${DC_CMD[@]}" start app-1 app-2 2>&1
HEALTH_START=$SECONDS
while true; do
  NOT_HEALTHY=0
  for svc in app-1 app-2; do
    HEALTH=$("${DC_CMD[@]}" ps --format '{{.Health}}' "$svc" 2>/dev/null || echo "unknown")
    if [ "$HEALTH" != "healthy" ]; then
      NOT_HEALTHY=$((NOT_HEALTHY + 1))
    fi
  done
  if [ "$NOT_HEALTHY" -eq 0 ]; then
    break
  fi
  if [ $((SECONDS - HEALTH_START)) -ge 60 ]; then
    echo "FATAL: app-1/app-2 did not become healthy after worker tests" >&2
    exit 1
  fi
  sleep 2
done
echo "[$(ts)] Stage 5: DONE"
echo ""

# ── Stages 6-9: Load workload + SIGKILL + drain + invariant checker ────────
# chaos_killer.py uses subprocess to call docker, so it must run from a
# context that has the Docker CLI. We implement the equivalent logic in bash.
echo "[$(ts)] Stages 6-9: Load → SIGKILL → 6-minute drain → invariants"
echo "  This takes approximately 8-10 minutes."
echo ""

# -- 6a: Identify container to kill
APP1_CONTAINER=$("${DC_CMD[@]}" ps -q app-1 2>/dev/null | head -1)
if [ -z "$APP1_CONTAINER" ]; then
  echo "FATAL: could not find app-1 container" >&2
  exit 1
fi
echo "[$(ts)] Target container: app-1 ($APP1_CONTAINER)"

# -- 6b: Start the load runner in a container (background)
LOAD_JSONL="$RESULTS/load-results.jsonl"
CONTAINER_JSONL="/workspace/harness/load-results-chaos-${TIMESTAMP}.jsonl"

echo "[$(ts)] Starting load runner (5000 requests, 500 replays)..."
"${DC_CMD[@]}" --profile tests run -d \
  -v "${ROOT}:/workspace" \
  --name "${PROJECT}-load-runner" \
  tests \
  python harness/load_runner.py \
    --requests 5000 \
    --concurrency 5000 \
    --max-connections 5000 \
    --replay-count 500 \
    --transport-retries 3 \
    --base-url http://haproxy:8080 \
    --database-url "postgresql://inventory:inventory@postgres:5432/inventory" \
    --payment-url http://mock-payment:8001 \
    --output "$CONTAINER_JSONL" \
  2>&1
LOAD_CONTAINER="${PROJECT}-load-runner"

# -- 6c: Wait until some responses are recorded before killing
echo "[$(ts)] Waiting for at least 100 responses before SIGKILL..."
KILL_DEADLINE=$((SECONDS + 120))
while true; do
  if ! docker inspect "$LOAD_CONTAINER" &>/dev/null 2>&1; then
    echo "FATAL: load runner container exited before kill point" >&2
    exit 1
  fi
  JSONL_FILE="${ROOT}/harness/load-results-chaos-${TIMESTAMP}.jsonl"
  if [ -f "$JSONL_FILE" ]; then
    LINES=$(wc -l < "$JSONL_FILE" 2>/dev/null || echo 0)
    LINES=$(echo "$LINES" | tr -d ' ')
    if [ "$LINES" -ge 100 ]; then
      echo "[$(ts)] $LINES responses recorded — proceeding with SIGKILL"
      break
    fi
  fi
  if [ "$SECONDS" -ge "$KILL_DEADLINE" ]; then
    echo "FATAL: load runner did not record 100 responses within 120s" >&2
    exit 1
  fi
  sleep 0.5
done

# -- 7: Kill one replica
echo "[$(ts)] Stage 7: Sending SIGKILL to app-1 ($APP1_CONTAINER)..."
docker kill -s SIGKILL "$APP1_CONTAINER" 2>&1
echo "[$(ts)] Replica killed."

# -- Wait for load runner to finish
echo "[$(ts)] Waiting for load runner to complete..."
LOAD_EXIT=$(docker wait "$LOAD_CONTAINER" 2>/dev/null || echo 1)
docker logs "$LOAD_CONTAINER" > "$RESULTS/load_runner.txt" 2>&1 || true
docker rm -f "$LOAD_CONTAINER" >/dev/null 2>&1 || true
echo "[$(ts)] Load runner exited: $LOAD_EXIT"

# Copy results
if [ -f "${ROOT}/harness/load-results-chaos-${TIMESTAMP}.jsonl" ]; then
  cp "${ROOT}/harness/load-results-chaos-${TIMESTAMP}.jsonl" "$LOAD_JSONL"
fi

# -- 8: Restart app-1 and wait for 6-minute drain
echo "[$(ts)] Restarting app-1..."
"${DC_CMD[@]}" up -d app-1 2>&1
sleep 5
echo "[$(ts)] Stage 8: Waiting 360 seconds for reservation expiry and saga drain..."
sleep 360
echo "[$(ts)] Drain complete."

# -- 9: Drained invariant checker
echo "[$(ts)] Stage 9: Running drained invariant checker..."
"${DC_CMD[@]}" --profile harness run --rm invariant-checker --drained 2>&1 \
  | tee "$RESULTS/invariants_drained.txt"
INVARIANT_EXIT=${PIPESTATUS[0]}
echo "invariant_exit=$INVARIANT_EXIT" >> "$RESULTS/invariants_drained.txt"
if [ "$INVARIANT_EXIT" -ne 0 ]; then
  echo "FATAL: drained invariant checker FAILED (exit $INVARIANT_EXIT)" >&2
  exit 1
fi
echo "[$(ts)] Stages 6-9: DONE"
echo ""

# ── Stage 10: Save machine info, logs, and summary ─────────────────────────
echo "[$(ts)] Stage 10: Collecting machine info and final results..."
{
  echo "=== Machine Information ==="
  echo "hostname: $(hostname)"
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  uname -a
  echo ""
  echo "=== CPU ==="
  sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo "unknown"
  echo ""
  echo "=== Memory ==="
  sysctl -n hw.memsize 2>/dev/null || (grep MemTotal /proc/meminfo 2>/dev/null) || echo "unknown"
  echo ""
  echo "=== Docker ==="
  docker version 2>/dev/null || echo "unknown"
  echo ""
  echo "=== Docker Compose ==="
  "${DC[@]}" version 2>/dev/null || echo "unknown"
  echo ""
  echo "=== Disk ==="
  df -h . 2>/dev/null || true
} > "$RESULTS/machine_info.txt" 2>&1

echo "[$(ts)] Stage 10: DONE"
echo ""

# ── Final summary ───────────────────────────────────────────────────────────
echo "========================================"
echo "  Validation Complete"
echo "========================================"
echo "project    = $PROJECT"
echo "results    = $RESULTS"
echo "finished   = $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo ""
echo "Result files:"
ls -la "$RESULTS/"
echo ""
echo "All stages passed."
