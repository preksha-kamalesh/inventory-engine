# Inventory Reservation & Allocation Engine

An omnichannel inventory reservation, payment saga, and fulfilment allocation service backed by PostgreSQL 17, FastAPI, and HAProxy 3.0. Designed for zero oversell without a global inventory lock, exact idempotent replay, crash recovery across two stateless application replicas, and bounded optimal fulfilment allocation.

---
# Omnichannel Inventory Reservation & Allocation Engine

- **Candidate Name:** Preksha Kamalesh Babu
- **College Name:** PES University
- **College SRN:** PES2UG23CS902
- **Problem Statement:** P1 — Omnichannel Inventory Reservation and Allocation

---

## Repository

**GitHub:** [Inventory Reservation & Allocation Engine](https://github.com/preksha-kamalesh/inventory-engine)

The repository contains the application source code, Docker Compose configuration, automated tests, validation harness, and project documentation.

--- 

## 1. Overview & Architecture

Stock is distributed across **205 fulfilment nodes** (5 warehouses `W1`–`W5` and 200 store backrooms `S1`–`S200`) and **50 SKUs** (~1,200 initial sellable units in the standard seeded fixture). Each `(sku_id, node_id)` row enforces `sold + reserved + available = initial_sellable`, where `initial_sellable = GREATEST(0, physical_initial - safety_stock)`.

```
Clients / Harness
       │
       ▼
  HAProxy 3.0 (:8080, round-robin, /healthz check)
   ├──► app-1 (FastAPI + uvicorn :8000, pool max 15, sweeper + reconciler)
   └──► app-2 (FastAPI + uvicorn :8000, pool max 15, sweeper + reconciler)
          │                      │
          ▼                      ▼
   PostgreSQL 17           Mock Payment Provider (:8001)
   (READ COMMITTED)        (80% success / 15% decline / 5% timeout)
```

Key architectural properties:
- **Zero global lock:** Stock mutations lock only the targeted `(sku_id, node_id)` rows in deterministic `(sku_id, node_id)` order using `SELECT ... FOR NO KEY UPDATE`.
- **Consistent lock ordering:** All inventory-mutating and checkout-related transactions (reservations, checkout, finalization, compensation, expiry sweeper, and reconciler) acquire locks in strict order: `idempotency_keys` → `reservations` → `orders`/`sagas` → `inventory_balances` (sorted by `(sku_id, node_id)`). Read-only endpoints and mock-payment transactions do not acquire locks in this sequence.
- **No connection held across HTTP:** Payment calls run outside database transactions and outside connection pool checkouts.
- **Active-active background workers:** Both replicas run the reservation expiry sweeper (`FOR UPDATE SKIP LOCKED`) and the payment saga reconciler (`FOR UPDATE SKIP LOCKED` + lease versioning).
- **Separate health pool:** `GET /healthz` uses a dedicated 2-connection pool with a 2 s timeout so HAProxy health checks do not stall behind saturated request pools.

---

## 2. Technology Stack

- **Runtime:** Python 3.12 (via Docker `python:3.12-slim`)
- **API & Server:** FastAPI, Uvicorn (`--backlog 8192`)
- **Database & Driver:** PostgreSQL 17 (`max_connections=200`), `psycopg` 3 async + `psycopg_pool` (`min_size=2`, `max_size=15`, `timeout=30.0`, `check=AsyncConnectionPool.check_connection`)
- **Load Balancer:** HAProxy 3.0 (`maxconn 12000` global, `10000` frontend/defaults, `timeout server 60s`, `retry-on conn-failure empty-response`, `option redispatch`)
- **HTTP Client & Testing:** `httpx`, `pytest`, `pytest-asyncio`
- **Orchestration:** Docker Compose v2

### Implementation Scope
- **Implemented:** 5-minute TTL reservations with background sweeper expiry (`FOR UPDATE SKIP LOCKED`), 2-step and 1-step checkout sagas with PostgreSQL-backed idempotency (`TEXT` response replay + 20 s in-flight polling), unknown-payment reconciliation (`GET /charges/{key}` + `POST /void` tombstones + exponential backoff), bounded branch-and-bound allocator with atomic hold swap, separate `/healthz` connection pool, and stale-connection recovery (`check=AsyncConnectionPool.check_connection`).
- **Out of scope / not implemented:** Hot-SKU sharded counters (and any measured sharding throughput improvement), Redis, Kafka, PgBouncer, `DELETE /reservations`, authentication, and refunds.

---

## 3. Prerequisites & One-Command Setup

### Prerequisites
- Docker Engine / Docker Desktop
- Docker Compose v2 (`docker-compose` or `docker compose`)
- Bash

No local Python or PostgreSQL installation is required.

### One-Command Full Validation
Run the complete reproducible validation workflow in an isolated Compose project (resets volumes, builds images, starts services, seeds data, runs greedy baseline, runs the test suite, executes 5,000-case load + 500 replays + `SIGKILL` on `app-1` + 360 s drain, and verifies all 6 invariants):

```bash
bash harness/run_all.sh
```

To save logs and artifacts into a specific directory:

```bash
bash harness/run_all.sh harness/results-custom
```

### Manual Stack Usage
```bash
docker compose up -d --build postgres mock-payment app-1 app-2 haproxy
docker compose --profile harness run --rm data-gen
docker compose --profile tests run --rm tests pytest -v tests
docker compose --profile harness run --rm invariant-checker --drained
```

---

## 4. API Examples

Every `POST` write endpoint requires an `Idempotency-Key` header (missing key returns `400 {"error":"IDEMPOTENCY_KEY_REQUIRED"}`; reusing a key with a different payload hash returns `422`).

### `POST /reservations`
Holds stock at concrete fulfilment nodes for 5 minutes (`RESERVATION_TTL_S=300`).

Request:
```json
{
  "customer_id": "cust-123",
  "customer_location": {"latitude": 37.7749, "longitude": -122.4194},
  "items": [{"sku_id": "SKU-001", "qty": 2}]
}
```

Response (`201 Created`):
```json
{
  "reservation_id": "b6c0c988-2a7e-4b08-a2f2-6d1e8376810c",
  "status": "ACTIVE",
  "expires_at": "2026-11-28T12:25:00+00:00"
}
```
Insufficient stock returns `409 Conflict` with `{"error":"OUT_OF_STOCK"}`.

### `POST /checkout`
Supports both reservation-backed checkout (`{"reservation_id", "customer_location"}`) and direct 1-step checkout (`{"customer_id", "customer_location", "items"}`).

Response outcomes:
- `201 Created`: Order `CONFIRMED`, payment `CHARGED`, optimal allocations committed.
- `202 Accepted`: Order `PAYMENT_UNKNOWN` (payment timed out; holds retained until reconciler resolves with provider).
- `402 Payment Required`: Order `PAYMENT_DECLINED` (holds released).
- `409 Conflict`: `OUT_OF_STOCK`, `RESERVATION_EXPIRED`, `RESERVATION_NOT_FOUND`, or `IDEMPOTENCY_IN_PROGRESS` (if an in-flight request exceeds the 20 s poll window).

### Read Endpoints
- `GET /orders/{order_id}` — Returns `order_id`, `reservation_id`, `customer_id`, `status`, and `items`.
- `GET /orders/{order_id}/allocation-explanation` — Returns `order_id` and the allocator `trace` (candidate pruning, node expansions, cap hit status, and whether original holds were retained).
- `GET /inventory?sku_id=...&node_id=...` — Lists `physical_initial`, `safety_stock`, `initial_sellable`, `available`, `reserved`, `sold`.
- `GET /healthz` — Lightweight readiness check using the dedicated health pool.

---

## 5. Checkout Saga & Idempotency

### Saga Phases
1. **Tx1 (`_start_checkout`):** Inside a single PostgreSQL transaction, atomically claims the `idempotency_keys` row as `IN_PROGRESS` (`INSERT ... ON CONFLICT DO NOTHING`), transitions/creates the `reservations` row as `CHECKOUT_LOCKED`, creates `orders` (`PENDING`), `payments` (`PENDING`, key `pay:{order_id}`), and `sagas` (`CHARGING`, 10 s `lease_until`, `lease_version=1`).
2. **HTTP Payment Call (no DB lock/connection held):** Calls `POST /charges` on the payment provider with `Idempotency-Key: pay:{order_id}` (3 s HTTP timeout).
3. **Tx2 (`_record_payment_result`):** Verifies `lease_version` matches before updating `payments` and `sagas`.
   - On `200 CHARGED`: advances saga to `PAYMENT_SUCCEEDED`.
   - On `402 DECLINED`: releases holds back to `available`, sets order `PAYMENT_DECLINED`, stores `402` in `idempotency_keys`, marks saga `FAILED`.
   - On timeout / `504` / `5xx`: keeps holds `CHECKOUT_LOCKED`, sets order `PAYMENT_UNKNOWN`, stores `202` in `idempotency_keys`, sets saga `PAYMENT_UNKNOWN` for background reconciliation.
4. **Tx3 (`_finalize_allocation`):** Re-solves optimal allocation over `available + this order's holds` outside the transaction, then atomically swaps holds/allocations inside Tx3 (`lease_version`-guarded). If contested twice, falls back to committing the order's existing holds so a paid order never fails allocation.

### Crash & Unknown-Payment Recovery
- If a replica is `SIGKILL`ed after Tx1, Tx2, or before Tx3 commits, the surviving replica's reconciler claims expired `CHARGING` / `PAYMENT_SUCCEEDED` / `PAYMENT_UNKNOWN` sagas (`FOR UPDATE SKIP LOCKED`), incrementing `lease_version`.
- For `UNKNOWN` / expired `CHARGING` sagas, the reconciler queries `GET /charges/pay:{order_id}`:
  - `CHARGED` → proceeds to Tx3 allocation.
  - `DECLINED` → releases stock and marks `PAYMENT_DECLINED`.
  - `NOT_FOUND` → issues `POST /charges/pay:{order_id}/void` (creating a provider tombstone preserving `amount_cents` so late charges return `VOID` rather than charging); only after confirmed void is stock released.
  - Provider unreachable → retains holds and retries with exponential backoff capped at 15 s.

### Idempotency Guarantees
- Response JSON is serialized once, stored as `TEXT` in `idempotency_keys.response_body`, and replayed byte-for-byte.
- Concurrent duplicate `POST /checkout` requests see `IN_PROGRESS` and poll every 100 ms (for up to 20 s) without holding a database connection, returning the exact finalized response once the saga finishes.

---

## 6. What Each Important Test Proves

| Test Suite | What It Proves |
|---|---|
| `tests/test_allocator.py` | Pure allocator correctness: worked examples 5 & 6 (fewer shipments over closer nodes, safety stock never consumed), greedy-trap avoidance, integer-metre haversine distance, lexicographic tie-breaking, exact match against brute force across 2,000 random instances, and 205-node bounded search latency. |
| `tests/test_reservations_integration.py` | Single-unit contention across both replicas (`201` + `409`), concurrent same-key replay consistency, missing/mismatched key (`400`/`422`), `409` replay immutability after stock restoration, safety-stock enforcement, and deadlock-free overlapping multi-line carts. |
| `tests/test_checkout_integration.py` | Cross-replica single-unit checkout (`201` + `409`), declined payment stock release, concurrent in-flight replay (`IDEMPOTENCY_IN_PROGRESS` polling → identical order ID/status), 1-step checkout, and allocation explanation API. |
| `tests/test_allocation_integration.py` | Reservation-time vs checkout-time optimal reallocation, atomic hold swap with overlapping nodes, and fallback to existing holds under contention without oversell. |
| `tests/test_sweeper_integration.py` | Expired `ACTIVE` reservations return to `available` without an API call, `FOR UPDATE SKIP LOCKED` prevents double-release across concurrent sweepers, and `CHECKOUT_LOCKED` holds are never swept. |
| `tests/test_reconciler_integration.py` | Resolution of `timeout_charged`, `timeout_not_charged`, `decline`, and expired `CHARGING` sagas; void tombstone rejection of late charges; `ALREADY_CHARGED` handling during void; backoff when provider is unreachable; `lease_version` fencing against stale workers; and `SKIP LOCKED` exclusivity. |
| `tests/test_checkout_fault_points.py` | Replica crash (`os._exit`) at `after_tx1`, `during_payment_call`, `after_tx2`, and `inside_tx3_before_commit` is recovered by the surviving replica with all 6 invariants intact (skipped unless `CHECKOUT_TEST_FAULT_POINT` is configured). |
| `tests/test_harness.py` | Mock payment provider idempotency, conflict (`422`), void tombstone amount preservation on unseen keys, and invariant checker detection of broken conservation/ledger mismatches. |
| `tests/test_scaffold.py` | Schema constraints (`CHECK`s, generated `initial_sellable`), session timeouts, `/healthz` pool isolation under load, and request-pool recovery after dropped/restarted PostgreSQL connections. |

---

## 7. Validation Results (Two Complete Runs)

`bash harness/run_all.sh` was executed twice end-to-end in fresh, isolated Docker Compose projects (`inv-val-20261128-174853` and `inv-val-20261128-180308`), with results preserved in `harness/results-run1/` and `harness/results-run2/`.

> [!NOTE]
> **Why Run 1 and Run 2 executed `pytest` differently:** In Run 1, `pytest -v tests` ran as a single combined pass while `app-1` and `app-2` were running (`66 passed, 5 skipped in 7.53s`). In Run 2, `harness/run_all.sh` was updated to split `pytest` into two stages because `test_reconciler_integration.py` and `test_sweeper_integration.py` invoke worker functions directly against PostgreSQL and can race with the 1 s background loops on live `app-1`/`app-2` replicas:
> - **Run 2 Stage 5a (replicas up):** `test_allocation_integration.py`, `test_allocator.py`, `test_checkout_fault_points.py`, `test_checkout_integration.py`, `test_harness.py`, `test_load_runner.py`, `test_reservations_integration.py`, and `test_scaffold.py` → `52 passed, 4 skipped in 6.38s` (the 4 `test_checkout_fault_points.py` tests skipped because `CHECKOUT_TEST_FAULT_POINT` was unset).
> - **Run 2 Stage 5b (`app-1`/`app-2` stopped, `mock-payment` restarted):** `test_reconciler_integration.py` and `test_sweeper_integration.py` → `15 passed in 2.18s` (including `test_reconciler_skips_locked_candidate_to_claim_next_due_saga`, which had skipped in Run 1).

### Summary Comparison

| Metric | Run 1 (`harness/results-run1`) | Run 2 (`harness/results-run2`) |
|---|---|---|
| **Seeded Inventory** | 205 nodes, 50 SKUs, 10,250 rows, 1,200 sellable | 205 nodes, 50 SKUs, 10,250 rows, 1,200 sellable |
| **Pytest Suite** | Single pass: `66 passed, 5 skipped in 7.53s` | Split pass: `52 passed, 4 skipped in 6.38s` (API/domain/harness) + `15 passed in 2.18s` (isolated workers) |
| **Workload Cases** | 5,000 cases (5,462 HTTP requests recorded) | 5,000 cases (5,464 HTTP requests recorded) |
| **Workload Statuses** | `201`: 1,051, `202`: 31, `402`: 79, `409`: 4,301 | `201`: 1,034, `202`: 37, `402`: 99, `409`: 4,294 |
| **Initial Gateway Failures (`Gateway502`, retried)** | 2,054 (during `SIGKILL` on `app-1`) | 1,987 (during `SIGKILL` on `app-1`) |
| **Workload Final Errors (`>=500` / `None`)** | 0 | 0 |
| **Chaos Kill Target** | `app-1` `SIGKILL`ed after 108 responses | `app-1` `SIGKILL`ed after 101 responses |
| **Idempotency Replays** | 500 (`201`: 83, `202`: 6, `402`: 6, `409`: 405) | 500 (`201`: 82, `202`: 6, `402`: 7, `409`: 405) |
| **Replay Mismatches / Final Errors** | 0 mismatches / 0 errors (`load_runner.py` exit `0`) | 0 mismatches / 0 errors (`load_runner.py` exit `0`) |
| **Drain Wait** | 360 s | 360 s |
| **Drained Invariants (1–6)** | All 6 `PASS` (`reserved=0, unfinished_sagas=0, in_progress_keys=0`) | All 6 `PASS` (`reserved=0, unfinished_sagas=0, in_progress_keys=0`) |

---

## 8. Machine Specifications

Measured directly during the validation runs (`machine_info.txt`):
- **Host OS:** Darwin 25.6.0 (`RELEASE_ARM64_T8103`, `arm64`)
- **CPU:** 8 cores (`sysctl -n hw.ncpu`)
- **Memory:** 8,589,934,592 bytes (8 GiB, `sysctl -n hw.memsize`)
- **Docker:** Docker Desktop 4.48.0 (207573), Engine 28.5.1 (`linux/arm64`)
- **Docker Compose:** `v2.40.0-desktop.1`

---

## 9. Greedy vs. Optimized Allocation Results

Measured by `harness/greedy_baseline.py` on the fresh seeded fixture (seed `20261128`, 200 carts, 1,200 initial sellable units) in both runs:

| Strategy | Accepted Carts | Split Shipment Rate | Mean Shipments | Mean Distance (m) |
|---|---|---|---|---|
| **Greedy Nearest-Node** | 194 | `0.9845` (98.45%) | `1.985` | `4,673,427.7` |
| **Bounded Branch-and-Bound Allocator** | 194 | `0.7268` (72.68%) | `1.727` | `4,118,393.0` |

The optimized allocator achieved an absolute reduction in split-shipment rate of **25.77 percentage points** (`0.9845` → `0.7268`, a **~26.2% relative reduction**) and reduced mean total shipping distance by **555,034.7 m** (~11.9% relative reduction).

---

## 10. Latency, Errors, Retries & Invariant Results

### Concurrency Note
`load_runner.py` was invoked with `--concurrency 5000 --max-connections 5000`. That is the **configured** client semaphore and `httpx` connection cap, not a measurement of 5,000 simultaneously active server-side HTTP requests (requests queue across HAProxy and the 15-connection-per-replica PostgreSQL pools are suspected queuing points, and `app-1` is `SIGKILL`ed mid-run).

### Observed Latency & Retries
- **Run 1 Workload Latency:** `p50 = 87,592.297 ms`, `p90 = 124,810.488 ms`, `p95 = 126,482.726 ms`, `p99 = 128,221.959 ms`
- **Run 2 Workload Latency:** `p50 = 90,801.930 ms`, `p90 = 126,519.072 ms`, `p95 = 127,816.701 ms`, `p99 = 129,032.339 ms`
- **Run 1 Replay Latency:** `p50 = 2.278 ms`, `p90 = 2.988 ms`, `p95 = 3.884 ms`, `p99 = 7.462 ms`
- **Run 2 Replay Latency:** `p50 = 1.550 ms`, `p90 = 2.589 ms`, `p95 = 2.929 ms`, `p99 = 4.421 ms`
- **Initial Gateway Failures, Retries & Final Errors:**
  - **Run 1:** Recorded `2,054` initial `Gateway502` responses when `app-1` was terminated with `SIGKILL` mid-flight. All `2,054` succeeded on transport retry (`--transport-retries 3`), yielding `0` final workload request errors and `0` replay errors.
  - **Run 2:** Recorded `1,987` initial `Gateway502` responses when `app-1` was terminated with `SIGKILL` mid-flight. All `1,987` succeeded on transport retry (`--transport-retries 3`), yielding `0` final workload request errors and `0` replay errors.
  - Zero final request errors demonstrates correctness and recovery under client retries, not low latency or high burst throughput (see the ~88–91 s median and ~128–129 s p99 latencies above).

### Drained Invariant Results (Both Runs)
```text
Check        Result  Details
invariant 1  PASS    0 invalid inventory rows
invariant 2  PASS    0 safety-stock breaches
invariant 3  PASS    0 hold/balance mismatches
invariant 4  PASS    0 sold/allocation and 0 line/allocation mismatches
invariant 5  PASS    reserved=0, unfinished_sagas=0, in_progress_keys=0
invariant 6  PASS    0 order/provider ledger mismatches
```

---

## 11. Known Limitations & Honest Performance Caveats

1. **High tail latency under 5,000-request burst:** Pushing 5,000 configured concurrent requests into two uvicorn workers with `DB_POOL_MAX_SIZE=15` each yielded ~88–91 s median and ~128–129 s p99 latency under burst + replica kill. Connection-pool queuing and mid-flight replica termination are suspected contributors, though server-side lock/pool-wait profiling was not captured during these runs.
2. **In-process worker tests vs. live replicas:** `test_reconciler_integration.py` and `test_sweeper_integration.py` call `reconcile_due_sagas_once` / `sweep_expired_reservations_once` directly against PostgreSQL. If `app-1` and `app-2` are running simultaneously, their 1 s background loops can claim seeded rows first. Between Run 1 and Run 2, `harness/run_all.sh` was updated to stop `app-1`/`app-2` (and restart `mock-payment` after `test_scaffold.py` terminates PG backends) for those two test files.
3. **Fault-point tests skipped in both validation runs:** The 4 deterministic fault-point tests (`tests/test_checkout_fault_points.py`) and the live 5,000-case `SIGKILL` experiment are separate validation methods. Because `CHECKOUT_TEST_FAULT_POINT` was unset in `run_all.sh`, all 4 fault-point tests were skipped (not executed) in both Run 1 and Run 2.
4. **Load runner stdout capture:** In the preserved Run 1 and Run 2 artifacts, `load_runner.txt` did not capture container stdout because `run_all.sh` used `docker compose run --rm -d` (removing the container before `docker logs`); all per-request records, statuses, latencies, and transport errors are preserved in `load-results.jsonl`. `run_all.sh` has since been updated to omit `--rm` and remove the container after `docker logs` so future runs preserve the stdout JSON summary.
5. **Single-host Docker Desktop environment:** Both replicas, HAProxy, PostgreSQL, and the mock payment provider ran on one 8-core / 8 GiB ARM64 MacBook Pro, so network partitions and cross-host clock skew are not exercised.

---

## 12. Future Goals

- **Test & Harness Hygiene:** Tag worker unit/integration tests cleanly or gate background workers behind a test fixture so `pytest tests` is deterministic without stopping containers.
- **Fault-Point Automation & Payment Resilience:** Add a stage in `run_all.sh` (or a dedicated Compose override) that exercises all 4 `CHECKOUT_TEST_FAULT_POINT` crash points, and configure `check=AsyncConnectionPool.check_connection` on `mock-payment`'s pool as well.
- **Throughput & Pool Tuning:** Profile lock contention vs. pool wait time under 5,000-request bursts, tune `uvicorn --workers` / `DB_POOL_MAX_SIZE` against PostgreSQL `max_connections`, and add Prometheus/OpenTelemetry metrics for pool wait time and saga reconciliation lag.
