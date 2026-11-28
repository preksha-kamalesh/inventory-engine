# Project rules: Aptos P1, inventory reservation and allocation

Read this before every task. If a task conflicts with this file, stop and say so.

## 1. What is being built

A retailer sells through web, mobile and 200 stores. Stock sits in 5 warehouses and 200 store backrooms.

Requirements:
- `POST /reservations` holds cart lines for 5 minutes. Expired holds return to available stock with no API call.
- `POST /checkout`: confirm reservation, charge payment (mock: 15% decline, 5% timeout with unknown result), allocate fulfilment nodes, confirm order. Every failure undoes exactly what was done before it.
- Allocation: fewest shipments first, then shortest total distance. Each node keeps safety stock that online orders cannot use.
- Every write takes an `Idempotency-Key`. A replay returns the original result, even if the first call is still running.
- Two replicas. Either may be `kill -9`ed during checkout.

Hard core: zero oversell without a global inventory lock; resolving unknown payments; better-than-greedy allocation with a bounded search; crash recovery of the saga.

Worked examples (each needs an automated test):
1. SKU A at W1 has 10. Reserve 3: available 7, reserved 3. After expiry with no API call: 10 and 0.
2. SKU B has 1 unit. Two simultaneous checkouts, one per replica: exactly one 201, the other 409 `OUT_OF_STOCK`. Sold = 1.
3. Payment declined: reservation released, no allocation, order `PAYMENT_DECLINED`, stock restored.
4. Payment timeout: do not release, do not confirm. `PAYMENT_UNKNOWN`, reconcile. Charged: allocate. Not charged: release and fail.
5. Cart A, B, C. W1 (10 km) has A, B; S7 (5 km) has C; W2 (40 km) has all three. Correct answer: one shipment from W2.
6. S7 has 3 of A with safety stock 2: only 1 sellable. A request for 2 must use another node.
7. Checkout retried with the same key before the first finishes: same order ID and status; one order.
8. Replica killed after payment succeeds, before allocation: a survivor finishes allocation; nothing stays reserved forever.

Definition of done:
- 5,000 concurrent checkouts, 50 SKUs, about 1,200 sellable units: for every (SKU, node), `sold + reserved + available = initial`.
- No node below safety stock. No allocation to a node without stock.
- Replaying 500 random keys returns identical responses and creates no new orders.
- One replica killed mid-run: after 6 minutes reserved = 0 and the invariant holds.
- Split-shipment rate strictly below the printed greedy baseline.

An oversell or money that does not add up in the live harness run is an automatic fail.

## 2. Stack (fixed)

Python 3.12, FastAPI, uvicorn, psycopg 3 async with `psycopg_pool`, raw parameterized SQL, PostgreSQL 17, HAProxy 3.0, httpx, pytest. Docker Compose.
No Redis, Kafka, ORM, repository base classes, DI container, or message-bus abstraction.

Layout:
```
app/        main.py config.py db/ api/ domain/allocator.py services/ workers/
tests/
harness/    mock_payment/ data_gen.py load_runner.py greedy_baseline.py chaos_killer.py invariant_checker.py
infra/      haproxy.cfg
docker-compose.yml  README.md  DESIGN.md
```
`harness/` imports nothing from `app/`.

## 3. Design decisions (locked)

### Stock
- `inventory_balances(sku_id, node_id)`: `physical_initial, safety_stock, initial_sellable, available, reserved, sold`.
- `initial_sellable = GREATEST(0, physical_initial - safety_stock)`.
- Database `CHECK`s: all counts >= 0; `sold + reserved + available = initial_sellable`.
- Every reserved unit is backed by a row in `reservation_holds(reservation_id, sku_id, node_id, quantity)`.
- Holds are placed on real nodes at reservation time. After payment the allocator re-solves over available + this order's own holds and swaps atomically.

### Transactions and locks
- READ COMMITTED. No transaction or pooled connection is held across an HTTP call.
- One lock order in EVERY transaction, including finalization, compensation and the sweeper: idempotency_keys, then reservations, then orders/sagas, then inventory_balances sorted by `(sku_id, node_id)`.
- Lock inventory with an explicit ordered `SELECT ... FOR NO KEY UPDATE`, then update. Never rely on the row order of an `UPDATE ... FROM`.
- Retry a whole short transaction up to 3 times, with jitter, on 40P01 or 55P03.
- All time comparisons use database `clock_timestamp()`, evaluated after the row lock is held.

### Reserving stock
1. Look up the idempotency key. If it exists, follow the idempotency rules and stop.
2. Read candidate rows without locks and solve in memory. If total available for any SKU is below demand, the answer is a definitive 409: claim the key and store it.
3. Open the transaction: claim the key, take a savepoint, lock the chosen rows in order, verify, apply. If short, roll back to the savepoint, re-read, re-solve (max 3).
4. Last resort: lock all rows of the cart's SKUs in order, solve on that data, decide. Never return `OUT_OF_STOCK` just because retries ran out.
1-step checkout uses the same procedure inside Tx1.

### Idempotency
- Table `idempotency_keys`, primary key `(scope, key)`: request hash, status, resource id, response code, response body as TEXT.
- Claim with `INSERT ... ON CONFLICT DO NOTHING` INSIDE the transaction that makes the first state change. A concurrent duplicate blocks on the unique index until that commit, then reads the row. No separate idempotency lease.
- Reservations: claim, stock change and stored response are one transaction.
- Checkout: key `IN_PROGRESS`, order, payment and saga commit together in Tx1. Duplicates poll every 100 ms for up to 20 s without holding a connection, then 409 `IDEMPOTENCY_IN_PROGRESS`. Only the saga drives recovery, and it completes the key.
- Serialize the response body once, store that exact text, send those bytes both first time and on replay. Not JSONB.
- Deterministic outcomes (201, 202, 402, 409) are stored and never change. 5xx are not stored. Missing key: 400. Same key, different body hash: 422. Expected business failures after a partial stock claim: roll back to a savepoint, then store the 409.

### Saga and payment
- Saga states: `CHARGING, PAYMENT_SUCCEEDED, PAYMENT_UNKNOWN, COMPLETED, FAILED`.
- Order states: `PENDING, PAYMENT_UNKNOWN, CONFIRMED, PAYMENT_DECLINED, PAYMENT_FAILED`.
- Reservation states: `ACTIVE, CHECKOUT_LOCKED, CONFIRMED, RELEASED, EXPIRED`. The sweeper touches only `ACTIVE`.
- Saga row has `lease_owner, lease_until, lease_version, next_retry_at, attempts`. Lease 10 s, payment HTTP timeout 3 s. Every claim increments `lease_version`; every later write checks it and aborts if 0 rows match.
- Provider key is always `pay:{order_id}`. The provider deduplicates on it.
- Stock is released only on a definitive "not charged": a decline, or a confirmed void. A void tombstones the key so a late charge is rejected.
- Recovery of an `UNKNOWN` or expired `CHARGING` saga: query status. CHARGED: continue to allocation. DECLINED: release. NOT_FOUND: void, then release. If void answers already charged: continue to allocation.
- Provider unreachable: keep the hold and retry with backoff capped at 15 s. Never release on a deadline.
- Allocation cannot fail after payment: if the better plan is contested twice, commit the existing holds.

### Allocator
- Pure function, no database access. Input: cart, per-node stock, integer distances in metres. Output: plan and trace.
- Objective, lexicographic: shipments, total distance (sum over chosen nodes), sorted node IDs.
- One line may be split across nodes only because the objective needs it (fewer shipments always wins).
- Prune node k only if (a) a node no farther than k covers the full demanded quantity of every SKU k can supply, or (b) enough nearer nodes with an identical clamped supply vector are already kept to satisfy the cart.
- Branch and bound seeded with greedy max-cover; cap 5,000 expansions and 50 ms; return the incumbent on cap and say so in the trace.
- Solve outside transactions (except the last-resort reservation path).

### Running it
- HAProxy: `maxconn` at least 10000, `timeout server` 60s, retries with `retry-on conn-failure empty-response`, `option redispatch`.
- The load-balancer health check must not wait on the request connection pool, or load marks both replicas down.
- Pool max 15 per replica. Requests queue for a connection (acquire timeout 30 s); do not shed the 5,000 burst with 503s.
- Sweeper and reconciler use dedicated connections. Both run on both replicas with `FOR UPDATE SKIP LOCKED`.
- httpx client `max_connections` 1000. A local pool timeout (request never sent) must be logged distinctly.
- uvicorn `--backlog 8192`.
- Schema loads once via Postgres `docker-entrypoint-initdb.d`.

### API
- `POST /reservations` `{customer_id, customer_location?, items:[{sku_id, qty}]}`: 201 or 409.
- `POST /checkout` with `{reservation_id, customer_location}` or `{customer_id, customer_location, items}`: 201 confirmed, 202 unknown, 402 declined, 409.
- `GET /orders/{id}`, `GET /inventory`, `GET /orders/{id}/allocation-explanation`, `GET /healthz`.

### Invariants (checked by `harness/invariant_checker.py`)
1. Per row conservation, no negatives.
2. `physical_initial - sold >= LEAST(physical_initial, safety_stock)`.
3. `reserved` = sum of holds of `ACTIVE` and `CHECKOUT_LOCKED` reservations.
4. `sold` = sum of allocations of confirmed orders; each confirmed order's allocations equal its lines.
5. After drain: reserved = 0, no unfinished saga, no `IN_PROGRESS` key.
6. Against the provider ledger: every confirmed order has exactly one charge for its exact amount; every failed or declined order has none. Unfinished orders are skipped, and after drain there are none.

### Deliberately out of scope
Redis, Kafka, PgBouncer, hot-SKU sharded counters, reservation delete endpoint, auth, refunds.

## 4. How to work

- One slice per task. Show a short plan first; do not build ahead.
- For concurrency, money and recovery code, write the test first and show it failing.
- Never weaken a constraint or assertion, skip or delete a failing test, or add a sleep to hide a race. Find the root cause.
- Run the tests and paste real output. Never claim a pass or a number you did not observe.
- No dead code, no speculative abstractions, small files, plain names.
- After each task: list changed files, explain each transaction (what it locks, in what order, what happens if the process dies at each line), and name anything untested.
- Do NOT write or edit `DESIGN.md`. The candidate writes it.
- Commit with an honest message when asked. Never rewrite, backdate or squash history.
