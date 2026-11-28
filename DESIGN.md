# DESIGN.md — Aptos P1: Omnichannel Inventory Reservation and Allocation

## 1. What I am trying to solve

The main challenge in this problem is keeping inventory and payment state correct when multiple requests arrive at the same time and either application replica can crash.

I am focusing on four things:

1. **Preventing overselling.** Two requests may try to reserve the last unit at the same time. I need to protect the inventory rows involved without locking the entire inventory table.
2. **Handling unknown payment results.** A payment timeout does not necessarily mean the payment failed. I need to check the provider's status before releasing the stock.
3. **Choosing fulfilment nodes.** I want to minimise the number of shipments first and the total distance second. A greedy choice can create unnecessary split shipments, so I will use a bounded search.
4. **Recovering checkout.** If a replica crashes during checkout, the other replica should be able to continue from the state saved in PostgreSQL without creating another order or charge.

The main inventory invariant is:

```text
sold + reserved + available = initial_sellable
```

Online orders must not consume safety stock.

## 2. Assumptions

- `physical_initial` is the initial physical quantity at a fulfilment node.
- `initial_sellable = GREATEST(0, physical_initial - safety_stock)`.
- Quantities are whole units, and each inventory row represents one SKU at one node.
- A reservation holds stock at actual fulfilment nodes for five minutes. A line can be split across nodes if the allocation plan requires it.
- Customer location is optional. If the customer location or required node coordinates are missing, the allocator assigns an equal distance of 0 metres to all candidate nodes, so distance does not influence the allocation tie-break.
- The mock payment provider supports an idempotency key, status lookup and voiding. I will use `pay:{order_id}` as the provider key.
- If payment times out, I will keep the stock reserved until I know whether the payment went through or the provider confirms the payment key has been voided.
- PostgreSQL is the shared source of truth. I will not depend on application memory for inventory, idempotency or recovery state.

## 3. Architecture

I am using two stateless FastAPI replicas behind HAProxy. Both replicas use the same PostgreSQL database. The expiry worker and payment reconciler run on both replicas, so either replica can continue the work if the other one stops.

```mermaid
flowchart TB
    Client["Web / Mobile / Store clients"]
    LB["HAProxy :8080"]

    subgraph R1["FastAPI replica 1"]
        API1["API handlers"]
        Alloc1["Allocation function"]
        Sweep1["Expiry sweeper"]
        Recon1["Payment reconciler"]
        API1 --> Alloc1
    end

    subgraph R2["FastAPI replica 2"]
        API2["API handlers"]
        Alloc2["Allocation function"]
        Sweep2["Expiry sweeper"]
        Recon2["Payment reconciler"]
        API2 --> Alloc2
    end

    DB[("PostgreSQL 17")]
    Pay["Mock payment provider"]
    Harness["Test and load harness"]

    Client --> LB
    LB --> API1
    LB --> API2
    API1 --> DB
    API2 --> DB
    Sweep1 --> DB
    Sweep2 --> DB
    Recon1 --> DB
    Recon2 --> DB
    API1 --> Pay
    API2 --> Pay
    Recon1 --> Pay
    Recon2 --> Pay
    Pay -- "mock_payment.charges" --> DB
    Harness --> LB
    Harness --> DB
    Harness --> Pay
```

The main components are:

- **HAProxy:** Sends requests to either FastAPI replica.
- **FastAPI:** Handles reservations, checkout, idempotency and read APIs.
- **Allocation function:** A pure function. It takes the cart, stock at each node and distances, and returns an allocation plan and trace. It does not query the database itself.
- **PostgreSQL:** Stores inventory, reservation holds, orders, allocations, payments, idempotency responses, saga state and the mock payment ledger (`mock_payment.charges`).
- **Expiry sweeper:** Runs on both replicas and releases expired `ACTIVE` reservations using batches with `FOR NO KEY UPDATE SKIP LOCKED`.
- **Payment reconciler:** Runs on both replicas and resumes checkout sagas that are due for retry or have an expired lease using `FOR NO KEY UPDATE SKIP LOCKED`.
- **Harness:** Separate from the application. It contains the mock payment provider, test data generator, load runner, greedy baseline, chaos killer and invariant checker. The harness will not import application code.

## 4. Data model

I plan to use these main tables:

| Table | What I use it for |
|---|---|
| `sku_prices` | Unit price in cents for each SKU. |
| `fulfillment_nodes` | Fulfilment node coordinates (`latitude`, `longitude`) for distance calculation. |
| `inventory_balances` | One row per `(sku_id, node_id)`, with physical quantity, safety stock, initial sellable quantity, available, reserved and sold counts. |
| `reservations` | Reservation details, customer, expiry and status. |
| `reservation_holds` | The actual quantity held for each reservation, SKU and node. |
| `orders`, `order_lines` | The order and the quantities requested in it. |
| `allocations` | The quantities finally assigned to fulfilment nodes. |
| `payments` | Payment amount, provider key and the payment result we have observed. |
| `sagas` | Checkout progress, lease owner, lease expiry, lease version, retry time and attempt count. |
| `idempotency_keys` | Request hash, status, resource ID, response code and the exact response body. |
| `allocation_explanations` | The allocation result and its explanation, including whether the original holds had to be retained. |
| `mock_payment.charges` | Persistent mock payment provider ledger and void tombstones stored in PostgreSQL. |

I will use primary keys, foreign keys, unique constraints and CHECK constraints wherever they help enforce these relationships. In particular, inventory counts must be non-negative and the database must enforce:

```text
sold + reserved + available = initial_sellable
```

Every reserved unit is backed by a row in `reservation_holds` (with a foreign key to `inventory_balances` and positive quantity checks). Cross-table sum equality (`inventory_balances.reserved = SUM(reservation_holds.quantity)`) is maintained by application transactions rather than a cross-table database `CHECK` constraint, and is verified by the invariant checker.

## 5. Inventory consistency and locking

I will use PostgreSQL `READ COMMITTED` isolation with short transactions. I will not keep a transaction or database connection open while waiting for the payment provider's HTTP response.

To avoid deadlocks, inventory-mutating and checkout-related transactions (reservations, checkout, finalization, compensation, expiry sweeper and reconciler) acquire locks in the same order:

1. `idempotency_keys`
2. `reservations`
3. `orders`, `payments` and `sagas`
4. `inventory_balances`, sorted by `(sku_id, node_id)`

Read-only endpoints and mock-payment provider transactions do not follow this lock order.

I will explicitly select inventory rows in sorted order using `SELECT ... FOR NO KEY UPDATE` before updating them. I will not depend on the order of rows in an `UPDATE ... FROM`.

For a reservation, I first read the candidate stock without locks and calculate an allocation plan. Then, inside the transaction, I claim the idempotency key, lock the selected rows in order, check the quantities again and apply the holds. If the stock changed, I roll back to a savepoint, read the latest stock and solve again, up to three attempts. If those attempts are not enough, I lock all rows for the cart's SKUs in order and make the decision using that locked data. I should not return `OUT_OF_STOCK` just because the first few attempts lost a race.

If two requests want the last unit, one request gets the row lock and reserves it. The other waits, checks the committed quantity and cannot reserve that same unit.

All expiry and time comparisons will use PostgreSQL `clock_timestamp()`, evaluated after the relevant row lock has been acquired. This avoids making a decision using a timestamp from before waiting for a lock.

I will retry a whole short transaction up to three times, with jitter, for PostgreSQL deadlock (`40P01`) or lock-not-available (`55P03`) errors.

## 6. Idempotency

Every write request must have an `Idempotency-Key`.

The idempotency table will have a primary key on `(scope, key)` and store the request hash, status, resource ID, response code and response body as `TEXT`.

I will claim the key using `INSERT ... ON CONFLICT DO NOTHING` inside the same transaction as the first state change. This way, a concurrent request with the same key waits for the first transaction to finish and then reads its result. I do not need a separate idempotency lease.

For reservations, the key claim, stock update and response are committed together. For checkout, the key is saved as `IN_PROGRESS` along with the order, payment and saga in the first transaction.

If a checkout replay arrives while the first request is still running, it will poll every 100 ms for up to 20 seconds without holding a database connection. If it is still running after that, it returns `409 IDEMPOTENCY_IN_PROGRESS`. The saga is responsible for completing the key.

I will serialize the response body once, save the exact text and send those same bytes on replay. I will not store it as JSONB because I want the replayed response body to remain identical.

The expected outcomes are:

- Missing idempotency key: `400`.
- Same key and same request hash: return the original result.
- Same key with a different request hash: `422`.
- Deterministic outcomes (`201`, `202`, `402` and `409`): store and replay them.
- `5xx` responses: do not store them.
- If a stock claim fails part-way through, roll back to the savepoint and store the final `409` response.

## 7. Checkout and payment recovery

Checkout is split into short database transactions around the payment call:

1. **Tx1:** Claim the idempotency key, lock and validate the reservation, and save the order, payment and saga.
2. **Payment call:** Call the mock provider outside the database transaction using `pay:{order_id}`.
3. **Tx2:** Save the payment result returned by the provider.
4. **Tx3:** Confirm the order and allocation, or release the holds if the provider definitively did not charge.

The saga states will be `CHARGING`, `PAYMENT_SUCCEEDED`, `PAYMENT_UNKNOWN`, `COMPLETED` and `FAILED`.

The order states will be `PENDING`, `PAYMENT_UNKNOWN`, `CONFIRMED`, `PAYMENT_DECLINED` and `PAYMENT_FAILED`.

Reservation states will be `ACTIVE`, `CHECKOUT_LOCKED`, `CONFIRMED`, `RELEASED` and `EXPIRED`. The expiry sweeper only processes `ACTIVE` reservations. Checkout changes the reservation to `CHECKOUT_LOCKED`, so the sweeper cannot release it while checkout is in progress.

The saga lease will be 10 seconds, and the payment HTTP timeout will be 3 seconds. A worker claims a saga using `FOR NO KEY UPDATE SKIP LOCKED`. Every claim increments `lease_version`; every later write by that worker checks the version. If the version no longer matches, the worker must not update the saga. This prevents an old worker from overwriting the work of a newer one.

I will handle payment results as follows:

- **Declined:** Release the reservation holds and mark the order `PAYMENT_DECLINED`.
- **Charged:** Continue with allocation and confirm the order.
- **Timeout or unclear result:** Mark the payment `PAYMENT_UNKNOWN`, keep the holds and let the reconciler check the provider.
- **Provider says `CHARGED`:** Continue checkout.
- **Provider says `DECLINED`:** Release the holds and fail the order.
- **Provider says `NOT_FOUND`:** Void the provider key before releasing stock. The void must create a tombstone so a late charge using that key is rejected. If the provider says it was already charged, continue checkout instead.
- **Provider unavailable:** Keep the holds and retry with backoff, capped at 15 seconds. I will not release stock just because a timeout or deadline passed.

The reconciler checks `PAYMENT_UNKNOWN` sagas, expired `CHARGING` sagas and expired `PAYMENT_SUCCEEDED` sagas. It queries the provider and either continues checkout (including finalizing allocation for `PAYMENT_SUCCEEDED`) or releases the stock after a definitive not-charged result.

If a replica crashes, an uncommitted PostgreSQL transaction is rolled back. The other replica can claim the saga after its lease expires and continue from the saved state. The provider key stays the same, so retrying the charge does not create a second payment.

## 8. Allocation approach

The allocator is a pure function. Its inputs are the cart, available stock at each node and integer distances in metres. Its output is the selected nodes, quantities and a trace explaining the result.

I will compare plans in this order:

1. Fewest shipments.
2. Lowest total distance across the selected nodes.
3. Sorted node IDs as a deterministic tie-breaker.

A line can be split across nodes only when that is needed by the objective. A plan using one node for all items should beat a plan that needs multiple shipments, even if the one-node option is farther away.

I will seed branch-and-bound with a greedy max-cover solution so there is an initial valid plan. I will prune a node only when the specified dominance conditions hold: either a no-farther node can cover every SKU quantity that the pruned node can supply, or enough nearer nodes with an identical clamped supply vector are already retained to cover the cart.

The search is capped at 5,000 expansions and 50 ms. If it reaches the cap, it returns the best valid plan found so far and records in the trace that the search was capped. I will solve outside database transactions except for the last-resort reservation path, where the relevant rows are already locked.

Stock is held at actual fulfilment nodes when the reservation is created. After payment succeeds, the allocator re-solves using available stock plus this order's own holds and tries to swap the holds atomically. If a better plan is contested twice, I will keep the existing valid holds. A paid order should not fail just because a better allocation could not be obtained.

## 9. API and runtime setup

The main APIs are:

- `POST /reservations` — creates a five-minute reservation and returns `201` or `409`.
- `POST /checkout` — accepts a reservation, or a customer and cart for one-step checkout. It can return `201` for confirmed, `202` for unknown payment, `402` for declined payment or `409`.
- `GET /orders/{id}` — returns order status.
- `GET /inventory` — returns inventory.
- `GET /orders/{id}/allocation-explanation` — returns the allocation explanation.
- `GET /healthz` — health check.

For the local deployment, I will use the settings from the project requirements:

- HAProxy `maxconn` of at least 10,000, server timeout of 60 seconds, retries for connection failure or empty response, and redispatch.
- The HAProxy health check must not wait for a connection from the normal request pool.
- Each replica has a request pool (`request_pool`) maximum of 15 connections and a 30-second pool-acquire timeout, plus a dedicated 2-connection `health_pool` (2-second timeout) for `/healthz`. Both pools configure `AsyncConnectionPool.check_connection` so stale connections are discarded and replaced after a PostgreSQL restart.
- The sweeper and reconciler use dedicated database connections.
- HTTPX has `max_connections=1000`.
- Uvicorn uses a backlog of 8192.
- The PostgreSQL schema is loaded once through `docker-entrypoint-initdb.d`.

A local pool timeout, where a request has not actually been sent, will be logged separately from a payment or upstream timeout.

## 10. Invariants and testing

I will use the separate invariant checker to verify:

1. For every `(sku_id, node_id)`, counts are non-negative and `sold + reserved + available = initial_sellable`.
2. Physical stock remaining never goes below the protected safety stock.
3. `reserved` equals the sum of holds belonging to `ACTIVE` and `CHECKOUT_LOCKED` reservations.
4. `sold` equals allocations for confirmed orders, and each confirmed order's allocations add up to its order lines.
5. After the system drains, `reserved = 0`, there are no unfinished sagas and there are no `IN_PROGRESS` idempotency keys.
6. Against the provider ledger, each confirmed order has exactly one charge for the correct amount, and failed or declined orders have no charge. Unfinished orders are skipped during the run, but there should be none after drain.

I will test the worked examples in the project requirements, including expiry without an API call, two replicas competing for the last unit, payment decline, payment timeout, the one-shipment allocation example, safety stock, idempotent checkout and a replica crash after payment succeeds.

The full acceptance run is 5,000 configured concurrent client checkouts across 50 SKUs with about 1,200 sellable units. I will also replay 500 random idempotency keys and check that they do not create new orders. After killing one replica during the run, the system should drain within six minutes with no reserved stock left and all invariants holding (assuming the payment provider is reachable; during a prolonged provider outage, holds are retained until payment is resolved or voiding is confirmed). Finally, I will compare the split-shipment rate with the printed greedy baseline; it must be strictly lower.

## 11. Trade-offs and things I am not building

I am not adding Redis, Kafka, PgBouncer, hot-SKU sharded counters, a reservation delete endpoint, authentication or refunds. PostgreSQL already gives me the shared transactional state and row locking needed for this assignment. Adding a broker or cache would add more moving parts without solving the main inventory correctness problem.

There are still trade-offs and validation limits. A single PostgreSQL primary is a point of failure, popular SKUs can cause row-lock contention, and stock can remain held while the payment provider is unavailable. The allocator is also bounded, so when its search cap is reached it returns its best valid plan so far rather than claiming that the plan is always globally optimal. Validation runs on a single Docker host rather than across multiple hosts or regions; the load harness specifies configured client concurrency (`5,000`) rather than measuring peak simultaneous server-side active requests, and server-side lock-wait and connection-pool-wait profiling has not been performed. I am accepting these limits and focusing on making inventory, payment and recovery behaviour correct and testable.
