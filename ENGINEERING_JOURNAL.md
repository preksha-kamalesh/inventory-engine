# Engineering Journal

## Inventory Reservation & Allocation Engine --- Aptos P1

**Project:** Omnichannel Inventory Reservation & Allocation Engine\
**Stack:** Python 3.12, FastAPI, PostgreSQL 17, psycopg 3, Docker
Compose, HAProxy 3.0\
**Architecture:** Two stateless application replicas, shared PostgreSQL
database, and a persistent mock payment provider.

> This journal records the engineering process and results shared during
> development. Quantitative claims should be checked against the
> repository's preserved logs and test artifacts before final
> submission.

------------------------------------------------------------------------

# 1. Project Overview

The objective was to build an omnichannel inventory reservation and
allocation engine that could handle concurrent checkouts, prevent
overselling, manage uncertain payment outcomes, recover from application
crashes, and optimize fulfilment across multiple inventory nodes.

The difficult part was not simply implementing reservation and checkout
APIs. The system needed to preserve inventory correctness when multiple
application replicas processed requests simultaneously and when failures
occurred between stages of a checkout.

The implementation was built around PostgreSQL as the consistency
boundary, with explicit transaction boundaries, deterministic row-lock
ordering, idempotency records, and recoverable checkout sagas.

The seeded environment contains:

-   205 fulfilment nodes: 5 warehouses and 200 store backrooms.
-   50 SKUs.
-   Approximately 1,200 initial sellable units.
-   Two FastAPI application replicas.
-   HAProxy for request distribution.
-   A separate mock payment provider.

# 2. Project Decomposition and Execution Strategy

Rather than implementing the inventory engine as one large application,
I decomposed the assignment into sequential engineering workstreams.
Each workstream addressed a specific system responsibility and
established a validation checkpoint before dependent functionality was
introduced.

The objective was to reduce implementation complexity, isolate failure
domains, and establish correctness incrementally instead of attempting
to debug the entire distributed workflow at once.

## Workstream 1 --- Infrastructure and Database Foundation

**Objective:** Establish the execution environment and define the
system's consistency boundaries before implementing business
functionality.

Scope:

-   Docker Compose environment.
-   Two application replicas behind HAProxy.
-   PostgreSQL schema and inventory constraints.
-   Database connection pools and session-level timeouts.
-   Health-check endpoint.
-   Initial database integrity tests.

**Validation gate:** Both replicas must start successfully, remain
reachable through HAProxy, and enforce inventory conservation
constraints.

## Workstream 2 --- Test Harness and Inventory Foundations

**Objective:** Build the independent infrastructure needed to generate
workloads and verify correctness.

Scope:

-   Mock payment provider.
-   Deterministic inventory and fulfilment-node seeding.
-   Inventory invariant checker.
-   Initial provider idempotency and void tests.
-   Detection of intentionally corrupted inventory and ledger state.

**Validation gate:** Seeded inventory must satisfy the applicable
invariants, and the checker must detect deliberately introduced
inconsistencies.

## Workstream 3 --- Reservation and Inventory Correctness

**Objective:** Implement the core inventory reservation lifecycle while
preventing overselling across replicas.

Scope:

-   Reservation creation.
-   Idempotency-key management.
-   Exact response replay.
-   Safety-stock enforcement.
-   Ordered inventory row locking.
-   Concurrent multi-line reservation handling.

**Validation gate:** Concurrent requests competing for the same unit
must not reserve more stock than is available. Repeated requests with
the same key must return the original result.

## Workstream 4 --- Reservation Expiry and Background Processing

**Objective:** Ensure inventory does not remain reserved indefinitely
when customers abandon their reservations.

Scope:

-   Five-minute reservation TTL.
-   Background expiry sweeper on both replicas.
-   Batch processing with `FOR UPDATE SKIP LOCKED`.
-   Coordination between reservation expiry and checkout.
-   Protection against duplicate stock release.

**Validation gate:** Expired reservations must release inventory exactly
once, while checkout-locked reservations must remain protected.

## Workstream 5 --- Checkout Saga and Payment Integration

**Objective:** Introduce a recoverable checkout workflow that separates
inventory state from external payment execution.

Scope:

-   Reservation-backed checkout.
-   Direct checkout.
-   Transaction boundaries across Tx1, payment HTTP call, Tx2 and Tx3.
-   Payment success and decline handling.
-   Payment idempotency using `pay:{order_id}`.
-   Lease-version fencing.
-   Inventory compensation after definitive payment decline.

**Validation gate:** Successful payments must result in confirmed
orders, declined payments must release their holds, and duplicate
checkout requests must not create duplicate orders.

## Workstream 6 --- Unknown Payment Reconciliation

**Objective:** Handle ambiguous payment outcomes without releasing
inventory prematurely or charging customers twice.

Scope:

-   `PAYMENT_UNKNOWN` state.
-   Persistent provider charge ledger.
-   Background saga reconciler.
-   Provider status queries.
-   Void-before-release behavior for unknown charges.
-   Late-charge protection.
-   Exponential backoff and stale-worker fencing.

**Validation gate:** Both charged and not-charged timeout scenarios must
resolve correctly. Provider unavailability must not cause unsafe
inventory release.

## Workstream 7 --- Fulfilment Allocation Optimization

**Objective:** Replace simple allocation logic with a bounded
optimization algorithm that considers shipment count, distance and
safety stock.

Scope:

-   Haversine distance calculations.
-   Greedy max-cover initial solution.
-   Branch-and-bound search.
-   Pruning and search limits.
-   Deterministic tie-breaking.
-   Independent brute-force oracle.
-   Greedy baseline comparison.
-   Integration at reservation and checkout finalization.

**Validation gate:** The allocator must match the brute-force oracle on
randomized small instances and achieve a strictly lower split-shipment
rate than the greedy baseline.

## Workstream 8 --- Atomic Reallocation and Explanation API

**Objective:** Make post-payment allocation changes safe and expose the
reasoning behind allocation decisions.

Scope:

-   Atomic hold swapping during checkout finalization.
-   Locking the union of old and new inventory rows.
-   Net inventory delta calculation.
-   Bounded re-solving under contention.
-   Fallback to existing holds.
-   Persisted allocation trace.
-   `GET /orders/{id}/allocation-explanation`.

**Validation gate:** Allocation changes must preserve inventory
invariants, and the explanation endpoint must expose the stored decision
and relevant rejection reasons.

## Workstream 9 --- Crash Recovery and Adversarial Validation

**Objective:** Validate the system under failures that interrupt
checkout between transaction boundaries.

Scope:

-   Test-only crash injection at four checkout stages:
    -   After Tx1.
    -   During payment execution.
    -   After Tx2.
    -   Before Tx3 commits.
-   Replica termination using SIGKILL.
-   Recovery through the surviving replica.
-   PostgreSQL restart testing.
-   Adversarial review of transaction ordering, idempotency, payment and
    stock-release paths.

**Validation gate:** Recovery must preserve order uniqueness, payment
correctness, inventory conservation and completed idempotency state.

## Workstream 10 --- Performance Validation and Submission Packaging

**Objective:** Turn the implementation into a reproducible,
independently verifiable submission.

Scope:

-   Configurable load runner.
-   5,000-case checkout workload.
-   500 idempotency replay checks.
-   Replica-kill workload.
-   Six-minute recovery and drain period.
-   Six-invariant verification.
-   Greedy allocation benchmark.
-   Automated `harness/run_all.sh`.
-   README and engineering documentation.

**Validation gate:** Run the workflow twice in fresh isolated Compose
projects, preserve the results, and ensure the README reports only
observed measurements.

## Development Methodology

The workstreams followed a progressive validation approach:

1.  **Define:** Establish the objective, constraints and failure
    scenarios.
2.  **Implement:** Build the functionality belonging to the current
    workstream.
3.  **Challenge:** Introduce concurrency, failures, randomized inputs or
    adversarial scenarios.
4.  **Verify:** Use automated tests, database invariants and recorded
    workload results.
5.  **Stabilize:** Fix demonstrated root causes before moving to
    dependent functionality.

The workstreams were sequential rather than independent modules
developed in isolation. Later stages built on guarantees established by
earlier stages. Checkout correctness depended on reservation
correctness, and payment reconciliation depended on durable saga and
idempotency state.

# 3. Architecture and Important Design Decisions

## 3.1 PostgreSQL as the consistency boundary

Inventory mutations are coordinated through PostgreSQL transactions
rather than application-level locks.

The inventory conservation invariant is:

`sold + reserved + available = initial_sellable`

Safety stock is excluded from the sellable quantity.

Inventory rows are locked in deterministic `(sku_id, node_id)` order
using `SELECT ... FOR NO KEY UPDATE`.

The lock order for inventory-mutating and checkout-related transactions
(including reservations, checkout, finalization, compensation, expiry
sweeping and reconciliation) is:

1.  `idempotency_keys`.
2.  `reservations`.
3.  `orders` / `sagas`.
4.  `inventory_balances` in sorted `(sku_id, node_id)` order.

Read-only endpoints and mock-payment transactions do not acquire locks
in this sequence.

This avoids relying on implicit database update ordering and reduces
deadlock risk.

## 3.2 Payment calls outside database transactions

A payment provider request can take time or become uncertain.

Holding a database transaction or connection throughout an external HTTP
call would unnecessarily increase database contention.

The checkout workflow therefore separates database work into
transactions:

-   **Tx1:** Create the checkout state.
-   **Payment HTTP call:** Execute outside the database transaction.
-   **Tx2:** Record the payment outcome.
-   **Tx3:** Finalize inventory allocation.

## 3.3 Saga recovery

The checkout saga tracks the state of payment and order finalization.

A `lease_version` is used to fence stale workers. When a reconciler
claims an expired saga, it increments the version. A worker holding an
older version cannot subsequently overwrite newer state.

The mock provider also maintains a persistent payment ledger and
supports idempotent charge and void operations.

# 4. Engineering Challenges and Bugs Discovered

This section records important debugging episodes from the development
process.

## 4.1 Allocator pruning bug

**Problem**

The branch-and-bound allocator was intended to optimize shipment count
first and total distance second.

During independent brute-force testing, a pruning condition incorrectly
used the greedy solution's shipment count and distance in a way that
could eliminate a better solution.

The allocator could therefore discard a valid two-shipment solution
because a three-shipment greedy incumbent had a shorter distance.

**Investigation**

An independent brute-force oracle was used to compare the allocator's
result against the optimal result.

The randomized tests covered:

-   Up to 10 nodes.
-   Up to 4 SKUs.
-   Quantities up to 3.
-   Split quantities.
-   Shipment-count and distance comparisons.

**Resolution**

The invalid pruning bound was corrected. The oracle tests were retained
to prevent regression.

**Verification**

The allocator matched the brute-force oracle across 2,000 randomized
small instances.

A 205-node benchmark was also performed:

  Metric          Result
  ---------- -----------
  p50           9.209 ms
  p95          18.624 ms
  p99          44.433 ms
  Cap hits         1/100

This episode demonstrated why optimization pruning conditions must be
validated against an independent correctness oracle.

## 4.2 Payment void tombstone bug

**Problem**

An adversarial review identified a provider-side issue.

When a void request was made for a payment key that had never been
charged, the provider created a tombstone with `amount_cents=0`.

A subsequent late charge using the original amount was rejected with
HTTP 422 because the amount did not match the tombstone.

**Reproduction**

A regression test was added:

`test_void_tombstone_for_unseen_key_returns_void_for_late_charge`

Before the fix, the test failed:

`assert 422 == 200`

**Root cause**

The provider checked the amount mismatch before handling the special
VOID tombstone state.

**Resolution**

The provider now recognizes an unseen-key VOID tombstone with the zero
sentinel amount, preserves the void outcome, and returns:

`200 {"key": key, "status": "VOID"}`

Subsequent requests with a different amount still receive 422.

**Verification**

-   At the time of this fix, the reported full suite was 65 passed, 5 skipped.
-   The four deterministic checkout fault-point tests were skipped in both later complete validation runs because `CHECKOUT_TEST_FAULT_POINT` was unset. They are separate from the live replica-termination workload.
-   Run 2's isolated worker stage executed 15 tests in 2.18 s.
-   All six drained invariants passed in the reported focused validation.

The fix was committed as:

`fix: preserve payment amount in void tombstones`

Commit: `a381c5decf96bfe63616b931b197dc8947f265a3`

## 4.3 PostgreSQL restart and stale connection pool failure

**Problem**

A second adversarial review found that the application request pool
could retain connections that had become invalid after PostgreSQL
restarted or terminated its backend connections.

The request pool did not have the connection health check configured,
unlike the dedicated health pool.

**Reproduction**

A regression test was added:

`test_request_pool_recovers_after_stale_connections_are_dropped`

The test warmed the request pools of two application instances,
terminated PostgreSQL backend connections, and then issued new inventory
requests.

Before the fix, requests failed with:

`psycopg.errors.AdminShutdown`

A live PostgreSQL restart experiment also produced repeated HTTP 500
responses and `ReadError`.

**Resolution**

Added:

`check=AsyncConnectionPool.check_connection`

to the request pool configuration.

**Verification**

-   Full suite: 66 passed, 5 skipped.
-   Both application replicas recovered after PostgreSQL restart.
-   Four subsequent requests returned HTTP 201.
-   After allowing active reservations to expire, all six drained
    invariants passed.

The fix was committed as:

`fix: recover request pool after postgres restart`

Commit: `9f1bef488b021ac331b171b0322d5a0ee594477a`

## 4.4 Gateway 502 responses during replica termination

**Problem**

During the first replica-kill load experiment, terminating an
application replica produced many HAProxy 502 responses.

The load runner did not initially retry gateway failures, leaving
unfinished sagas and idempotency records.

**Investigation**

The failed run showed:

-   1,829 gateway 502 responses.
-   198 reserved units.
-   97 unfinished sagas.
-   75 IN_PROGRESS idempotency keys after the initial drain check.

This showed that a transport failure could prevent the client from
receiving the result even though the original request might already have
made progress.

**Resolution**

The load runner was updated to retry gateway responses using the
original idempotency key and original request body.

The reconciler's SKIP LOCKED behavior was also adjusted to avoid
head-of-line blocking.

**Verification**

Subsequent replica-kill experiments completed with zero final workload
errors and successful drained invariant checks.

The gateway retries remained measurable and are documented as a
performance limitation rather than hidden.

## 4.5 Background worker interference in integration tests

**Problem**

The expiry sweeper and payment reconciler run continuously on both
application replicas.

Some integration tests also invoke these worker functions directly.

This created a race: a background worker could claim a seeded row before
the test's own worker invocation.

**Resolution**

The validation workflow isolates the relevant test execution by stopping
application replicas and refreshing the mock-payment service when
necessary.

This avoids weakening the production worker implementation merely to
make tests pass.

**Remaining limitation**

The test execution is not yet completely self-contained while both live
application background loops are active.

A more deterministic test fixture or test-only worker gating is a future
improvement.

# 5. Allocator Evaluation

The allocator uses bounded branch-and-bound search with:

-   Haversine distance converted to integer metres.
-   Greedy max-cover seeding.
-   Branch-and-bound pruning.
-   Deterministic tie-breaking.
-   A bounded search budget.
-   An allocation trace containing chosen and rejected nodes.

The optimization objective prioritizes fewer shipments before shorter
total distance.

## Greedy baseline comparison

A fixed-seed benchmark of 200 carts was performed using identical
inventory for both strategies.

Both strategies accepted 194 carts.

  Metric                  Greedy nearest-node   Optimized allocator
  --------------------- --------------------- ---------------------
  Accepted carts                          194                   194
  Split shipment rate                  98.45%                72.68%
  Mean shipments                        1.985                 1.727
  Mean distance                 4,673,427.7 m         4,118,393.0 m

The optimized allocator achieved:

-   25.77 percentage-point reduction in split-shipment rate.
-   Approximately 26.2% relative reduction in split-shipment rate.
-   Approximately 11.9% reduction in mean total distance.

The allocation explanation API was also implemented to expose solver
status, candidates, expansions, solve time, greedy versus chosen
shipment counts, rejection reasons, and fallback to existing holds.

# 6. Adversarial Testing and Correctness

An adversarial review was performed to look for automatic-fail
conditions, particularly overselling and payment ledger inconsistencies.

The review examined:

-   Transaction lock ordering.
-   Expiry handling.
-   Database connections held across HTTP calls.
-   Saga lease-version checks.
-   Stock release conditions.
-   Payment idempotency.
-   PostgreSQL restart behavior.
-   Tests that might pass even if a protection were removed.

The subsequent investigations produced the payment tombstone and
request-pool fixes described above.

Additional experiments tested:

-   20 concurrent requests with the same payment key: one charge.
-   Different payment amount with the same key: HTTP 422.
-   Provider restart with persistent charge replay.
-   Timeout after provider commit: PAYMENT_UNKNOWN followed by
    reconciliation.
-   Stale worker losing its lease after charge.
-   Stale worker attempting to release stock after a charge.
-   PostgreSQL restart during different checkout transaction stages.

The distinction between a test passing and a property being proven was
important throughout this process.

# 7. Crash Recovery and Replica-Kill Experiments

Four test-only crash points were implemented using `os._exit(137)`:

1.  `after_tx1`
2.  `during_payment_call`
3.  `after_tx2`
4.  `inside_tx3_before_commit`

**Important test-status distinction:** the four deterministic fault-point tests were skipped in both complete `harness/run_all.sh` validation runs because `CHECKOUT_TEST_FAULT_POINT` was unset. They must not be represented as tests that passed in those runs. The live replica-termination workload is a separate experiment and provides the recorded crash-recovery evidence described below.

Live chaos tests also terminated each application replica independently
during a 5,000-case workload.

## App-1 termination experiment

  Metric                                             Result
  -------------------------- ------------------------------
  Workload cases                                      5,000
  Recorded HTTP requests                              5,420
  Replica killed                                      app-1
  Kill point                   After 108 recorded responses
  Gateway retries                                     2,136
  Final errors                                            0
  Replay mismatches                                       0
  New orders during replay                                0
  Deadlocks                                               0
  Pool timeouts                                           0
  p95 latency                                       147.5 s
  p99 latency                                       149.5 s

After the six-minute drain, all six invariants passed.

## App-2 termination experiment

  Metric                                  Result
  ------------------------ ---------------------
  Workload cases                           5,000
  Recorded HTTP requests                   5,419
  Replica killed                           app-2
  Kill point                 After 101 responses
  Gateway retries                          1,458
  Final errors                                 0
  Replay mismatches                            0
  Duplicate orders                             0
  p95 latency                            128.9 s
  p99 latency                            130.7 s

The experiment included 500 idempotency replay checks.

After the six-minute drain:

-   All six invariants passed.
-   Reserved inventory was zero.
-   No unfinished sagas remained.
-   No IN_PROGRESS idempotency keys remained.
-   The terminated application replica restarted healthy.

The app-1 experiment is the replica-kill stage in the two complete
README validation runs. The app-2 termination experiment is an additional
experiment, not one of those two `harness/run_all.sh` runs. These
experiments provide evidence of recovery under replica termination. They
do not establish resilience to every possible network partition or
infrastructure failure.

# 8. Reproducible 5,000-Case Validation

The full validation workflow was packaged into:

`harness/run_all.sh`

It was executed twice in fresh isolated Docker Compose projects.

Both runs used:

-   205 fulfilment nodes.
-   50 SKUs.
-   10,250 inventory rows.
-   1,200 initial sellable units.
-   5,000 workload cases.
-   500 replay checks.
-   A six-minute drain period.
-   A replica-kill experiment targeting app-1.

## Validation comparison

  Metric                          Run 1      Run 2
  -------------------------- ---------- ----------
  Recorded HTTP requests          5,462      5,464
  HTTP 201                        1,051      1,034
  HTTP 202                           31         37
  HTTP 402                           79         99
  HTTP 409                        4,301      4,294
  Final workload errors               0          0
  Gateway 502 retries             2,054      1,987
  Replay checks                     500        500
  Replay mismatches                   0          0
  New orders during replay            0          0
  Drain period                    360 s      360 s
  Drained invariants           6/6 PASS   6/6 PASS

### Test execution details

Run 1:

`66 passed, 5 skipped in 7.53s`

Run 2:

`52 passed, 4 skipped in 6.38s`

followed by:

`15 passed in 2.18s`

in an isolated worker test execution.

The two runs used different test execution sequences because background
workers could interfere with direct reconciler and sweeper tests. Run 1
ran the suite as one pass while both replicas were running: 66 passed,
5 skipped. Run 2 split the tests: 52 passed, 4 skipped with replicas up,
then 15 worker tests passed in 2.18 s with the replicas stopped. The four
skipped tests in Run 2 were the deterministic checkout fault-point tests;
these were also skipped in Run 1. The separate worker stage included a
reconciler test that had skipped in Run 1.

## Important concurrency qualification

The load runner was invoked with:

`--concurrency 5000 --max-connections 5000`

This establishes configured client concurrency and connection capacity.

It does not independently measure 5,000 simultaneously active
server-side HTTP requests.

# 9. Performance Limitations

The preserved Run 1 and Run 2 artifacts contain per-request records in `load-results.jsonl`, but their `load_runner.txt` files did not capture the container stdout summary: the original harness used `docker compose run --rm -d` and removed the container before collecting its logs. The harness was subsequently updated to retain the container until after `docker logs` is captured. This is an artifact-capture limitation, not evidence that the per-request JSONL data was lost.

The preserved Run 1 and Run 2 artifacts contain per-request records in
`load-results.jsonl`, but their `load_runner.txt` files did not capture
the container stdout summary: the original harness used
`docker compose run --rm -d` and removed the container before collecting
its logs. The harness was subsequently updated to retain the container
until after `docker logs` is captured. This is an artifact-capture
limitation, not evidence that the per-request JSONL data was lost.

The load tests revealed an important weakness.

## Full validation latency

  Metric                       Run 1      Run 2
  ----------------------- ---------- ----------
  p50                        87.59 s    90.80 s
  p90                       124.81 s   126.52 s
  p95                       126.48 s   127.82 s
  p99                       128.22 s   129.03 s
  Gateway 502 retries          2,054      1,987
  Final workload errors            0          0

The system recovered successfully, but tail latency was high.

The limited database connection pools and replica termination are
plausible contributors to the observed queuing and retries. Pool wait
time and lock contention were not independently profiled in these runs,
so these should be treated as hypotheses rather than established root
causes.

This is an important distinction:

-   Correctness and recovery were demonstrated by the final results and
    invariant checks.
-   Good throughput and low latency were not demonstrated.

The next optimization should be based on profiling database pool wait
time, lock contention, request queuing, and reconciliation delay.

# 10. Invariant Verification

The invariant checker validates six important properties.

After the drained checks in both complete validation runs:

  -----------------------------------------------------------------------
  Invariant                           Result
  ----------------------------------- -----------------------------------
  Inventory conservation              PASS --- 0 invalid inventory rows

  Safety stock                        PASS --- 0 safety-stock breaches

  Holds and balances                  PASS --- 0 mismatches

  Sold stock and allocations          PASS --- 0 mismatches

  Drained workflow state              PASS --- reserved=0,
                                      unfinished_sagas=0,
                                      in_progress_keys=0

  Order and provider ledger           PASS --- 0 mismatches
  -----------------------------------------------------------------------

These checks are particularly important because successful HTTP
responses alone cannot establish inventory correctness.

# 11. Engineering Trade-offs

## Why PostgreSQL instead of Redis or Kafka?

The primary challenge was maintaining transactional consistency across
inventory, reservations, orders, and payment state.

PostgreSQL already provided transactions, row-level locks, constraints,
and durable state.

Introducing Redis or Kafka would have added infrastructure and
consistency concerns without being necessary for the core assignment
requirements.

## Why hold inventory during unknown payment outcomes?

A timeout does not establish that a payment failed.

The provider may have charged successfully even if the application never
received the response.

Releasing inventory immediately could therefore result in a paid order
without reserved stock.

The implementation retains the hold until the payment outcome is
resolved or a definitive void is confirmed.

## Why bounded branch-and-bound?

Exact allocation can become expensive as the number of nodes and SKUs
increases.

A bounded search budget provides a predictable computational limit while
retaining an incumbent solution.

If reallocation cannot safely complete under contention, the existing
holds are retained rather than risking a paid order without inventory.

# 12. Implementation Scope and Remaining Limitations

## Implemented

-   Two-replica application architecture.
-   Inventory reservations and five-minute expiry.
-   Idempotency and exact response replay.
-   Checkout saga and payment compensation.
-   Unknown-payment reconciliation.
-   Persistent mock provider ledger and void tombstones.
-   Bounded fulfilment allocator.
-   Atomic post-payment allocation hold swap.
-   Allocation explanation API.
-   Test-only crash injection.
-   Replica-kill recovery experiments.
-   PostgreSQL restart recovery.
-   Six-invariant checker.
-   Reproducible Docker validation workflow.

## Not implemented

-   Hot-SKU sharding.
-   Sharded inventory counters.
-   Measured throughput improvement from sharding.

## Other limitations

1.  Tail latency under the 5,000-request burst remains high.
2.  Gateway retries during replica termination remain substantial.
3.  Test-worker isolation can be improved.
4.  The environment is a single-host Docker Desktop setup.
5.  Cross-host network partitions and clock skew have not been
    validated.
6.  Configured client concurrency should not be presented as measured
    peak server concurrency.

# 13. Lessons Learned

### Correctness must be tested independently

The allocator's brute-force comparison exposed a pruning bug that
ordinary worked examples did not reveal.

### Database locking requires explicit reasoning

A consistent lock order is not merely a coding convention. It is part of
the correctness and deadlock-avoidance strategy.

### A timeout is not necessarily a failure

Distributed workflows must account for operations that succeeded
remotely but whose responses were lost.

### Recovery requires durable state

The payment provider ledger, saga state, idempotency records, and
lease-version fencing allow the system to recover without depending on
the original application process.

### Invariants are more valuable than successful responses alone

A workload can finish without visible HTTP errors while leaving
incorrect inventory state behind. Drained invariant checks provide a
stronger correctness signal.

### Performance and correctness are separate dimensions

The system recovered correctly in the reported chaos tests, but the
latency results show that further performance work is necessary.

------------------------------------------------------------------------

## Final Reflection

The most challenging part of this project was handling interactions
between concurrency, payment uncertainty, inventory allocation, and
process failure.

Several important issues were discovered only after deliberately
challenging the implementation through randomized testing, adversarial
review, database restart experiments, and replica termination.

The project evolved through those failures rather than simply following
the initial architecture.

The strongest outcome is not just the implementation of reservation and
checkout APIs, but the development of a system with explicit consistency
rules, durable recovery state, independent correctness checks, and
measured evidence of its behavior.

The remaining performance limitations and unimplemented sharding work
are acknowledged rather than presented as completed features.
