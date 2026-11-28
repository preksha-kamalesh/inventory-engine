import asyncio
import json
import os
import uuid
from dataclasses import dataclass
from typing import Any

import httpx
import psycopg
import pytest

from harness.invariant_checker import check_invariants
from app.config import load_settings
from app.workers import reconciler
from app.workers.reconciler import reconcile_due_sagas_once


def _database_url() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://inventory:inventory@localhost:5432/inventory",
    )


def _payment_url() -> str:
    return os.environ.get("PAYMENT_URL", "http://localhost:8001")


@dataclass(frozen=True)
class SagaFixture:
    sku: str
    order_id: uuid.UUID
    reservation_id: uuid.UUID
    key: str
    provider_key: str
    initial_response_body: str


async def _set_payment_mode(mode: str) -> None:
    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        response = await client.post("/admin/config", json={"mode": mode})
    assert response.status_code == 200


async def _seed_unknown_saga(
    provider_outcome: str,
    *,
    idempotency_status: str = "COMPLETED",
) -> SagaFixture:
    order_id = uuid.uuid4()
    reservation_id = uuid.uuid4()
    sku = f"reconciler-{uuid.uuid4()}"
    key = f"reconciler-checkout-{uuid.uuid4()}"
    provider_key = f"pay:{order_id}"
    initial_response_body = json.dumps(
        {
            "order_id": str(order_id),
            "reservation_id": str(reservation_id),
            "status": "PAYMENT_UNKNOWN",
        },
        separators=(",", ":"),
    )

    await _set_payment_mode(provider_outcome)
    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        response = await client.post(
            "/charges",
            headers={"Idempotency-Key": provider_key},
            json={"amount_cents": 100},
        )
    expected_status = 402 if provider_outcome == "decline" else 504
    assert response.status_code == expected_status
    await _set_payment_mode("default")

    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO sku_prices (sku_id, price_cents) VALUES (%s, 100)",
                (sku,),
            )
            await conn.execute(
                "INSERT INTO inventory_balances "
                "(sku_id, node_id, physical_initial, available, reserved) "
                "VALUES (%s, 'W1', 1, 0, 1)",
                (sku,),
            )
            await conn.execute(
                "INSERT INTO reservations "
                "(id, customer_id, status, expires_at) "
                "VALUES (%s, 'reconciler-test', 'CHECKOUT_LOCKED', "
                "clock_timestamp() - interval '1 minute')",
                (reservation_id,),
            )
            await conn.execute(
                "INSERT INTO reservation_holds "
                "(reservation_id, sku_id, node_id, quantity) "
                "VALUES (%s, %s, 'W1', 1)",
                (reservation_id, sku),
            )
            await conn.execute(
                "INSERT INTO orders (id, reservation_id, customer_id, status) "
                "VALUES (%s, %s, 'reconciler-test', 'PAYMENT_UNKNOWN')",
                (order_id, reservation_id),
            )
            await conn.execute(
                "INSERT INTO order_lines (order_id, sku_id, quantity) "
                "VALUES (%s, %s, 1)",
                (order_id, sku),
            )
            await conn.execute(
                "INSERT INTO payments "
                "(order_id, provider_key, amount_cents, status) "
                "VALUES (%s, %s, 100, 'TIMEOUT')",
                (order_id, provider_key),
            )
            await conn.execute(
                "INSERT INTO sagas "
                "(order_id, state, lease_version, next_retry_at, attempts) "
                "VALUES (%s, 'PAYMENT_UNKNOWN', 1, "
                "clock_timestamp() - interval '1 second', 1)",
                (order_id,),
            )
            response_code = 202 if idempotency_status == "COMPLETED" else None
            response_body = (
                initial_response_body if idempotency_status == "COMPLETED" else None
            )
            await conn.execute(
                "INSERT INTO idempotency_keys "
                "(scope, key, request_hash, status, resource_id, "
                "response_code, response_body) "
                "VALUES ('checkout', %s, 'reconciler-test', %s, %s, %s, %s)",
                (
                    key,
                    idempotency_status,
                    order_id,
                    response_code,
                    response_body,
                ),
            )

    return SagaFixture(
        sku,
        order_id,
        reservation_id,
        key,
        provider_key,
        initial_response_body,
    )


async def _state(fixture: SagaFixture) -> dict[str, Any]:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        row = await (
            await conn.execute(
                """
                SELECT o.status, r.status, p.status, s.state,
                       b.available, b.reserved, b.sold,
                       ik.status, ik.response_code, ik.response_body,
                       s.lease_version, s.lease_owner,
                       (SELECT count(*) FROM allocations a
                        WHERE a.order_id = o.id)
                FROM orders o
                JOIN reservations r ON r.id = o.reservation_id
                JOIN payments p ON p.order_id = o.id
                JOIN sagas s ON s.order_id = o.id
                JOIN inventory_balances b ON b.sku_id = %s AND b.node_id = 'W1'
                JOIN idempotency_keys ik
                  ON ik.scope = 'checkout' AND ik.resource_id = o.id
                WHERE o.id = %s
                """,
                (fixture.sku, fixture.order_id),
            )
        ).fetchone()
    assert row is not None
    return {
        "order": row[0],
        "reservation": row[1],
        "payment": row[2],
        "saga": row[3],
        "available": row[4],
        "reserved": row[5],
        "sold": row[6],
        "key_status": row[7],
        "response_code": row[8],
        "response_body": row[9],
        "lease_version": row[10],
        "lease_owner": row[11],
        "allocations": row[12],
    }


async def _assert_invariants(fixtures: list[SagaFixture]) -> None:
    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        response = await client.get("/admin/ledger")
    assert response.status_code == 200
    with psycopg.connect(_database_url()) as conn:
        results = check_invariants(
            conn,
            response.json(),
            drained=True,
            payment_order_ids=[fixture.order_id for fixture in fixtures],
        )
    assert all(result.passed for result in results), results


async def _require_compose_replicas_stopped() -> None:
    for variable in ("APP_1_URL", "APP_2_URL"):
        base_url = os.environ.get(variable)
        if not base_url:
            continue
        async with httpx.AsyncClient(base_url=base_url, timeout=1) as client:
            try:
                response = await client.get("/healthz")
            except httpx.RequestError:
                continue
        if response.status_code == 200:
            pytest.skip(
                "stop both Compose app replicas to isolate this reconciler claim test"
            )


async def _set_due(fixture: SagaFixture) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        await conn.execute(
            "UPDATE sagas SET next_retry_at = clock_timestamp() - interval '1 second' "
            "WHERE order_id = %s",
            (fixture.order_id,),
        )


async def _set_attempts(fixture: SagaFixture, attempts: int) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        await conn.execute(
            "UPDATE sagas SET attempts = %s WHERE order_id = %s",
            (attempts, fixture.order_id),
        )


async def _set_expired_charging_state(fixture: SagaFixture) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "UPDATE orders SET status = 'PENDING' WHERE id = %s",
                (fixture.order_id,),
            )
            await conn.execute(
                "UPDATE payments SET status = 'PENDING' WHERE order_id = %s",
                (fixture.order_id,),
            )
            await conn.execute(
                """
                UPDATE sagas
                SET state = 'CHARGING', lease_owner = 'dead-replica',
                    lease_until = clock_timestamp() - interval '1 second',
                    next_retry_at = NULL, attempts = 0
                WHERE order_id = %s
                """,
                (fixture.order_id,),
            )
            await conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'IN_PROGRESS', response_code = NULL,
                    response_body = NULL
                WHERE scope = 'checkout' AND key = %s
                """,
                (fixture.key,),
            )


async def _set_payment_succeeded_state(fixture: SagaFixture) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "UPDATE payments SET status = 'CHARGED' WHERE order_id = %s",
                (fixture.order_id,),
            )
            await conn.execute(
                """
                UPDATE sagas
                SET state = 'PAYMENT_SUCCEEDED', lease_owner = 'dead-replica',
                    lease_until = clock_timestamp() - interval '1 second',
                    next_retry_at = NULL
                WHERE order_id = %s
                """,
                (fixture.order_id,),
            )


async def _retry_in_seconds(fixture: SagaFixture) -> float:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        row = await (
            await conn.execute(
                "SELECT extract(epoch FROM (next_retry_at - clock_timestamp())) "
                "FROM sagas WHERE order_id = %s",
                (fixture.order_id,),
            )
        ).fetchone()
    assert row is not None
    return row[0]


async def _cleanup(fixture: SagaFixture) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope = 'checkout' AND key = %s",
                (fixture.key,),
            )
            await conn.execute(
                "DELETE FROM mock_payment.charges WHERE provider_key = %s",
                (fixture.provider_key,),
            )
            await conn.execute(
                "DELETE FROM allocation_explanations WHERE order_id = %s",
                (fixture.order_id,),
            )
            await conn.execute(
                "DELETE FROM allocations WHERE order_id = %s",
                (fixture.order_id,),
            )
            await conn.execute("DELETE FROM sagas WHERE order_id = %s", (fixture.order_id,))
            await conn.execute("DELETE FROM payments WHERE order_id = %s", (fixture.order_id,))
            await conn.execute("DELETE FROM order_lines WHERE order_id = %s", (fixture.order_id,))
            await conn.execute("DELETE FROM orders WHERE id = %s", (fixture.order_id,))
            await conn.execute(
                "DELETE FROM reservation_holds WHERE reservation_id = %s",
                (fixture.reservation_id,),
            )
            await conn.execute(
                "DELETE FROM reservations WHERE id = %s",
                (fixture.reservation_id,),
            )
            await conn.execute(
                "DELETE FROM inventory_balances WHERE sku_id = %s",
                (fixture.sku,),
            )
            await conn.execute("DELETE FROM sku_prices WHERE sku_id = %s", (fixture.sku,))


@pytest.mark.asyncio
async def test_timeout_charged_is_confirmed_and_stored_202_is_unchanged() -> None:
    fixture = await _seed_unknown_saga("timeout_charged")
    try:
        assert await reconcile_due_sagas_once(load_settings()) >= 1
        state = await _state(fixture)
        assert state["order"] == "CONFIRMED"
        assert state["reservation"] == "CONFIRMED"
        assert state["payment"] == "CHARGED"
        assert state["saga"] == "COMPLETED"
        assert (state["available"], state["reserved"], state["sold"]) == (0, 0, 1)
        assert state["allocations"] == 1
        assert state["response_code"] == 202
        assert state["response_body"] == fixture.initial_response_body
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_timeout_not_charged_is_failed_released_and_completes_key() -> None:
    fixture = await _seed_unknown_saga(
        "timeout_not_charged",
        idempotency_status="IN_PROGRESS",
    )
    try:
        assert await reconcile_due_sagas_once(load_settings()) >= 1
        state = await _state(fixture)
        assert state["order"] == "PAYMENT_FAILED"
        assert state["reservation"] == "RELEASED"
        assert state["payment"] == "VOID"
        assert state["saga"] == "FAILED"
        assert (state["available"], state["reserved"], state["sold"]) == (1, 0, 0)
        assert state["key_status"] == "COMPLETED"
        assert state["response_code"] == 402
        assert json.loads(state["response_body"])["status"] == "PAYMENT_FAILED"
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_provider_decline_releases_an_unknown_payment() -> None:
    fixture = await _seed_unknown_saga("decline")
    try:
        assert await reconcile_due_sagas_once(load_settings()) >= 1
        state = await _state(fixture)
        assert state["order"] == "PAYMENT_DECLINED"
        assert state["reservation"] == "RELEASED"
        assert state["payment"] == "DECLINED"
        assert state["saga"] == "FAILED"
        assert (state["available"], state["reserved"], state["sold"]) == (1, 0, 0)
        assert state["response_code"] == 202
        assert state["response_body"] == fixture.initial_response_body
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_expired_charging_saga_completes_in_progress_key() -> None:
    fixture = await _seed_unknown_saga("timeout_charged")
    try:
        await _set_expired_charging_state(fixture)
        assert await reconcile_due_sagas_once(load_settings()) >= 1
        state = await _state(fixture)
        assert state["order"] == "CONFIRMED"
        assert state["payment"] == "CHARGED"
        assert state["saga"] == "COMPLETED"
        assert (state["available"], state["reserved"], state["sold"]) == (0, 0, 1)
        assert state["key_status"] == "COMPLETED"
        assert state["response_code"] == 201
        assert json.loads(state["response_body"])["status"] == "CONFIRMED"
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_expired_payment_succeeded_saga_finishes_allocation() -> None:
    fixture = await _seed_unknown_saga("timeout_charged")
    try:
        await _set_payment_succeeded_state(fixture)
        assert await reconcile_due_sagas_once(load_settings()) >= 1
        state = await _state(fixture)
        assert state["order"] == "CONFIRMED"
        assert state["payment"] == "CHARGED"
        assert state["saga"] == "COMPLETED"
        assert (state["available"], state["reserved"], state["sold"]) == (0, 0, 1)
        assert state["response_code"] == 202
        assert state["response_body"] == fixture.initial_response_body
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_void_tombstone_rejects_late_charge_after_not_found() -> None:
    fixture = await _seed_unknown_saga("timeout_not_charged")
    try:
        assert await reconcile_due_sagas_once(load_settings()) >= 1
        async with httpx.AsyncClient(base_url=_payment_url()) as client:
            late_charge = await client.post(
                "/charges",
                headers={"Idempotency-Key": fixture.provider_key},
                json={"amount_cents": 100},
            )
            status = await client.get(f"/charges/{fixture.provider_key}")
            ledger = await client.get("/admin/ledger")
        assert late_charge.status_code == 200
        assert late_charge.json()["status"] == "VOID"
        assert status.json()["status"] == "VOID"
        assert fixture.provider_key not in {
            entry["key"] for entry in ledger.json()["charges"]
        }
        state = await _state(fixture)
        assert state["order"] == "PAYMENT_FAILED"
        assert state["reserved"] == 0
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_void_already_charged_continues_to_confirmation() -> None:
    fixture = await _seed_unknown_saga("timeout_charged")

    def provider_response(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(
                200,
                json={"key": fixture.provider_key, "status": "NOT_FOUND"},
                request=request,
            )
        return httpx.Response(
            409,
            json={"key": fixture.provider_key, "status": "ALREADY_CHARGED"},
            request=request,
        )

    try:
        async with httpx.AsyncClient(
            base_url=_payment_url(),
            transport=httpx.MockTransport(provider_response),
        ) as client:
            assert await reconcile_due_sagas_once(load_settings(), client) >= 1
        state = await _state(fixture)
        assert state["order"] == "CONFIRMED"
        assert state["payment"] == "CHARGED"
        assert state["saga"] == "COMPLETED"
        assert state["sold"] == 1
        assert state["allocations"] == 1
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_provider_unreachable_keeps_hold_then_resolves() -> None:
    fixture = await _seed_unknown_saga("timeout_not_charged")
    await _set_attempts(fixture, 100)

    def unreachable(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"detail": "unavailable"}, request=request)

    try:
        async with httpx.AsyncClient(
            base_url=_payment_url(),
            transport=httpx.MockTransport(unreachable),
        ) as client:
            assert await reconcile_due_sagas_once(load_settings(), client) >= 1
        held = await _state(fixture)
        assert held["order"] == "PAYMENT_UNKNOWN"
        assert held["reservation"] == "CHECKOUT_LOCKED"
        assert held["reserved"] == 1
        assert held["saga"] == "PAYMENT_UNKNOWN"
        assert held["lease_owner"] is None
        assert 7.5 <= await _retry_in_seconds(fixture) <= 15.0

        await _set_due(fixture)
        assert await reconcile_due_sagas_once(load_settings()) >= 1
        resolved = await _state(fixture)
        assert resolved["order"] == "PAYMENT_FAILED"
        assert resolved["reservation"] == "RELEASED"
        assert resolved["reserved"] == 0
        assert resolved["available"] == 1
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_stale_worker_cannot_write_after_a_newer_lease_claim() -> None:
    fixture = await _seed_unknown_saga("timeout_charged")
    entered = asyncio.Event()
    resume = asyncio.Event()

    class PausedTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(
            self,
            request: httpx.Request,
        ) -> httpx.Response:
            entered.set()
            await resume.wait()
            return httpx.Response(
                200,
                json={"key": fixture.provider_key, "status": "CHARGED"},
                request=request,
            )

    try:
        async with httpx.AsyncClient(
            base_url=_payment_url(),
            transport=PausedTransport(),
        ) as stale_client:
            stale = asyncio.create_task(
                reconcile_due_sagas_once(load_settings(), stale_client)
            )
            await asyncio.wait_for(entered.wait(), timeout=5)
            async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
                await conn.execute(
                    "UPDATE sagas SET lease_until = clock_timestamp() - interval '1 second' "
                    "WHERE order_id = %s",
                    (fixture.order_id,),
                )
            assert await reconcile_due_sagas_once(load_settings()) >= 1
            after_new_owner = await _state(fixture)
            assert after_new_owner["order"] == "CONFIRMED"
            assert after_new_owner["allocations"] == 1
            resume.set()
            await stale

        after_stale = await _state(fixture)
        assert after_stale == after_new_owner
        assert (after_stale["available"], after_stale["reserved"], after_stale["sold"]) == (
            0,
            0,
            1,
        )
    finally:
        resume.set()
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_two_reconcilers_finalize_a_saga_only_once() -> None:
    fixture = await _seed_unknown_saga("timeout_charged")
    try:
        processed = await asyncio.gather(
            reconcile_due_sagas_once(load_settings()),
            reconcile_due_sagas_once(load_settings()),
        )
        assert sum(processed) == 1
        state = await _state(fixture)
        assert state["order"] == "CONFIRMED"
        assert state["saga"] == "COMPLETED"
        assert (state["available"], state["reserved"], state["sold"]) == (0, 0, 1)
        assert state["allocations"] == 1
    finally:
        await _set_payment_mode("default")
        await _cleanup(fixture)


@pytest.mark.asyncio
async def test_reconciler_skips_locked_candidate_to_claim_next_due_saga() -> None:
    await _require_compose_replicas_stopped()
    first = await _seed_unknown_saga("timeout_charged")
    second = await _seed_unknown_saga("timeout_charged")
    fixtures = [first, second]

    try:
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            async with conn.transaction():
                await conn.execute(
                    "UPDATE sagas SET next_retry_at = clock_timestamp() - interval '2 seconds' "
                    "WHERE order_id = %s",
                    (first.order_id,),
                )
                await conn.execute(
                    "UPDATE sagas SET next_retry_at = clock_timestamp() - interval '1 second' "
                    "WHERE order_id = %s",
                    (second.order_id,),
                )

        async with await psycopg.AsyncConnection.connect(_database_url()) as locker:
            async with locker.transaction():
                await locker.execute(
                    "SELECT key FROM idempotency_keys "
                    "WHERE scope = 'checkout' AND key = %s FOR UPDATE",
                    (first.key,),
                )
                assert await reconcile_due_sagas_once(
                    load_settings(),
                    batch_size=1,
                ) == 1
                assert (await _state(second))["order"] == "CONFIRMED"

        assert (await _state(first))["order"] == "PAYMENT_UNKNOWN"
        assert await reconcile_due_sagas_once(load_settings(), batch_size=1) == 1
        assert (await _state(first))["order"] == "CONFIRMED"
        await _assert_invariants(fixtures)
    finally:
        await _set_payment_mode("default")
        for fixture in fixtures:
            await _cleanup(fixture)


@pytest.mark.asyncio
async def test_reconciler_loop_survives_database_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    stop_event = asyncio.Event()
    calls = 0

    async def fail_once(settings: Any, payment_client: httpx.AsyncClient) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise psycopg.OperationalError("temporary database failure")
        stop_event.set()
        return 0

    monkeypatch.setattr(reconciler, "reconcile_due_sagas_once", fail_once)
    monkeypatch.setattr(reconciler, "RECONCILE_INTERVAL_S", 0)
    await reconciler.run_reconciler(load_settings(), stop_event)
    assert calls == 2
