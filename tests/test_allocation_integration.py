import json
import os
import uuid

import httpx
import psycopg
import pytest
from psycopg_pool import AsyncConnectionPool
from psycopg.types.json import Jsonb

from app.api import checkout
from app.api.checkout import CheckoutStart
from app.domain.allocator import AllocationResult, StockRow
from harness.invariant_checker import check_invariants


def _database_url() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://inventory:inventory@localhost:5432/inventory",
    )


def _payment_url() -> str:
    return os.environ.get("PAYMENT_URL", "http://localhost:8001")


def _app_url() -> str:
    return os.environ.get("APP_1_URL", "http://localhost:8000")


async def _seed_paid_order(
    demand: dict[str, int],
    old_holds: list[tuple[str, int]],
    nodes: list[tuple[str, float, float, int]],
    customer_location: tuple[float, float],
) -> dict[str, object]:
    suffix = uuid.uuid4()
    sku = f"allocation-{suffix}"
    order_id = uuid.uuid4()
    reservation_id = uuid.uuid4()
    key = f"allocation-checkout-{suffix}"
    owner = "allocation-test"
    demand = {sku: sum(demand.values())}

    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        configured = await client.post("/admin/config", json={"mode": "success"})
        assert configured.status_code == 200
        charge = await client.post(
            "/charges",
            headers={"Idempotency-Key": f"pay:{order_id}"},
            json={"amount_cents": 100 * demand[sku]},
        )
    assert charge.status_code == 200

    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO sku_prices (sku_id, price_cents) VALUES (%s, 100)",
                (sku,),
            )
            for node_id, latitude, longitude, available in nodes:
                await conn.execute(
                    """
                    INSERT INTO fulfillment_nodes (node_id, latitude, longitude)
                    VALUES (%s, %s, %s)
                    """,
                    (node_id, latitude, longitude),
                )
                held = next(
                    (quantity for held_node, quantity in old_holds if held_node == node_id),
                    0,
                )
                await conn.execute(
                    """
                    INSERT INTO inventory_balances
                        (sku_id, node_id, physical_initial, available, reserved)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (sku, node_id, available + held, available, held),
                )
            await conn.execute(
                """
                INSERT INTO reservations (id, customer_id, customer_location, status, expires_at)
                VALUES (%s, 'allocation-test', %s, 'CHECKOUT_LOCKED',
                        clock_timestamp() + interval '5 minutes')
                """,
                (
                    reservation_id,
                    Jsonb(
                        {
                            "latitude": customer_location[0],
                            "longitude": customer_location[1],
                        }
                    ),
                ),
            )
            for node_id, quantity in old_holds:
                await conn.execute(
                    """
                    INSERT INTO reservation_holds (reservation_id, sku_id, node_id, quantity)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (reservation_id, sku, node_id, quantity),
                )
            await conn.execute(
                """
                INSERT INTO orders (id, reservation_id, customer_id, customer_location)
                VALUES (%s, %s, 'allocation-test', %s)
                """,
                (
                    order_id,
                    reservation_id,
                    Jsonb(
                        {
                            "latitude": customer_location[0],
                            "longitude": customer_location[1],
                        }
                    ),
                ),
            )
            await conn.execute(
                "INSERT INTO order_lines (order_id, sku_id, quantity) VALUES (%s, %s, %s)",
                (order_id, sku, demand[sku]),
            )
            await conn.execute(
                """
                INSERT INTO payments (order_id, provider_key, amount_cents, status)
                VALUES (%s, %s, %s, 'CHARGED')
                """,
                (order_id, f"pay:{order_id}", 100 * demand[sku]),
            )
            await conn.execute(
                """
                INSERT INTO sagas (order_id, state, lease_owner, lease_until, lease_version)
                VALUES (%s, 'PAYMENT_SUCCEEDED', %s,
                        clock_timestamp() + interval '10 seconds', 1)
                """,
                (order_id, owner),
            )
            await conn.execute(
                """
                INSERT INTO idempotency_keys
                    (scope, key, request_hash, status, resource_id)
                VALUES ('checkout', %s, 'allocation-test', 'IN_PROGRESS', %s)
                """,
                (key, order_id),
            )

    return {
        "sku": sku,
        "order_id": order_id,
        "reservation_id": reservation_id,
        "key": key,
        "provider_key": f"pay:{order_id}",
        "start": CheckoutStart(order_id, reservation_id, 100 * demand[sku], owner, 1),
    }


async def _assert_all_invariants() -> None:
    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        response = await client.get("/admin/ledger")
    assert response.status_code == 200
    with psycopg.connect(_database_url()) as conn:
        results = check_invariants(conn, response.json(), drained=True)
    for result in results:
        print(f"{result.name}: {'PASS' if result.passed else 'FAIL'} ({result.detail})")
    assert all(result.passed for result in results)


async def _cleanup(fixture: dict[str, object], competitor_reservations: list[uuid.UUID]) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            reservation_ids = [fixture["reservation_id"], *competitor_reservations]
            await conn.execute(
                """
                SELECT scope, key
                FROM idempotency_keys
                WHERE (scope = 'checkout' AND key = %s)
                   OR (scope = 'reservation' AND resource_id = ANY(%s))
                ORDER BY scope, key
                FOR NO KEY UPDATE
                """,
                (fixture["key"], reservation_ids),
            )
            await conn.execute(
                """
                SELECT id FROM reservations
                WHERE id = ANY(%s)
                ORDER BY id
                FOR NO KEY UPDATE
                """,
                (reservation_ids,),
            )
            await conn.execute(
                "SELECT id FROM orders WHERE id = %s FOR NO KEY UPDATE",
                (fixture["order_id"],),
            )
            await conn.execute(
                "SELECT order_id FROM sagas WHERE order_id = %s FOR NO KEY UPDATE",
                (fixture["order_id"],),
            )
            await conn.execute(
                "SELECT order_id FROM payments WHERE order_id = %s FOR NO KEY UPDATE",
                (fixture["order_id"],),
            )
            await conn.execute(
                """
                SELECT b.sku_id, b.node_id
                FROM inventory_balances AS b
                WHERE b.sku_id = %s
                ORDER BY b.sku_id, b.node_id
                FOR NO KEY UPDATE
                """,
                (fixture["sku"],),
            )
            await conn.execute(
                "DELETE FROM mock_payment.charges WHERE provider_key = %s",
                (fixture["provider_key"],),
            )
            await conn.execute(
                "DELETE FROM allocation_explanations WHERE order_id = %s",
                (fixture["order_id"],),
            )
            await conn.execute(
                "DELETE FROM allocations WHERE order_id = %s",
                (fixture["order_id"],),
            )
            await conn.execute("DELETE FROM sagas WHERE order_id = %s", (fixture["order_id"],))
            await conn.execute("DELETE FROM payments WHERE order_id = %s", (fixture["order_id"],))
            await conn.execute("DELETE FROM order_lines WHERE order_id = %s", (fixture["order_id"],))
            await conn.execute("DELETE FROM orders WHERE id = %s", (fixture["order_id"],))
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope = 'checkout' AND key = %s",
                (fixture["key"],),
            )
            await conn.execute(
                "DELETE FROM idempotency_keys "
                "WHERE scope = 'reservation' AND resource_id = ANY(%s)",
                (competitor_reservations,),
            )

            await conn.execute(
                "DELETE FROM reservation_holds WHERE reservation_id = ANY(%s)",
                (reservation_ids,),
            )
            await conn.execute(
                "DELETE FROM reservations WHERE id = ANY(%s)",
                (reservation_ids,),
            )
            await conn.execute(
                "DELETE FROM inventory_balances WHERE sku_id = %s",
                (fixture["sku"],),
            )
            await conn.execute(
                "DELETE FROM sku_prices WHERE sku_id = %s",
                (fixture["sku"],),
            )
            await conn.execute(
                "DELETE FROM fulfillment_nodes WHERE node_id = ANY(%s)",
                (fixture["node_ids"],),
            )


async def _cleanup_reservation(
    sku_ids: list[str],
    node_ids: list[str],
    reservation_id: uuid.UUID,
    key: str,
) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                """
                SELECT scope, key FROM idempotency_keys
                WHERE scope = 'reservation' AND key = %s
                FOR NO KEY UPDATE
                """,
                (key,),
            )
            await conn.execute(
                "SELECT id FROM reservations WHERE id = %s FOR NO KEY UPDATE",
                (reservation_id,),
            )
            await conn.execute(
                """
                SELECT sku_id, node_id FROM inventory_balances
                WHERE sku_id = ANY(%s)
                ORDER BY sku_id, node_id
                FOR NO KEY UPDATE
                """,
                (sku_ids,),
            )
            await conn.execute(
                "DELETE FROM reservation_holds WHERE reservation_id = %s",
                (reservation_id,),
            )
            await conn.execute("DELETE FROM reservations WHERE id = %s", (reservation_id,))
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope = 'reservation' AND key = %s",
                (key,),
            )
            await conn.execute(
                "DELETE FROM inventory_balances WHERE sku_id = ANY(%s)",
                (sku_ids,),
            )
            await conn.execute(
                "DELETE FROM fulfillment_nodes WHERE node_id = ANY(%s)",
                (node_ids,),
            )


async def _finalize(fixture: dict[str, object]) -> None:
    async with AsyncConnectionPool(conninfo=_database_url(), min_size=1, max_size=2) as pool:
        await checkout._finalize_payment_success(pool, fixture["start"], fixture["key"])


@pytest.mark.asyncio
async def test_reservation_time_allocator_uses_haversine_and_fewest_shipments() -> None:
    app_url = _app_url()
    suffix = uuid.uuid4()
    sku_a, sku_b, sku_c = (f"allocation-reserve-{suffix}-{sku}" for sku in "ABC")
    node_w1, node_s7, node_w2 = (
        f"allocation-reserve-node-{suffix}-{name}"
        for name in "W1 S7 W2".split()
    )
    sku_ids = [sku_a, sku_b, sku_c]
    node_ids = [node_w1, node_s7, node_w2]
    key = f"allocation-reserve-{suffix}"
    rows = [
        (sku_a, node_w1, 1),
        (sku_b, node_w1, 1),
        (sku_c, node_s7, 1),
        (sku_a, node_w2, 1),
        (sku_b, node_w2, 1),
        (sku_c, node_w2, 1),
    ]
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            async with conn.cursor() as cursor:
                await cursor.executemany(
                    """
                    INSERT INTO fulfillment_nodes (node_id, latitude, longitude)
                    VALUES (%s, %s, %s)
                    """,
                    [
                        (node_w1, 0.0, 0.08993),
                        (node_s7, 0.0, 0.044966),
                        (node_w2, 0.0, 0.3597),
                    ],
                )
            async with conn.cursor() as cursor:
                await cursor.executemany(
                    """
                    INSERT INTO inventory_balances
                        (sku_id, node_id, physical_initial, available)
                    VALUES (%s, %s, %s, %s)
                    """,
                    [(sku, node, quantity, quantity) for sku, node, quantity in rows],
                )
    reservation_id: uuid.UUID | None = None
    try:
        async with httpx.AsyncClient(base_url=app_url) as client:
            response = await client.post(
                "/reservations",
                headers={"Idempotency-Key": key},
                json={
                    "customer_id": "allocator-integration",
                    "customer_location": {"latitude": 0.0, "longitude": 0.0},
                    "items": [
                        {"sku_id": sku, "qty": 1}
                        for sku in sku_ids
                    ],
                },
            )
        assert response.status_code == 201, response.text
        reservation_id = uuid.UUID(response.json()["reservation_id"])
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            holds = await (
                await conn.execute(
                    """
                    SELECT sku_id, node_id, quantity
                    FROM reservation_holds
                    WHERE reservation_id = %s
                    ORDER BY sku_id
                    """,
                    (reservation_id,),
                )
            ).fetchall()
        assert holds == [(sku_a, node_w2, 1), (sku_b, node_w2, 1), (sku_c, node_w2, 1)]
    finally:
        if reservation_id is not None:
            await _cleanup_reservation(sku_ids, node_ids, reservation_id, key)
        else:
            async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
                async with conn.transaction():
                    await conn.execute(
                        """
                        SELECT scope, key FROM idempotency_keys
                        WHERE scope = 'reservation' AND key = %s
                        FOR NO KEY UPDATE
                        """,
                        (key,),
                    )
                    await conn.execute(
                        """
                        SELECT sku_id, node_id FROM inventory_balances
                        WHERE sku_id = ANY(%s)
                        ORDER BY sku_id, node_id
                        FOR NO KEY UPDATE
                        """,
                        (sku_ids,),
                    )
                    await conn.execute(
                        "DELETE FROM idempotency_keys WHERE scope = 'reservation' AND key = %s",
                        (key,),
                    )
                    await conn.execute(
                        "DELETE FROM inventory_balances WHERE sku_id = ANY(%s)",
                        (sku_ids,),
                    )
                    await conn.execute(
                        "DELETE FROM fulfillment_nodes WHERE node_id = ANY(%s)",
                        (node_ids,),
                    )
        await _assert_all_invariants()


@pytest.mark.asyncio
async def test_payment_finalization_handles_overlapping_old_and_new_nodes() -> None:
    fixture = await _seed_paid_order(
        {"A": 2},
        [("old-node", 1), ("shared-node", 1)],
        [
            ("old-node", 0.0, 0.01, 0),
            ("shared-node", 0.0, 0.0005, 0),
            ("new-node", 0.0, 0.0001, 1),
        ],
        (0.0, 0.0),
    )
    fixture["node_ids"] = ["old-node", "shared-node", "new-node"]
    try:
        await _finalize(fixture)
        async with httpx.AsyncClient(base_url=_app_url()) as client:
            explanation = await client.get(
                f"/orders/{fixture['order_id']}/allocation-explanation"
            )
        assert explanation.status_code == 200
        trace = explanation.json()
        assert trace["solver_status"] == "OPTIMAL"
        assert trace["candidate_count"] == 3
        assert trace["search_expansions"] > 0
        assert trace["solve_time_ms"] >= 0
        assert trace["greedy_shipments"] == 2
        assert trace["chosen_shipments"] == 2
        assert trace["fallback_to_existing_holds"] is False
        assert {node["node_id"] for node in trace["candidates"] if node["chosen"]} == {
            "new-node",
            "shared-node",
        }
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            holds = await (
                await conn.execute(
                    """
                    SELECT node_id, quantity FROM reservation_holds
                    WHERE reservation_id = %s ORDER BY node_id
                    """,
                    (fixture["reservation_id"],),
                )
            ).fetchall()
            allocations = await (
                await conn.execute(
                    """
                    SELECT node_id, quantity FROM allocations
                    WHERE order_id = %s ORDER BY node_id
                    """,
                    (fixture["order_id"],),
                )
            ).fetchall()
        assert holds == [("new-node", 1), ("shared-node", 1)]
        assert allocations == [("new-node", 1), ("shared-node", 1)]
    finally:
        await _cleanup(fixture, [])
        await _assert_all_invariants()


@pytest.mark.asyncio
async def test_contested_reallocation_keeps_existing_holds_without_overselling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fixture = await _seed_paid_order(
        {"A": 1},
        [("old-node", 1)],
        [
            ("old-node", 0.0, 0.01, 0),
            ("near-node", 0.0, 0.001, 1),
            ("next-node", 0.0, 0.002, 1),
        ],
        (0.0, 0.0),
    )
    fixture["node_ids"] = ["old-node", "near-node", "next-node"]
    competitor_reservations: list[uuid.UUID] = []
    real_allocate = checkout.allocate
    seen_targets: list[str] = []

    def consume_result_target(
        demand: dict[str, int],
        stock_rows: list[StockRow],
    ) -> AllocationResult:
        result = real_allocate(demand, stock_rows)
        assert result.plan is not None
        target = result.plan[0].node_id
        if target != "old-node" and len(seen_targets) < 2:
            seen_targets.append(target)
            competitor_id = uuid.uuid4()
            with psycopg.connect(_database_url()) as conn:
                with conn.transaction():
                    key = f"allocation-competitor-{competitor_id}"
                    conn.execute(
                        """
                        INSERT INTO idempotency_keys
                            (scope, key, request_hash, status, resource_id,
                             response_code, response_body)
                        VALUES ('reservation', %s, 'allocation-test', 'COMPLETED',
                                %s, 201, '{}')
                        """,
                        (key, competitor_id),
                    )
                    conn.execute(
                        """
                        INSERT INTO reservations
                            (id, customer_id, status, expires_at)
                        VALUES (%s, 'competing-order', 'ACTIVE',
                                clock_timestamp() + interval '5 minutes')
                        """,
                        (competitor_id,),
                    )
                    updated = conn.execute(
                        """
                        UPDATE inventory_balances
                        SET available = available - 1, reserved = reserved + 1
                        WHERE sku_id = %s AND node_id = %s AND available >= 1
                        """,
                        (fixture["sku"], target),
                    )
                    assert updated.rowcount == 1
                    conn.execute(
                        """
                        INSERT INTO reservation_holds
                            (reservation_id, sku_id, node_id, quantity)
                        VALUES (%s, %s, %s, 1)
                        """,
                        (competitor_id, fixture["sku"], target),
                    )
            competitor_reservations.append(competitor_id)
        return result

    monkeypatch.setattr(checkout, "allocate", consume_result_target)
    try:
        await _finalize(fixture)
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            order_status = await (
                await conn.execute(
                    "SELECT status FROM orders WHERE id = %s",
                    (fixture["order_id"],),
                )
            ).fetchone()
            own_holds = await (
                await conn.execute(
                    """
                    SELECT node_id, quantity FROM reservation_holds
                    WHERE reservation_id = %s
                    """,
                    (fixture["reservation_id"],),
                )
            ).fetchall()
            stock = await (
                await conn.execute(
                    """
                    SELECT node_id, available, reserved, sold, initial_sellable
                    FROM inventory_balances
                    WHERE sku_id = %s ORDER BY node_id
                    """,
                    (fixture["sku"],),
                )
            ).fetchall()
        assert seen_targets == ["near-node", "next-node"]
        assert order_status == ("CONFIRMED",)
        assert own_holds == [("old-node", 1)]
        async with httpx.AsyncClient(base_url=_app_url()) as client:
            explanation = await client.get(
                f"/orders/{fixture['order_id']}/allocation-explanation"
            )
        assert explanation.status_code == 200
        trace = explanation.json()
        assert trace["fallback_to_existing_holds"] is True
        assert (
            trace["reallocation"]
            == "existing_holds_retained_after_two_contested_plans"
        )
        assert trace["chosen_shipments"] == 1
        assert all(available + reserved + sold == initial for _, available, reserved, sold, initial in stock)
        assert all(reserved <= 1 and sold <= 1 for _, _, reserved, sold, _ in stock)
    finally:
        monkeypatch.setattr(checkout, "allocate", real_allocate)
        await _cleanup(fixture, competitor_reservations)
        await _assert_all_invariants()
