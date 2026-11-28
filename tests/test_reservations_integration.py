import asyncio
import os
import random
import uuid

import httpx
import psycopg
import pytest


def _database_url() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://inventory:inventory@localhost:5432/inventory",
    )


def _replica_urls() -> tuple[str, str]:
    app_1 = os.environ.get("APP_1_URL")
    app_2 = os.environ.get("APP_2_URL")
    if not app_1 or not app_2:
        pytest.skip("APP_1_URL and APP_2_URL must point to the running replicas")
    return app_1, app_2


async def _seed_inventory(rows: list[tuple[str, str, int, int, int, int]]) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.executemany(
                    "INSERT INTO inventory_balances "
                    "(sku_id, node_id, physical_initial, safety_stock, available, sold) "
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    rows,
                )


async def _cleanup(skus: list[str], keys: list[str]) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            reservation_ids = await (
                await conn.execute(
                    "SELECT resource_id FROM idempotency_keys "
                    "WHERE scope = 'reservation' AND key = ANY(%s) "
                    "AND resource_id IS NOT NULL",
                    (keys,),
                )
            ).fetchall()
            ids = [row[0] for row in reservation_ids]
            if ids:
                await conn.execute(
                    "DELETE FROM reservation_holds WHERE reservation_id = ANY(%s)",
                    (ids,),
                )
                await conn.execute(
                    "DELETE FROM reservations WHERE id = ANY(%s)",
                    (ids,),
                )
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope = 'reservation' AND key = ANY(%s)",
                (keys,),
            )
            await conn.execute(
                "DELETE FROM inventory_balances WHERE sku_id = ANY(%s)",
                (skus,),
            )


async def _inventory_values(sku: str, node: str) -> tuple[int, int, int]:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        row = await (
            await conn.execute(
                "SELECT available, reserved, sold FROM inventory_balances "
                "WHERE sku_id = %s AND node_id = %s",
                (sku, node),
            )
        ).fetchone()
    assert row is not None
    return row


async def _database_deadlocks() -> int:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        row = await (
            await conn.execute(
                "SELECT deadlocks FROM pg_stat_database "
                "WHERE datname = current_database()"
            )
        ).fetchone()
    assert row is not None
    return row[0]


def _payload(customer_id: str, items: list[dict[str, object]]) -> dict[str, object]:
    return {
        "customer_id": customer_id,
        "customer_location": {"latitude": 37.0, "longitude": -122.0},
        "items": items,
    }


@pytest.mark.asyncio
async def test_one_unit_contention_across_both_replicas() -> None:
    app_1, app_2 = _replica_urls()
    sku = f"reserve-race-{uuid.uuid4()}"
    keys = [f"reserve-race-{uuid.uuid4()}" for _ in range(50)]
    await _seed_inventory([(sku, "W1", 1, 0, 1, 0)])
    clients = [
        httpx.AsyncClient(
            base_url=app_1,
            timeout=45,
            limits=httpx.Limits(max_connections=50),
        ),
        httpx.AsyncClient(
            base_url=app_2,
            timeout=45,
            limits=httpx.Limits(max_connections=50),
        ),
    ]
    try:
        async with clients[0], clients[1]:
            requests = [
                clients[index // 25].post(
                    "/reservations",
                    headers={"Idempotency-Key": keys[index]},
                    json=_payload(f"customer-{index}", [{"sku_id": sku, "qty": 1}]),
                )
                for index in range(50)
            ]
            responses = await asyncio.gather(*requests)

        assert [response.status_code for response in responses].count(201) == 1
        assert [response.status_code for response in responses].count(409) == 49
        assert await _inventory_values(sku, "W1") == (0, 1, 0)
    finally:
        await _cleanup([sku], keys)


@pytest.mark.asyncio
async def test_concurrent_same_key_replays_identical_body_from_both_replicas() -> None:
    app_1, app_2 = _replica_urls()
    sku = f"reserve-idempotency-{uuid.uuid4()}"
    key = f"reserve-idempotency-{uuid.uuid4()}"
    await _seed_inventory([(sku, "W1", 2, 0, 2, 0)])
    body = _payload("same-customer", [{"sku_id": sku, "qty": 1}])
    try:
        async with (
            httpx.AsyncClient(base_url=app_1) as first,
            httpx.AsyncClient(base_url=app_2) as second,
        ):
            responses = await asyncio.gather(
                first.post(
                    "/reservations",
                    headers={"Idempotency-Key": key},
                    json=body,
                ),
                second.post(
                    "/reservations",
                    headers={"Idempotency-Key": key},
                    json=body,
                ),
            )

        assert [response.status_code for response in responses] == [201, 201]
        assert responses[0].content == responses[1].content
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            row = await (
                await conn.execute(
                    "SELECT count(*), count(DISTINCT resource_id) "
                    "FROM idempotency_keys "
                    "WHERE scope = 'reservation' AND key = %s",
                    (key,),
                )
            ).fetchone()
        assert row == (1, 1)
        assert await _inventory_values(sku, "W1") == (1, 1, 0)
    finally:
        await _cleanup([sku], [key])


@pytest.mark.asyncio
async def test_key_reuse_validation_and_missing_key() -> None:
    app_1, app_2 = _replica_urls()
    sku_a = f"reserve-key-a-{uuid.uuid4()}"
    sku_b = f"reserve-key-b-{uuid.uuid4()}"
    key = f"reserve-key-reuse-{uuid.uuid4()}"
    await _seed_inventory(
        [
            (sku_a, "W1", 1, 0, 1, 0),
            (sku_b, "W1", 1, 0, 1, 0),
        ]
    )
    try:
        async with (
            httpx.AsyncClient(base_url=app_1) as first,
            httpx.AsyncClient(base_url=app_2) as second,
        ):
            created = await first.post(
                "/reservations",
                headers={"Idempotency-Key": key},
                json=_payload("customer-a", [{"sku_id": sku_a, "qty": 1}]),
            )
            conflict = await second.post(
                "/reservations",
                headers={"Idempotency-Key": key},
                json=_payload("customer-b", [{"sku_id": sku_b, "qty": 1}]),
            )
            missing = await first.post(
                "/reservations",
                json=_payload("customer-c", [{"sku_id": sku_a, "qty": 1}]),
            )

        assert created.status_code == 201
        assert conflict.status_code == 422
        assert missing.status_code == 400
    finally:
        await _cleanup([sku_a, sku_b], [key])


@pytest.mark.asyncio
async def test_out_of_stock_replay_stays_409_after_stock_is_restored() -> None:
    app_1, app_2 = _replica_urls()
    sku = f"reserve-409-replay-{uuid.uuid4()}"
    key = f"reserve-409-replay-{uuid.uuid4()}"
    await _seed_inventory([(sku, "W1", 1, 0, 0, 1)])
    try:
        async with (
            httpx.AsyncClient(base_url=app_1) as first,
            httpx.AsyncClient(base_url=app_2) as second,
        ):
            initial = await first.post(
                "/reservations",
                headers={"Idempotency-Key": key},
                json=_payload("customer", [{"sku_id": sku, "qty": 1}]),
            )
            async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
                await conn.execute(
                    "UPDATE inventory_balances SET available = 1, sold = 0 "
                    "WHERE sku_id = %s AND node_id = 'W1'",
                    (sku,),
                )
            replay = await second.post(
                "/reservations",
                headers={"Idempotency-Key": key},
                json=_payload("customer", [{"sku_id": sku, "qty": 1}]),
            )

        assert initial.status_code == 409
        assert replay.status_code == 409
        assert replay.content == initial.content
        assert await _inventory_values(sku, "W1") == (1, 0, 0)
    finally:
        await _cleanup([sku], [key])


@pytest.mark.asyncio
async def test_safety_stock_limits_reservations_on_s7() -> None:
    app_1, app_2 = _replica_urls()
    sku = f"reserve-safety-{uuid.uuid4()}"
    keys = [f"reserve-safety-{uuid.uuid4()}" for _ in range(3)]
    await _seed_inventory([(sku, "S7", 3, 2, 1, 0)])
    try:
        async with (
            httpx.AsyncClient(base_url=app_1) as first,
            httpx.AsyncClient(base_url=app_2) as second,
        ):
            too_many = await first.post(
                "/reservations",
                headers={"Idempotency-Key": keys[0]},
                json=_payload("customer-a", [{"sku_id": sku, "qty": 2}]),
            )
            one = await second.post(
                "/reservations",
                headers={"Idempotency-Key": keys[1]},
                json=_payload("customer-b", [{"sku_id": sku, "qty": 1}]),
            )
            another = await first.post(
                "/reservations",
                headers={"Idempotency-Key": keys[2]},
                json=_payload("customer-c", [{"sku_id": sku, "qty": 1}]),
            )
            inventory = await first.get("/inventory", params={"sku_id": sku})

        assert too_many.status_code == 409
        assert one.status_code == 201
        assert another.status_code == 409
        assert await _inventory_values(sku, "S7") == (0, 1, 0)
        rows = inventory.json()["items"]
        assert rows == [
            {
                "sku_id": sku,
                "node_id": "S7",
                "physical_initial": 3,
                "safety_stock": 2,
                "initial_sellable": 1,
                "available": 0,
                "reserved": 1,
                "sold": 0,
            }
        ]
    finally:
        await _cleanup([sku], keys)


@pytest.mark.asyncio
async def test_overlapping_multiline_carts_are_deadlock_free_with_enough_stock() -> None:
    app_1, app_2 = _replica_urls()
    sku_a = f"reserve-overlap-a-{uuid.uuid4()}"
    sku_b = f"reserve-overlap-b-{uuid.uuid4()}"
    cart_count = 200
    initial_sellable = 250
    keys = [f"reserve-overlap-{uuid.uuid4()}" for _ in range(cart_count)]
    await _seed_inventory(
        [
            (sku_a, "W1", 275, 25, initial_sellable, 0),
            (sku_b, "W1", 275, 25, initial_sellable, 0),
        ]
    )
    clients = [
        httpx.AsyncClient(
            base_url=app_1,
            timeout=90,
            limits=httpx.Limits(max_connections=250),
        ),
        httpx.AsyncClient(
            base_url=app_2,
            timeout=90,
            limits=httpx.Limits(max_connections=250),
        ),
    ]
    line_order = random.Random(20261128)
    observed_orders: set[tuple[str, str]] = set()
    deadlocks_before = await _database_deadlocks()
    try:
        async with clients[0], clients[1]:
            requests = []
            for index, key in enumerate(keys):
                items = [
                    {"sku_id": sku_a, "qty": 1},
                    {"sku_id": sku_b, "qty": 1},
                ]
                line_order.shuffle(items)
                observed_orders.add(tuple(item["sku_id"] for item in items))
                requests.append(
                    clients[index % 2].post(
                        "/reservations",
                        headers={"Idempotency-Key": key},
                        json=_payload(f"customer-{index}", items),
                    )
                )
            responses = await asyncio.gather(*requests)

        http_errors = [
            (response.status_code, response.text)
            for response in responses
            if response.status_code >= 500
        ]
        assert http_errors == []
        assert [response.status_code for response in responses] == [201] * cart_count
        assert observed_orders == {(sku_a, sku_b), (sku_b, sku_a)}

        # At most 199 sibling carts can reserve before a pending cart, leaving stock for both lines.
        assert initial_sellable - (cart_count - 1) >= 1
        assert await _inventory_values(sku_a, "W1") == (50, 200, 0)
        assert await _inventory_values(sku_b, "W1") == (50, 200, 0)
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            held_rows = await (
                await conn.execute(
                    "SELECT sku_id, sum(quantity) FROM reservation_holds "
                    "WHERE sku_id = ANY(%s) GROUP BY sku_id ORDER BY sku_id",
                    ([sku_a, sku_b],),
                )
            ).fetchall()
            invariant_rows = await (
                await conn.execute(
                    """
                    WITH active_holds AS (
                        SELECT h.sku_id, h.node_id, sum(h.quantity) AS quantity
                        FROM reservation_holds h
                        JOIN reservations r ON r.id = h.reservation_id
                        WHERE r.status IN ('ACTIVE', 'CHECKOUT_LOCKED')
                          AND h.sku_id = ANY(%s)
                        GROUP BY h.sku_id, h.node_id
                    )
                    SELECT b.sku_id,
                           b.sold + b.reserved + b.available = b.initial_sellable,
                           b.physical_initial - b.sold >=
                               LEAST(b.physical_initial, b.safety_stock),
                           b.reserved = COALESCE(h.quantity, 0)
                    FROM inventory_balances b
                    LEFT JOIN active_holds h
                      ON h.sku_id = b.sku_id AND h.node_id = b.node_id
                    WHERE b.sku_id = ANY(%s)
                    ORDER BY b.sku_id, b.node_id
                    """,
                    ([sku_a, sku_b], [sku_a, sku_b]),
                )
            ).fetchall()
        deadlocks_after = await _database_deadlocks()
        assert deadlocks_after == deadlocks_before

        assert held_rows == [
            (sku_a, cart_count),
            (sku_b, cart_count),
        ]
        assert invariant_rows == [
            (sku_a, True, True, True),
            (sku_b, True, True, True),
        ]
    finally:
        await _cleanup([sku_a, sku_b], keys)
