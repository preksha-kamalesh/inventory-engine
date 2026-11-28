import asyncio
import os
import uuid

import httpx
import psycopg
import pytest

from app.workers.sweeper import sweep_expired_batch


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


def _payment_url() -> str:
    return os.environ.get("PAYMENT_URL", "http://mock-payment:8001")


async def _seed_stock(skus: list[str], price_cents: int = 100) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            for sku in skus:
                await conn.execute(
                    "INSERT INTO sku_prices (sku_id, price_cents) VALUES (%s, %s)",
                    (sku, price_cents),
                )
                await conn.execute(
                    "INSERT INTO inventory_balances "
                    "(sku_id, node_id, physical_initial, safety_stock, available) "
                    "VALUES (%s, 'W1', 1, 0, 1)",
                    (sku,),
                )


async def _set_payment_mode(mode: str) -> None:
    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        response = await client.post("/admin/config", json={"mode": mode})
    assert response.status_code == 200


async def _create_reservation(
    client: httpx.AsyncClient,
    sku: str,
    key: str,
) -> uuid.UUID:
    response = await client.post(
        "/reservations",
        headers={"Idempotency-Key": key},
        json={
            "customer_id": "checkout-test",
            "customer_location": {"latitude": 37.0, "longitude": -122.0},
            "items": [{"sku_id": sku, "qty": 1}],
        },
    )
    assert response.status_code == 201, response.text
    return uuid.UUID(response.json()["reservation_id"])


async def _sweep_once() -> int:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        return await sweep_expired_batch(conn)


async def _inventory(sku: str) -> tuple[int, int, int]:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        row = await (
            await conn.execute(
                "SELECT available, reserved, sold FROM inventory_balances "
                "WHERE sku_id = %s AND node_id = 'W1'",
                (sku,),
            )
        ).fetchone()
    assert row is not None
    return row


async def _cleanup(skus: list[str], keys: list[str]) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            reservations = await (
                await conn.execute(
                    "SELECT DISTINCT reservation_id FROM reservation_holds "
                    "WHERE sku_id = ANY(%s)",
                    (skus,),
                )
            ).fetchall()
            reservation_ids = [row[0] for row in reservations]
            orders = await (
                await conn.execute(
                    "SELECT id FROM orders WHERE reservation_id = ANY(%s)",
                    (reservation_ids,),
                )
            ).fetchall() if reservation_ids else []
            order_ids = [row[0] for row in orders]
            if order_ids:
                await conn.execute(
                    "DELETE FROM mock_payment.charges WHERE provider_key IN "
                    "(SELECT provider_key FROM payments WHERE order_id = ANY(%s))",
                    (order_ids,),
                )
                await conn.execute(
                    "DELETE FROM allocation_explanations WHERE order_id = ANY(%s)",
                    (order_ids,),
                )
                await conn.execute("DELETE FROM allocations WHERE order_id = ANY(%s)", (order_ids,))
                await conn.execute("DELETE FROM sagas WHERE order_id = ANY(%s)", (order_ids,))
                await conn.execute("DELETE FROM payments WHERE order_id = ANY(%s)", (order_ids,))
                await conn.execute("DELETE FROM order_lines WHERE order_id = ANY(%s)", (order_ids,))
                await conn.execute("DELETE FROM orders WHERE id = ANY(%s)", (order_ids,))
            resource_ids = reservation_ids + order_ids
            await conn.execute(
                "DELETE FROM idempotency_keys "
                "WHERE key = ANY(%s) OR resource_id = ANY(%s)",
                (keys, resource_ids),
            )
            await conn.execute(
                "DELETE FROM reservation_holds WHERE reservation_id = ANY(%s)",
                (reservation_ids,),
            )
            await conn.execute(
                "DELETE FROM reservations WHERE id = ANY(%s)",
                (reservation_ids,),
            )
            await conn.execute("DELETE FROM inventory_balances WHERE sku_id = ANY(%s)", (skus,))
            await conn.execute("DELETE FROM sku_prices WHERE sku_id = ANY(%s)", (skus,))


@pytest.mark.asyncio
async def test_two_one_unit_checkouts_across_replicas_sell_exactly_once() -> None:
    app_1, app_2 = _replica_urls()
    sku = f"checkout-race-{uuid.uuid4()}"
    keys = [f"checkout-race-{uuid.uuid4()}" for _ in range(2)]
    await _seed_stock([sku])
    await _set_payment_mode("success")
    body = {
        "customer_id": "checkout-race",
        "customer_location": {"latitude": 37.0, "longitude": -122.0},
        "items": [{"sku_id": sku, "qty": 1}],
    }
    try:
        async with (
            httpx.AsyncClient(base_url=app_1, timeout=30) as first,
            httpx.AsyncClient(base_url=app_2, timeout=30) as second,
        ):
            responses = await asyncio.gather(
                first.post(
                    "/checkout",
                    headers={"Idempotency-Key": keys[0]},
                    json=body,
                ),
                second.post(
                    "/checkout",
                    headers={"Idempotency-Key": keys[1]},
                    json=body,
                ),
            )

        assert sorted(response.status_code for response in responses) == [201, 409]
        assert await _inventory(sku) == (0, 0, 1)
        successful = next(response for response in responses if response.status_code == 201)
        order_id = successful.json()["order_id"]
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            row = await (
                await conn.execute(
                    "SELECT o.status, p.provider_key, p.amount_cents "
                    "FROM orders o JOIN payments p ON p.order_id = o.id "
                    "WHERE o.id = %s",
                    (order_id,),
                )
            ).fetchone()
        assert row == ("CONFIRMED", f"pay:{order_id}", 100)
        async with httpx.AsyncClient(base_url=_payment_url()) as payment:
            ledger = await payment.get("/admin/ledger")
        charges = [
            charge for charge in ledger.json()["charges"]
            if charge["key"] == f"pay:{order_id}"
        ]
        assert len(charges) == 1
        assert charges[0]["amount_cents"] == 100
    finally:
        await _cleanup([sku], keys)


@pytest.mark.asyncio
async def test_declined_payment_releases_reservation_and_stock() -> None:
    app_1, _ = _replica_urls()
    sku = f"checkout-decline-{uuid.uuid4()}"
    reservation_key = f"checkout-decline-reserve-{uuid.uuid4()}"
    checkout_key = f"checkout-decline-{uuid.uuid4()}"
    await _seed_stock([sku])
    await _set_payment_mode("decline")
    try:
        async with httpx.AsyncClient(base_url=app_1, timeout=30) as client:
            reservation_id = await _create_reservation(client, sku, reservation_key)
            response = await client.post(
                "/checkout",
                headers={"Idempotency-Key": checkout_key},
                json={
                    "reservation_id": str(reservation_id),
                    "customer_location": {"latitude": 37.0, "longitude": -122.0},
                },
            )

        assert response.status_code == 402
        assert response.json()["status"] == "PAYMENT_DECLINED"
        assert await _inventory(sku) == (1, 0, 0)
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            row = await (
                await conn.execute(
                    "SELECT o.status, r.status, p.status, p.amount_cents, "
                    "(SELECT count(*) FROM allocations a WHERE a.order_id = o.id) "
                    "FROM orders o JOIN reservations r ON r.id = o.reservation_id "
                    "JOIN payments p ON p.order_id = o.id WHERE o.reservation_id = %s",
                    (reservation_id,),
                )
            ).fetchone()
        assert row == ("PAYMENT_DECLINED", "RELEASED", "DECLINED", 100, 0)
    finally:
        await _set_payment_mode("success")
        await _cleanup([sku], [reservation_key, checkout_key])


@pytest.mark.asyncio
async def test_payment_timeout_is_stored_as_unknown_and_keeps_stock_held() -> None:
    app_1, _ = _replica_urls()
    sku = f"checkout-unknown-{uuid.uuid4()}"
    reservation_key = f"checkout-unknown-reserve-{uuid.uuid4()}"
    checkout_key = f"checkout-unknown-{uuid.uuid4()}"
    await _seed_stock([sku])
    await _set_payment_mode("timeout_not_charged")
    try:
        async with httpx.AsyncClient(base_url=app_1, timeout=30) as client:
            reservation_id = await _create_reservation(client, sku, reservation_key)
            body = {
                "reservation_id": str(reservation_id),
                "customer_location": {"latitude": 37.0, "longitude": -122.0},
            }
            response = await client.post(
                "/checkout",
                headers={"Idempotency-Key": checkout_key},
                json=body,
            )
            replay = await client.post(
                "/checkout",
                headers={"Idempotency-Key": checkout_key},
                json=body,
            )

        assert response.status_code == 202
        assert response.json()["status"] == "PAYMENT_UNKNOWN"
        assert replay.status_code == 202
        assert replay.content == response.content
        assert await _inventory(sku) == (0, 1, 0)
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            row = await (
                await conn.execute(
                    "SELECT o.status, r.status, p.status, s.state "
                    "FROM orders o JOIN reservations r ON r.id = o.reservation_id "
                    "JOIN payments p ON p.order_id = o.id "
                    "JOIN sagas s ON s.order_id = o.id WHERE o.reservation_id = %s",
                    (reservation_id,),
                )
            ).fetchone()
        assert row == ("PAYMENT_UNKNOWN", "CHECKOUT_LOCKED", "TIMEOUT", "PAYMENT_UNKNOWN")
    finally:
        await _set_payment_mode("success")
        await _cleanup([sku], [reservation_key, checkout_key])


@pytest.mark.asyncio
async def test_same_checkout_key_replays_and_reservation_cannot_be_reused() -> None:
    app_1, app_2 = _replica_urls()
    sku = f"checkout-replay-{uuid.uuid4()}"
    reservation_key = f"checkout-replay-reserve-{uuid.uuid4()}"
    checkout_key = f"checkout-replay-{uuid.uuid4()}"
    reuse_key = f"checkout-reuse-{uuid.uuid4()}"
    await _seed_stock([sku])
    await _set_payment_mode("success")
    try:
        async with (
            httpx.AsyncClient(base_url=app_1, timeout=30) as first,
            httpx.AsyncClient(base_url=app_2, timeout=30) as second,
        ):
            reservation_id = await _create_reservation(first, sku, reservation_key)
            body = {
                "reservation_id": str(reservation_id),
                "customer_location": {"latitude": 37.0, "longitude": -122.0},
            }
            responses = await asyncio.gather(
                first.post(
                    "/checkout",
                    headers={"Idempotency-Key": checkout_key},
                    json=body,
                ),
                second.post(
                    "/checkout",
                    headers={"Idempotency-Key": checkout_key},
                    json=body,
                ),
            )
            order_id = responses[0].json()["order_id"] if responses[0].status_code == 201 else ""
            order = await second.get(f"/orders/{order_id}") if order_id else None
            reused = await second.post(
                "/checkout",
                headers={"Idempotency-Key": reuse_key},
                json=body,
            )

        assert [response.status_code for response in responses] == [201, 201]
        assert responses[0].content == responses[1].content
        assert responses[0].json()["order_id"] == responses[1].json()["order_id"]
        assert order is not None
        assert order.status_code == 200
        assert order.json()["status"] == "CONFIRMED"
        assert order.json()["items"] == [{"sku_id": sku, "qty": 1}]
        assert reused.status_code == 409
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            count = await (
                await conn.execute(
                    "SELECT count(*) FROM orders WHERE reservation_id = %s",
                    (reservation_id,),
                )
            ).fetchone()
        assert count == (1,)
    finally:
        await _cleanup([sku], [reservation_key, checkout_key, reuse_key])


@pytest.mark.asyncio
async def test_expired_reservation_checkout_is_conflict() -> None:
    app_1, _ = _replica_urls()
    sku = f"checkout-expired-{uuid.uuid4()}"
    reservation_key = f"checkout-expired-reserve-{uuid.uuid4()}"
    checkout_key = f"checkout-expired-{uuid.uuid4()}"
    await _seed_stock([sku])
    try:
        async with httpx.AsyncClient(base_url=app_1, timeout=30) as client:
            reservation_id = await _create_reservation(client, sku, reservation_key)
            async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
                await conn.execute(
                    "UPDATE reservations SET expires_at = clock_timestamp() - interval '1 second' "
                    "WHERE id = %s",
                    (reservation_id,),
                )
            response = await client.post(
                "/checkout",
                headers={"Idempotency-Key": checkout_key},
                json={
                    "reservation_id": str(reservation_id),
                    "customer_location": None,
                },
            )

        assert response.status_code == 409
        assert response.json()["error"] == "RESERVATION_EXPIRED"
    finally:
        await _cleanup([sku], [reservation_key, checkout_key])


@pytest.mark.asyncio
async def test_fifty_checkouts_racing_expiry_end_confirmed_or_expired() -> None:
    app_1, app_2 = _replica_urls()
    skus = [f"checkout-boundary-{uuid.uuid4()}" for _ in range(50)]
    reservation_keys = [f"checkout-boundary-reserve-{uuid.uuid4()}" for _ in skus]
    checkout_keys = [f"checkout-boundary-{uuid.uuid4()}" for _ in skus]
    await _seed_stock(skus)
    await _set_payment_mode("success")
    try:
        async with (
            httpx.AsyncClient(base_url=app_1, timeout=60) as first,
            httpx.AsyncClient(base_url=app_2, timeout=60) as second,
        ):
            reservation_ids = await asyncio.gather(
                *(
                    _create_reservation(
                        first if index % 2 == 0 else second,
                        sku,
                        key,
                    )
                    for index, (sku, key) in enumerate(zip(skus, reservation_keys))
                )
            )
            async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
                await conn.execute(
                    """
                    UPDATE reservations
                    SET expires_at = CASE
                        WHEN id = ANY(%s) THEN clock_timestamp() - interval '1 millisecond'
                        ELSE clock_timestamp() + interval '20 milliseconds'
                    END
                    WHERE id = ANY(%s)
                    """,
                    (reservation_ids[:25], reservation_ids),
                )

            async def race(index: int) -> httpx.Response:
                client = first if index % 2 == 0 else second
                checkout = client.post(
                    "/checkout",
                    headers={"Idempotency-Key": checkout_keys[index]},
                    json={
                        "reservation_id": str(reservation_ids[index]),
                        "customer_location": {"latitude": 37.0, "longitude": -122.0},
                    },
                )
                response, _ = await asyncio.gather(checkout, _sweep_once())
                return response

            responses = await asyncio.gather(*(race(index) for index in range(len(skus))))
            await _sweep_once()

        assert all(response.status_code in {201, 409} for response in responses)
        async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
            rows = await (
                await conn.execute(
                    "SELECT r.id, r.status, b.available, b.reserved, b.sold "
                    "FROM reservations r JOIN reservation_holds h ON h.reservation_id = r.id "
                    "JOIN inventory_balances b ON b.sku_id = h.sku_id AND b.node_id = h.node_id "
                    "WHERE r.id = ANY(%s) ORDER BY r.id",
                    (reservation_ids,),
                )
            ).fetchall()
        assert len(rows) == 50
        state_by_reservation = {row[0]: row[1] for row in rows}
        assert all(
            state_by_reservation[reservation_id]
            == ("CONFIRMED" if response.status_code == 201 else "EXPIRED")
            for reservation_id, response in zip(reservation_ids, responses)
        )
        assert all(row[2] + row[3] + row[4] == 1 for row in rows)
    finally:
        await _set_payment_mode("success")
        await _cleanup(skus, reservation_keys + checkout_keys)
