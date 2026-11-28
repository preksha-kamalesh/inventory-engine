import asyncio
import os
import uuid

import psycopg
import pytest

from app.workers.sweeper import sweep_expired_batch


def _database_url() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://inventory:inventory@localhost:5432/inventory",
    )


async def _seed_reservation(status: str = "ACTIVE") -> tuple[str, uuid.UUID, str]:
    sku = f"sweeper-{uuid.uuid4()}"
    node = "W1"
    reservation_id = uuid.uuid4()
    key = f"sweeper-{uuid.uuid4()}"
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO inventory_balances "
                "(sku_id, node_id, physical_initial, safety_stock, available, reserved) "
                "VALUES (%s, %s, 10, 0, 7, 3)",
                (sku, node),
            )
            await conn.execute(
                "INSERT INTO reservations (id, customer_id, status, expires_at) "
                "VALUES (%s, 'sweeper-test', %s, clock_timestamp() + interval '5 minutes')",
                (reservation_id, status),
            )
            await conn.execute(
                "INSERT INTO reservation_holds (reservation_id, sku_id, node_id, quantity) "
                "VALUES (%s, %s, %s, 3)",
                (reservation_id, sku, node),
            )
            await conn.execute(
                "INSERT INTO idempotency_keys "
                "(scope, key, request_hash, resource_id, response_code, response_body) "
                "VALUES ('reservation', %s, 'test', %s, 201, '{}')",
                (key, reservation_id),
            )
    return sku, reservation_id, key


async def _expire_reservation(reservation_id: uuid.UUID) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        await conn.execute(
            "UPDATE reservations SET expires_at = clock_timestamp() - interval '1 second' "
            "WHERE id = %s",
            (reservation_id,),
        )


async def _read_state(sku: str, reservation_id: uuid.UUID) -> tuple[tuple, str]:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        balance = await (
            await conn.execute(
                "SELECT available, reserved, sold FROM inventory_balances "
                "WHERE sku_id = %s AND node_id = 'W1'",
                (sku,),
            )
        ).fetchone()
        reservation = await (
            await conn.execute(
                "SELECT status FROM reservations WHERE id = %s",
                (reservation_id,),
            )
        ).fetchone()
    assert reservation is not None
    return balance, reservation[0]


async def _cleanup(sku: str, reservation_id: uuid.UUID, key: str) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope = 'reservation' AND key = %s",
                (key,),
            )
            await conn.execute(
                "DELETE FROM reservation_holds WHERE reservation_id = %s",
                (reservation_id,),
            )
            await conn.execute("DELETE FROM reservations WHERE id = %s", (reservation_id,))
            await conn.execute("DELETE FROM inventory_balances WHERE sku_id = %s", (sku,))


async def _sweep_once() -> int:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        return await sweep_expired_batch(conn)


@pytest.mark.asyncio
async def test_expired_reservation_releases_stock_without_an_api_call() -> None:
    sku, reservation_id, key = await _seed_reservation()
    try:
        await _expire_reservation(reservation_id)
        assert await _sweep_once() == 1
        assert await _read_state(sku, reservation_id) == ((10, 0, 0), "EXPIRED")
    finally:
        await _cleanup(sku, reservation_id, key)


@pytest.mark.asyncio
async def test_two_sweepers_release_a_due_hold_only_once() -> None:
    sku, reservation_id, key = await _seed_reservation()
    try:
        await _expire_reservation(reservation_id)
        assert sum(await asyncio.gather(_sweep_once(), _sweep_once())) == 1
        assert await _read_state(sku, reservation_id) == ((10, 0, 0), "EXPIRED")
    finally:
        await _cleanup(sku, reservation_id, key)


@pytest.mark.asyncio
async def test_sweeper_never_touches_checkout_locked_reservations() -> None:
    sku, reservation_id, key = await _seed_reservation(status="CHECKOUT_LOCKED")
    try:
        await _expire_reservation(reservation_id)
        assert await _sweep_once() == 0
        assert await _read_state(sku, reservation_id) == ((7, 3, 0), "CHECKOUT_LOCKED")
    finally:
        await _cleanup(sku, reservation_id, key)
