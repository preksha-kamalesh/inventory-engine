import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import psycopg
import pytest
from fastapi import FastAPI

from harness.data_gen import generate_dataset
from harness.invariant_checker import check_invariants
from harness.mock_payment.main import create_app


@asynccontextmanager
async def _payment_client() -> AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]:
    app = create_app()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://payment",
        ) as client:
            yield app, client


async def _delete_provider_key(key: str) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM mock_payment.charges WHERE provider_key = %s",
                (key,),
            )


@pytest.mark.asyncio
async def test_void_tombstone_rejects_late_charge() -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (app, client):
            configured = await client.post(
                "/admin/config",
                json={"mode": "late_charge", "late_charge_delay_s": 0.05},
            )
            assert configured.status_code == 200
            charge = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1234},
            )
            assert charge.status_code == 504
            assert charge.json()["status"] == "UNKNOWN"

            void = await client.post(f"/charges/{key}/void")
            assert void.status_code == 200
            assert void.json()["status"] == "VOID"

            await app.state.payment_state.late_tasks[key]
            status = await client.get(f"/charges/{key}")
            ledger = await client.get("/admin/ledger")

            assert status.json()["status"] == "VOID"
            assert all(charge["key"] != key for charge in ledger.json()["charges"])
    finally:
        await _delete_provider_key(key)


@pytest.mark.asyncio
async def test_late_charge_is_recorded_when_not_voided() -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (app, client):
            await client.post(
                "/admin/config",
                json={"mode": "late_charge", "late_charge_delay_s": 0},
            )
            response = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1234},
            )
            await app.state.payment_state.late_tasks[key]
            status = await client.get(f"/charges/{key}")
            ledger = await client.get("/admin/ledger")

            assert response.status_code == 504
            assert status.json()["status"] == "CHARGED"
            assert any(charge["key"] == key for charge in ledger.json()["charges"])
    finally:
        await _delete_provider_key(key)


@pytest.mark.asyncio
async def test_voiding_charged_key_reports_already_charged_without_mutation() -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (_, client):
            await client.post("/admin/config", json={"mode": "success"})
            charge = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 875},
            )
            before = await client.get("/admin/ledger")

            void = await client.post(f"/charges/{key}/void")
            after = await client.get("/admin/ledger")
            status = await client.get(f"/charges/{key}")

            assert charge.status_code == 200
            assert void.status_code == 409
            assert void.json()["status"] == "ALREADY_CHARGED"
            assert before.json() == after.json()
            assert status.json()["status"] == "CHARGED"
    finally:
        await _delete_provider_key(key)


@pytest.mark.asyncio
async def test_charges_survive_provider_app_restart() -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (_, client):
            await client.post("/admin/config", json={"mode": "success"})
            original = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1234},
            )

        async with _payment_client() as (_, client):
            await client.post("/admin/config", json={"mode": "decline"})
            replay = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1234},
            )
            mismatch = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1235},
            )
            status = await client.get(f"/charges/{key}")
            ledger = await client.get("/admin/ledger")

        assert replay.status_code == original.status_code == 200
        assert replay.content == original.content
        assert mismatch.status_code == 422
        assert status.json()["status"] == "CHARGED"
        matching = [
            charge for charge in ledger.json()["charges"] if charge["key"] == key
        ]
        assert len(matching) == 1
        assert matching[0]["key"] == key
        assert matching[0]["amount_cents"] == 1234
        assert isinstance(matching[0]["charged_at"], str)
    finally:
        await _delete_provider_key(key)


@pytest.mark.asyncio
async def test_concurrent_replays_create_one_provider_charge() -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (_, client):
            await client.post("/admin/config", json={"mode": "success"})
            first, second = await asyncio.gather(
                client.post(
                    "/charges",
                    headers={"Idempotency-Key": key},
                    json={"amount_cents": 2345},
                ),
                client.post(
                    "/charges",
                    headers={"Idempotency-Key": key},
                    json={"amount_cents": 2345},
                ),
            )
            ledger = await client.get("/admin/ledger")

        assert first.status_code == second.status_code == 200
        assert first.content == second.content
        matching = [
            charge for charge in ledger.json()["charges"] if charge["key"] == key
        ]
        assert len(matching) == 1
        assert matching[0]["amount_cents"] == 2345
    finally:
        await _delete_provider_key(key)


@pytest.mark.asyncio
async def test_void_tombstone_survives_provider_app_restart() -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (first_app, client):
            await client.post(
                "/admin/config",
                json={"mode": "late_charge", "late_charge_delay_s": 0.05},
            )
            response = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1234},
            )
            void = await client.post(f"/charges/{key}/void")
            await first_app.state.payment_state.late_tasks[key]

        async with _payment_client() as (_, client):
            await client.post("/admin/config", json={"mode": "success"})
            replay = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1234},
            )
            status = await client.get(f"/charges/{key}")
            ledger = await client.get("/admin/ledger")

        assert response.status_code == 504
        assert void.status_code == 200
        assert replay.status_code == 200
        assert replay.json()["status"] == "VOID"
        assert status.json()["status"] == "VOID"
        assert all(charge["key"] != key for charge in ledger.json()["charges"])
    finally:
        await _delete_provider_key(key)


@pytest.mark.asyncio
async def test_void_tombstone_for_unseen_key_returns_void_for_late_charge() -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (_, client):
            await client.post("/admin/config", json={"mode": "success"})
            void = await client.post(f"/charges/{key}/void")
            assert void.status_code == 200
            assert void.json()["status"] == "VOID"

            late_charge = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1234},
            )
            mismatch = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 1235},
            )
            status = await client.get(f"/charges/{key}")
            ledger = await client.get("/admin/ledger")

        assert late_charge.status_code == 200
        assert late_charge.json() == {"key": key, "status": "VOID"}
        assert mismatch.status_code == 422
        assert status.json()["status"] == "VOID"
        assert all(charge["key"] != key for charge in ledger.json()["charges"])
    finally:
        await _delete_provider_key(key)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mode", "expected_code", "expected_status", "expected_ledger_count"),
    [
        ("decline", 402, "DECLINED", 0),
        ("timeout_charged", 504, "CHARGED", 1),
        ("timeout_not_charged", 504, "NOT_FOUND", 0),
        ("unreachable", 503, "NOT_FOUND", 0),
    ],
)
async def test_config_forces_payment_outcomes(
    mode: str,
    expected_code: int,
    expected_status: str,
    expected_ledger_count: int,
) -> None:
    key = f"pay:{uuid.uuid4()}"
    try:
        async with _payment_client() as (_, client):
            configured = await client.post("/admin/config", json={"mode": mode})
            assert configured.status_code == 200
            response = await client.post(
                "/charges",
                headers={"Idempotency-Key": key},
                json={"amount_cents": 975},
            )
            status = await client.get(f"/charges/{key}")
            ledger = await client.get("/admin/ledger")

            assert response.status_code == expected_code
            assert status.json()["status"] == expected_status
            matching = [
                charge for charge in ledger.json()["charges"] if charge["key"] == key
            ]
            assert len(matching) == expected_ledger_count
    finally:
        await _delete_provider_key(key)


def test_data_generator_is_fixed_and_matches_inventory_shape() -> None:
    nodes, skus, inventory = generate_dataset()

    assert len(nodes) == 205
    assert all(
        isinstance(node["latitude"], float)
        and isinstance(node["longitude"], float)
        for node in nodes
    )
    assert {nodes[0]["node_id"], nodes[4]["node_id"], nodes[5]["node_id"], nodes[-1]["node_id"]} == {
        "W1",
        "W5",
        "S1",
        "S200",
    }
    assert len(skus) == 50
    assert all(isinstance(sku["price_cents"], int) for sku in skus)
    assert len(inventory) == 205 * 50
    assert sum(row[4] for row in inventory) == 1200
    assert all(row[2] >= row[3] >= 0 for row in inventory)

    assert generate_dataset() == (nodes, skus, inventory)


def _database_url() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://inventory:inventory@localhost:5432/inventory",
    )


def _insert_inventory(conn: psycopg.Connection, sku: str, *, reserved: int = 0, sold: int = 0) -> None:
    available = 10 - reserved - sold
    conn.execute(
        "INSERT INTO inventory_balances "
        "(sku_id, node_id, physical_initial, safety_stock, available, reserved, sold) "
        "VALUES (%s, %s, 10, 0, %s, %s, %s)",
        (sku, f"node-{sku}", available, reserved, sold),
    )


def _check(
    conn: psycopg.Connection,
    ledger: dict,
    *,
    payment_order_ids: list[uuid.UUID] | None = None,
) -> dict[str, bool]:
    return {
        result.name: result.passed
        for result in check_invariants(
            conn,
            ledger,
            payment_order_ids=payment_order_ids,
        )
    }


def test_checker_detects_reservation_hold_mismatch() -> None:
    sku = f"checker-hold-{uuid.uuid4()}"
    reservation_id = uuid.uuid4()
    with psycopg.connect(_database_url()) as conn:
        with conn.transaction():
            _insert_inventory(conn, sku, reserved=2)
            conn.execute(
                "INSERT INTO reservations (id, customer_id, status, expires_at) "
                "VALUES (%s, 'checker', 'ACTIVE', clock_timestamp() + interval '5 minutes')",
                (reservation_id,),
            )
            conn.execute(
                "INSERT INTO reservation_holds (reservation_id, sku_id, node_id, quantity) "
                "VALUES (%s, %s, %s, 1)",
                (reservation_id, sku, f"node-{sku}"),
            )

            checks = _check(conn, {"charges": []})
            assert not checks["invariant 3"]
            raise psycopg.Rollback()

    assert not checks["invariant 3"]


def test_checker_detects_confirmed_allocation_mismatch() -> None:
    sku = f"checker-allocation-{uuid.uuid4()}"
    reservation_id = uuid.uuid4()
    order_id = uuid.uuid4()
    provider_key = f"pay:{order_id}"
    with psycopg.connect(_database_url()) as conn:
        with conn.transaction():
            _insert_inventory(conn, sku, sold=1)
            conn.execute(
                "INSERT INTO reservations (id, customer_id, status, expires_at) "
                "VALUES (%s, 'checker', 'CONFIRMED', clock_timestamp())",
                (reservation_id,),
            )
            conn.execute(
                "INSERT INTO orders (id, reservation_id, customer_id, status) "
                "VALUES (%s, %s, 'checker', 'CONFIRMED')",
                (order_id, reservation_id),
            )
            conn.execute(
                "INSERT INTO order_lines (order_id, sku_id, quantity) VALUES (%s, %s, 2)",
                (order_id, sku),
            )
            conn.execute(
                "INSERT INTO allocations (order_id, sku_id, node_id, quantity) "
                "VALUES (%s, %s, %s, 1)",
                (order_id, sku, f"node-{sku}"),
            )
            conn.execute(
                "INSERT INTO payments (order_id, provider_key, amount_cents, status) "
                "VALUES (%s, %s, 500, 'CHARGED')",
                (order_id, provider_key),
            )

            checks = _check(
                conn,
                {"charges": [{"key": provider_key, "amount_cents": 500}]},
                payment_order_ids=[order_id],
            )
            assert checks["invariant 3"]
            assert checks["invariant 6"]
            raise psycopg.Rollback()

    assert not checks["invariant 4"]


def test_checker_detects_payment_ledger_mismatch() -> None:
    sku = f"checker-ledger-{uuid.uuid4()}"
    reservation_id = uuid.uuid4()
    order_id = uuid.uuid4()
    provider_key = f"pay:{order_id}"
    with psycopg.connect(_database_url()) as conn:
        with conn.transaction():
            _insert_inventory(conn, sku)
            conn.execute(
                "INSERT INTO reservations (id, customer_id, status, expires_at) "
                "VALUES (%s, 'checker', 'CONFIRMED', clock_timestamp())",
                (reservation_id,),
            )
            conn.execute(
                "INSERT INTO orders (id, reservation_id, customer_id, status) "
                "VALUES (%s, %s, 'checker', 'CONFIRMED')",
                (order_id, reservation_id),
            )
            conn.execute(
                "INSERT INTO payments (order_id, provider_key, amount_cents, status) "
                "VALUES (%s, %s, 500, 'CHARGED')",
                (order_id, provider_key),
            )

            checks = _check(conn, {"charges": []}, payment_order_ids=[order_id])
            assert checks["invariant 3"]
            assert checks["invariant 4"]
            raise psycopg.Rollback()

    assert not checks["invariant 6"]
