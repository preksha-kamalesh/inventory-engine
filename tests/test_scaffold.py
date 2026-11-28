from dataclasses import replace
from datetime import datetime, timedelta, timezone
import asyncio
import json
import logging
import os
import time
import uuid

import httpx
import psycopg
from psycopg import errors
import pytest

from app.config import load_settings
from app.db.pool import create_request_pool
from app.main import JsonLogFormatter, create_app


def _database_url() -> str:
    return load_settings().database_url


def test_json_log_formatter_includes_replica_id() -> None:
    formatter = JsonLogFormatter("app-test-1")
    record = logging.LogRecord(
        name="app.main",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="hello %s",
        args=("world",),
        exc_info=None,
    )
    rendered = formatter.format(record)
    parsed = json.loads(rendered)
    assert parsed["replica_id"] == "app-test-1"
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "app.main"
    assert parsed["message"] == "hello world"
    assert "timestamp" in parsed


def test_reservation_ttl_setting_defaults_and_reads_environment(monkeypatch) -> None:
    monkeypatch.delenv("RESERVATION_TTL_S", raising=False)
    assert load_settings().reservation_ttl_s == 300

    monkeypatch.setenv("RESERVATION_TTL_S", "45")
    assert load_settings().reservation_ttl_s == 45


@pytest.mark.asyncio
async def test_schema_tables_and_indexes_exist() -> None:
    expected_tables = {
        "sku_prices",
        "inventory_balances",
        "reservations",
        "reservation_holds",
        "orders",
        "order_lines",
        "sagas",
        "payments",
        "allocations",
        "allocation_explanations",
        "idempotency_keys",
    }
    expected_indexes = {
        "idx_reservations_active_expires",
        "idx_sagas_recoverable",
        "idx_idem_keys_resource",
    }
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public'"
            )
            tables = {row[0] for row in await cur.fetchall()}
            assert expected_tables.issubset(tables)

            await cur.execute(
                "SELECT indexname FROM pg_indexes WHERE schemaname = 'public'"
            )
            indexes = {row[0] for row in await cur.fetchall()}
            assert expected_indexes.issubset(indexes)


@pytest.mark.asyncio
async def test_initial_sellable_generated_column() -> None:
    sku_a = f"sku-{uuid.uuid4()}"
    sku_b = f"sku-{uuid.uuid4()}"
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO inventory_balances "
                "(sku_id, node_id, physical_initial, safety_stock, available) "
                "VALUES (%s, 'W1', 10, 3, 7), (%s, 'S7', 2, 5, 0)",
                (sku_a, sku_b),
            )
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT sku_id, initial_sellable FROM inventory_balances "
                    "WHERE sku_id = ANY(%s) ORDER BY sku_id",
                    ([sku_a, sku_b],),
                )
                rows = dict(await cur.fetchall())
            assert rows[sku_a] == 7
            assert rows[sku_b] == 0
            raise psycopg.Rollback()


@pytest.mark.asyncio
async def test_database_rejects_negative_stock() -> None:
    sku = f"neg-{uuid.uuid4()}"
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        # Reject negative counts on INSERT and verify the exact constraint name
        bad_inserts = [
            (-1, 0, 0, 0, 0, "chk_physical_gte_0"),
            (5, -1, 6, 0, 0, "chk_safety_gte_0"),
            (5, 0, -1, 6, 0, "chk_available_gte_0"),
            (5, 0, 6, -1, 0, "chk_reserved_gte_0"),
            (5, 0, 6, 0, -1, "chk_sold_gte_0"),
        ]
        for phys, safety, avail, resv, sold, expected_constraint in bad_inserts:
            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "INSERT INTO inventory_balances "
                        "(sku_id, node_id, physical_initial, safety_stock, available, reserved, sold) "
                        "VALUES (%s, 'W1', %s, %s, %s, %s, %s)",
                        (sku, phys, safety, avail, resv, sold),
                    )
            assert exc_info.value.diag.constraint_name == expected_constraint

        # Reject UPDATE driving available, reserved, or sold negative
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO inventory_balances "
                "(sku_id, node_id, physical_initial, safety_stock, available, reserved, sold) "
                "VALUES (%s, 'W1', 5, 0, 1, 2, 2)",
                (sku,),
            )

            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE inventory_balances "
                        "SET available = available - 2, reserved = reserved + 2 "
                        "WHERE sku_id = %s AND node_id = 'W1'",
                        (sku,),
                    )
            assert exc_info.value.diag.constraint_name == "chk_available_gte_0"

            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE inventory_balances "
                        "SET reserved = reserved - 3, available = available + 3 "
                        "WHERE sku_id = %s AND node_id = 'W1'",
                        (sku,),
                    )
            assert exc_info.value.diag.constraint_name == "chk_reserved_gte_0"

            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE inventory_balances "
                        "SET sold = sold - 3, available = available + 3 "
                        "WHERE sku_id = %s AND node_id = 'W1'",
                        (sku,),
                    )
            assert exc_info.value.diag.constraint_name == "chk_sold_gte_0"

            raise psycopg.Rollback()


@pytest.mark.asyncio
async def test_database_rejects_broken_conservation() -> None:
    sku = f"cons-{uuid.uuid4()}"
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        # Reject INSERT where sold + reserved + available != initial_sellable
        bad_conservation_inserts = [
            (10, 2, 9, 0, 0),   # 9 != 8 (too high)
            (10, 2, 7, 0, 0),   # 7 != 8 (too low)
            (3, 5, 1, 0, 0),    # 1 != GREATEST(0, 3-5) = 0
        ]
        for phys, safety, avail, resv, sold in bad_conservation_inserts:
            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "INSERT INTO inventory_balances "
                        "(sku_id, node_id, physical_initial, safety_stock, available, reserved, sold) "
                        "VALUES (%s, 'W1', %s, %s, %s, %s, %s)",
                        (sku, phys, safety, avail, resv, sold),
                    )
            assert exc_info.value.diag.constraint_name == "chk_conservation"

        # Reject UPDATE that breaks conservation or breaches safety stock
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO inventory_balances "
                "(sku_id, node_id, physical_initial, safety_stock, available, reserved, sold) "
                "VALUES (%s, 'S7', 3, 2, 1, 0, 0)",
                (sku,),
            )

            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE inventory_balances SET available = available + 1 "
                        "WHERE sku_id = %s AND node_id = 'S7'",
                        (sku,),
                    )
            assert exc_info.value.diag.constraint_name == "chk_conservation"

            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE inventory_balances SET reserved = reserved + 1 "
                        "WHERE sku_id = %s AND node_id = 'S7'",
                        (sku,),
                    )
            assert exc_info.value.diag.constraint_name == "chk_conservation"

            with pytest.raises(errors.CheckViolation) as exc_info:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE inventory_balances SET sold = 2, available = 0 "
                        "WHERE sku_id = %s AND node_id = 'S7'",
                        (sku,),
                    )
            assert exc_info.value.diag.constraint_name in (
                "chk_conservation",
                "chk_safety_floor",
            )

            raise psycopg.Rollback()


@pytest.mark.asyncio
async def test_domain_constraints_on_related_tables() -> None:
    sku = f"rel-{uuid.uuid4()}"
    res_id = uuid.uuid4()
    order_id = uuid.uuid4()
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=5)

    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO inventory_balances "
                "(sku_id, node_id, physical_initial, safety_stock, available) "
                "VALUES (%s, 'W1', 10, 0, 10)",
                (sku,),
            )
            await conn.execute(
                "INSERT INTO reservations (id, customer_id, status, expires_at) "
                "VALUES (%s, 'cust-1', 'ACTIVE', %s)",
                (res_id, expires_at),
            )
            await conn.execute(
                "INSERT INTO orders (id, reservation_id, customer_id, status) "
                "VALUES (%s, %s, 'cust-1', 'PENDING')",
                (order_id, res_id),
            )

            with pytest.raises(errors.CheckViolation):
                async with conn.transaction():
                    await conn.execute(
                        "INSERT INTO reservation_holds (reservation_id, sku_id, node_id, quantity) "
                        "VALUES (%s, %s, 'W1', 0)",
                        (res_id, sku),
                    )

            with pytest.raises(errors.CheckViolation):
                async with conn.transaction():
                    await conn.execute(
                        "INSERT INTO sagas (order_id, state, lease_version) "
                        "VALUES (%s, 'CHARGING', 0)",
                        (order_id,),
                    )

            await conn.execute(
                "INSERT INTO payments (order_id, provider_key, amount_cents, status) "
                "VALUES (%s, %s, 1500, 'PENDING')",
                (order_id, f"pay:{order_id}"),
            )

            with pytest.raises(errors.UniqueViolation):
                async with conn.transaction():
                    await conn.execute(
                        "INSERT INTO payments (order_id, provider_key, amount_cents, status) "
                        "VALUES (%s, %s, 1500, 'PENDING')",
                        (order_id, f"pay:other-{order_id}"),
                    )

            raise psycopg.Rollback()


@pytest.mark.asyncio
async def test_pool_applies_session_timeouts() -> None:
    settings = load_settings()
    pool = create_request_pool(settings)
    await pool.open(wait=True, timeout=settings.db_pool_timeout_s)
    try:
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT name, setting, unit FROM pg_settings "
                    "WHERE name = ANY(%s)",
                    (
                        [
                            "lock_timeout",
                            "statement_timeout",
                            "idle_in_transaction_session_timeout",
                        ],
                    ),
                )
                rows = {name: (setting, unit) for name, setting, unit in await cur.fetchall()}

        assert rows["lock_timeout"] == (str(settings.db_lock_timeout_ms), "ms")
        assert rows["statement_timeout"] == (str(settings.db_statement_timeout_ms), "ms")
        assert rows["idle_in_transaction_session_timeout"] == (
            str(settings.db_idle_in_tx_timeout_ms),
            "ms",
        )
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_healthz_does_not_wait_on_request_pool() -> None:
    settings = replace(
        load_settings(),
        replica_id="isolated-health-test",
        db_pool_min_size=1,
        db_pool_max_size=1,
        db_pool_timeout_s=5.0,
        db_health_pool_max_size=1,
        db_health_pool_timeout_s=2.0,
    )
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        # Saturate the entire 1-connection request pool and queue another waiter behind it
        async with app.state.request_pool.connection() as held_conn:
            await held_conn.execute("SELECT 1")

            started = asyncio.Event()

            async def _queued_waiter() -> None:
                started.set()
                async with app.state.request_pool.connection() as c:
                    await c.execute("SELECT 1")

            waiter = asyncio.create_task(_queued_waiter())
            await started.wait()
            await asyncio.sleep(0)  # yield so waiter blocks on pool semaphore
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    start = time.monotonic()
                    resp = await client.get("/healthz")
                    elapsed = time.monotonic() - start
                    assert resp.status_code == 200
                    assert resp.json() == {"status": "ok", "replica_id": "isolated-health-test"}
                    assert elapsed < 1.0
            finally:
                waiter.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiter


@pytest.mark.asyncio
async def test_request_pool_recovers_after_stale_connections_are_dropped() -> None:
    app_1 = create_app(
        replace(
            load_settings(),
            replica_id="pool-recovery-1",
            db_pool_min_size=1,
            db_pool_max_size=2,
            db_pool_timeout_s=5.0,
        )
    )
    app_2 = create_app(
        replace(
            load_settings(),
            replica_id="pool-recovery-2",
            db_pool_min_size=1,
            db_pool_max_size=2,
            db_pool_timeout_s=5.0,
        )
    )
    async with app_1.router.lifespan_context(app_1), app_2.router.lifespan_context(app_2):
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_1),
                base_url="http://app-1",
            ) as c1,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_2),
                base_url="http://app-2",
            ) as c2,
        ):
            assert (await c1.get("/inventory")).status_code == 200
            assert (await c2.get("/inventory")).status_code == 200

            async with await psycopg.AsyncConnection.connect(_database_url()) as admin:
                await admin.execute(
                    "SELECT pg_terminate_backend(pid) "
                    "FROM pg_stat_activity "
                    "WHERE datname = current_database() AND pid <> pg_backend_pid()"
                )

            for client in (c1, c2):
                resp = await client.get("/inventory")
                assert resp.status_code == 200


@pytest.mark.asyncio
async def test_live_replicas_and_haproxy_healthz() -> None:
    app_url = os.environ.get("APP_URL")
    app_1_url = os.environ.get("APP_1_URL")
    app_2_url = os.environ.get("APP_2_URL")
    if not (app_url and app_1_url and app_2_url):
        pytest.skip("APP_URL / APP_1_URL / APP_2_URL not set")

    async with httpx.AsyncClient(timeout=5.0) as client:
        r1 = await client.get(f"{app_1_url}/healthz")
        r2 = await client.get(f"{app_2_url}/healthz")
        assert r1.status_code == 200
        assert r1.json() == {"status": "ok", "replica_id": "app-1"}
        assert r2.status_code == 200
        assert r2.json() == {"status": "ok", "replica_id": "app-2"}

        seen_replicas: set[str] = set()
        for _ in range(10):
            resp = await client.get(f"{app_url}/healthz")
            assert resp.status_code == 200
            body = resp.json()
            assert body["status"] == "ok"
            seen_replicas.add(body["replica_id"])

        assert seen_replicas == {"app-1", "app-2"}
