import asyncio
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from typing import Any
import uuid

import httpx
import psycopg
import pytest

from harness.invariant_checker import check_invariants


FAULT_CASES = (
    ("after_tx1", "PAYMENT_FAILED", "RELEASED", "VOID", "FAILED", 402, 0),
    ("during_payment_call", "CONFIRMED", "CONFIRMED", "CHARGED", "COMPLETED", 201, 1),
    ("after_tx2", "CONFIRMED", "CONFIRMED", "CHARGED", "COMPLETED", 201, 1),
    (
        "inside_tx3_before_commit",
        "CONFIRMED",
        "CONFIRMED",
        "CHARGED",
        "COMPLETED",
        201,
        1,
    ),
)


def _database_url() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://inventory:inventory@localhost:5432/inventory",
    )


def _payment_url() -> str:
    return os.environ.get("PAYMENT_URL", "http://localhost:8001")


def _app_2_url() -> str:
    app_2 = os.environ.get("APP_2_URL")
    if not app_2:
        pytest.skip("APP_2_URL must point to the surviving replica")
    return app_2


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _start_fault_replica(fault_point: str) -> tuple[subprocess.Popen[bytes], str]:
    port = _free_port()
    env = os.environ.copy()
    env.update(
        {
            "REPLICA_ID": "app-1",
            "CHECKOUT_TEST_FAULT_POINT": fault_point,
            "DB_POOL_MIN_SIZE": "2",
            "DB_POOL_MAX_SIZE": "15",
            "DB_POOL_TIMEOUT_S": "30.0",
            "DB_HEALTH_POOL_MAX_SIZE": "2",
            "DB_HEALTH_POOL_TIMEOUT_S": "2.0",
            "DB_LOCK_TIMEOUT_MS": "2000",
            "DB_STATEMENT_TIMEOUT_MS": "5000",
            "DB_IDLE_IN_TX_TIMEOUT_MS": "5000",
            "LOG_LEVEL": "INFO",
        }
    )
    repository_root = Path(__file__).resolve().parents[1]
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "0.0.0.0",
            "--port",
            str(port),
        ],
        cwd=repository_root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return process, f"http://127.0.0.1:{port}"


async def _wait_for_replica(process: subprocess.Popen[bytes], base_url: str) -> None:
    deadline = asyncio.get_running_loop().time() + 20
    async with httpx.AsyncClient(base_url=base_url, timeout=1) as client:
        while asyncio.get_running_loop().time() < deadline:
            if process.poll() is not None:
                raise AssertionError(
                    f"fault replica exited during startup with {process.returncode}"
                )
            try:
                response = await client.get("/healthz")
                if response.status_code == 200:
                    return
            except httpx.RequestError:
                pass
            await asyncio.sleep(0.1)
    raise AssertionError("fault replica did not become healthy")


async def _set_payment_mode(mode: str, *, response_delay_s: float = 0.0) -> None:
    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        response = await client.post(
            "/admin/config",
            json={"mode": mode, "response_delay_s": response_delay_s},
        )
    assert response.status_code == 200


async def _seed_stock(sku: str) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO sku_prices (sku_id, price_cents) VALUES (%s, 100)",
                (sku,),
            )
            await conn.execute(
                "INSERT INTO inventory_balances "
                "(sku_id, node_id, physical_initial, available) "
                "VALUES (%s, 'W1', 1, 1)",
                (sku,),
            )


async def _state(key: str) -> tuple[Any, ...] | None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        cursor = await conn.execute(
            """
            SELECT ik.status, ik.response_code, ik.response_body, o.id,
                   o.status, r.status, p.status, s.state, s.lease_version,
                   b.available, b.reserved, b.sold,
                   (SELECT count(*) FROM orders o2
                    WHERE o2.reservation_id = r.id),
                   (SELECT count(*) FROM allocations a
                    WHERE a.order_id = o.id)
            FROM idempotency_keys ik
            JOIN orders o ON o.id = ik.resource_id
            JOIN reservations r ON r.id = o.reservation_id
            JOIN payments p ON p.order_id = o.id
            JOIN sagas s ON s.order_id = o.id
            JOIN inventory_balances b ON b.sku_id = (
                SELECT sku_id FROM order_lines WHERE order_id = o.id
            ) AND b.node_id = 'W1'
            WHERE ik.scope = 'checkout' AND ik.key = %s
            """,
            (key,),
        )
        return await cursor.fetchone()


async def _wait_for_recovery(
    key: str,
    expected_order_status: str,
) -> tuple[object, ...]:
    deadline = asyncio.get_running_loop().time() + 50
    while asyncio.get_running_loop().time() < deadline:
        row = await _state(key)
        if (
            row is not None
            and row[0] == "COMPLETED"
            and row[4] == expected_order_status
            and row[7] in {"COMPLETED", "FAILED"}
        ):
            return row
        await asyncio.sleep(0.25)
    raise AssertionError(f"saga did not recover: last state was {row!r}")


async def _assert_invariants(order_id: uuid.UUID) -> None:
    async with httpx.AsyncClient(base_url=_payment_url()) as client:
        response = await client.get("/admin/ledger")
    assert response.status_code == 200
    with psycopg.connect(_database_url()) as conn:
        results = check_invariants(
            conn,
            response.json(),
            drained=True,
            payment_order_ids=[order_id],
        )
    assert all(result.passed for result in results), results


async def _require_compose_replica1_stopped() -> None:
    app_1_url = os.environ.get("APP_1_URL")
    if not app_1_url:
        return
    async with httpx.AsyncClient(base_url=app_1_url, timeout=1) as client:
        try:
            await client.get("/healthz")
        except httpx.RequestError:
            return
    pytest.skip(
        "stop the Compose app-1 container so app-2 is the only recovery worker"
    )


async def _cleanup(sku: str, key: str, provider_key: str) -> None:
    async with await psycopg.AsyncConnection.connect(_database_url()) as conn:
        async with conn.transaction():
            cursor = await conn.execute(
                """
                SELECT o.id, o.reservation_id, p.provider_key
                FROM idempotency_keys ik
                LEFT JOIN orders o ON o.id = ik.resource_id
                LEFT JOIN payments p ON p.order_id = o.id
                WHERE ik.scope = 'checkout' AND ik.key = %s
                """,
                (key,),
            )
            row = await cursor.fetchone()
            order_id = row[0] if row is not None else None
            reservation_id = row[1] if row is not None else None
            if not provider_key and row is not None:
                provider_key = row[2] or ""
            if order_id is not None:
                await conn.execute(
                    "DELETE FROM allocation_explanations WHERE order_id = %s",
                    (order_id,),
                )
                await conn.execute(
                    "DELETE FROM allocations WHERE order_id = %s",
                    (order_id,),
                )
                await conn.execute("DELETE FROM sagas WHERE order_id = %s", (order_id,))
                await conn.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
                await conn.execute(
                    "DELETE FROM order_lines WHERE order_id = %s",
                    (order_id,),
                )
                await conn.execute("DELETE FROM orders WHERE id = %s", (order_id,))
            if provider_key:
                await conn.execute(
                    "DELETE FROM mock_payment.charges WHERE provider_key = %s",
                    (provider_key,),
                )
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope = 'checkout' AND key = %s",
                (key,),
            )
            await conn.execute(
                "DELETE FROM reservation_holds WHERE sku_id = %s",
                (sku,),
            )
            if reservation_id is not None:
                await conn.execute(
                    "DELETE FROM reservations WHERE id = %s",
                    (reservation_id,),
                )
            await conn.execute(
                "DELETE FROM inventory_balances WHERE sku_id = %s",
                (sku,),
            )
            await conn.execute("DELETE FROM sku_prices WHERE sku_id = %s", (sku,))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    (
        "fault_point",
        "order_status",
        "reservation_status",
        "payment_status",
        "saga_state",
        "response_code",
        "expected_charges",
    ),
    FAULT_CASES,
)
async def test_replica_crash_is_recovered_by_survivor(
    fault_point: str,
    order_status: str,
    reservation_status: str,
    payment_status: str,
    saga_state: str,
    response_code: int,
    expected_charges: int,
) -> None:
    app_2_url = _app_2_url()
    await _require_compose_replica1_stopped()
    sku = f"fault-{uuid.uuid4()}"
    key = f"fault-checkout-{uuid.uuid4()}"
    provider_key = ""
    process: subprocess.Popen[bytes] | None = None
    await _seed_stock(sku)
    await _set_payment_mode(
        "success",
        response_delay_s=10.0 if fault_point == "during_payment_call" else 0.0,
    )

    try:
        process, app_1_url = _start_fault_replica(fault_point)
        await _wait_for_replica(process, app_1_url)
        body = {
            "customer_id": "fault-test",
            "customer_location": {"latitude": 37.0, "longitude": -122.0},
            "items": [{"sku_id": sku, "qty": 1}],
        }
        async with httpx.AsyncClient(base_url=app_1_url, timeout=15) as client:
            with pytest.raises(httpx.RequestError):
                await client.post(
                    "/checkout",
                    headers={"Idempotency-Key": key},
                    json=body,
                )

        assert await asyncio.to_thread(process.wait, 15) == 137
        initial = await _state(key)
        assert initial is not None
        order_id = initial[3]
        provider_key = f"pay:{order_id}"
        assert initial[0] == "IN_PROGRESS"

        async with httpx.AsyncClient(base_url=app_2_url, timeout=5) as survivor:
            health = await survivor.get("/healthz")
            assert health.status_code == 200
            assert health.json()["replica_id"] == "app-2"
            terminal = await _wait_for_recovery(key, order_status)

        assert terminal[0] == "COMPLETED"
        assert terminal[1] == response_code
        assert json.loads(terminal[2])["status"] == order_status
        assert terminal[4] == order_status
        assert terminal[5] == reservation_status
        assert terminal[6] == payment_status
        assert terminal[7] == saga_state
        assert terminal[8] >= 2
        assert terminal[12] == 1
        assert terminal[13] == expected_charges
        assert terminal[10] == 0
        if order_status == "CONFIRMED":
            assert (terminal[9], terminal[11]) == (0, 1)
        else:
            assert (terminal[9], terminal[11]) == (1, 0)

        async with httpx.AsyncClient(base_url=_payment_url()) as payment:
            status = await payment.get(f"/charges/{provider_key}")
            ledger_response = await payment.get("/admin/ledger")
        assert status.status_code == 200
        assert status.json()["status"] == payment_status
        charges = [
            charge
            for charge in ledger_response.json()["charges"]
            if charge["key"] == provider_key
        ]
        assert len(charges) == expected_charges
        await _assert_invariants(order_id)
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            await asyncio.to_thread(process.wait, 10)
        await _set_payment_mode("default")
        await _cleanup(sku, key, provider_key)
