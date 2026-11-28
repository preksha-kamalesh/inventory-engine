import asyncio
import hashlib
import json
import logging
import os
import random
import uuid
from collections import Counter
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Sequence, TypeVar

import httpx
import psycopg
from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import Response
from pydantic import BaseModel, ConfigDict, Field
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.api.reservations import ReservationItem
from app.config import Settings
from app.domain.allocator import (
    AllocationResult,
    Hold,
    StockRow,
    allocate,
    distance_stock_rows,
    plan_reservation,
)


logger = logging.getLogger(__name__)
router = APIRouter()
IDEMPOTENCY_SCOPE = "checkout"
LOCK_RETRIES = 3
IDEMPOTENCY_POLL_INTERVAL_S = 0.1
IDEMPOTENCY_POLL_ATTEMPTS = 200
SAGA_LEASE_S = 10
TEST_FAULT_POINT_ENV = "CHECKOUT_TEST_FAULT_POINT"
TEST_FAULT_POINTS = frozenset(
    {
        "after_tx1",
        "during_payment_call",
        "after_tx2",
        "inside_tx3_before_commit",
    }
)
T = TypeVar("T")


def validate_test_fault_point() -> None:
    configured = os.environ.get(TEST_FAULT_POINT_ENV)
    if configured and configured not in TEST_FAULT_POINTS:
        raise ValueError(
            f"{TEST_FAULT_POINT_ENV} must be one of "
            f"{', '.join(sorted(TEST_FAULT_POINTS))}"
        )


def _exit_at_test_fault(point: str) -> None:
    if os.environ.get(TEST_FAULT_POINT_ENV) == point:
        os._exit(137)


async def _exit_during_test_payment_call(
    payment_client: httpx.AsyncClient,
    provider_key: str,
) -> None:
    while True:
        response = await payment_client.get(f"/charges/{provider_key}")
        if response.status_code == 200:
            status = response.json().get("status")
            if status not in {"NOT_FOUND", "PENDING"}:
                os._exit(137)
        await asyncio.sleep(0.01)


class ExistingReservationCheckout(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reservation_id: uuid.UUID
    customer_location: dict[str, Any] | None = None


class DirectCheckout(BaseModel):
    model_config = ConfigDict(extra="forbid")

    customer_id: str = Field(min_length=1)
    customer_location: dict[str, Any] | None = None
    items: list[ReservationItem] = Field(min_length=1)


CheckoutRequest = ExistingReservationCheckout | DirectCheckout


class CheckoutRejected(Exception):
    def __init__(self, error: str, resource_id: uuid.UUID | None = None) -> None:
        super().__init__(error)
        self.error = error
        self.resource_id = resource_id


class StockChanged(Exception):
    pass


class LeaseLost(Exception):
    pass


@dataclass(frozen=True)
class CheckoutStart:
    order_id: uuid.UUID
    reservation_id: uuid.UUID
    amount_cents: int
    lease_owner: str
    lease_version: int


@dataclass(frozen=True)
class AllocationSnapshot:
    demand: dict[str, int]
    old_holds: tuple[tuple[str, str, int], ...]
    result: AllocationResult | None


def _json_text(body: dict[str, Any]) -> str:
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False)


def _response(body: str, status_code: int) -> Response:
    return Response(content=body, status_code=status_code, media_type="application/json")


def _error_response(status_code: int, code: str) -> Response:
    return _response(_json_text({"error": code}), status_code)


def _checkout_hash(body: CheckoutRequest) -> str:
    if isinstance(body, ExistingReservationCheckout):
        canonical: dict[str, Any] = {
            "reservation_id": str(body.reservation_id),
            "customer_location": body.customer_location,
        }
    else:
        canonical = {
            "customer_id": body.customer_id,
            "customer_location": body.customer_location,
            "items": sorted(
                ({"sku_id": item.sku_id, "qty": item.qty} for item in body.items),
                key=lambda item: (item["sku_id"], item["qty"]),
            ),
        }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _demand(items: list[ReservationItem]) -> dict[str, int]:
    totals: Counter[str] = Counter()
    for item in items:
        totals[item.sku_id] += item.qty
    return dict(totals)


async def _run_transaction(
    pool: AsyncConnectionPool,
    operation: Callable[[psycopg.AsyncConnection], Awaitable[T]],
) -> T:
    for attempt in range(LOCK_RETRIES):
        try:
            async with pool.connection() as conn:
                return await operation(conn)
        except psycopg.Error as exc:
            if exc.sqlstate not in {"40P01", "55P03"} or attempt == LOCK_RETRIES - 1:
                logger.exception("checkout database transaction failed")
                raise HTTPException(status_code=503, detail="Checkout database transaction failed") from exc
            await asyncio.sleep(random.uniform(0.005, 0.025))
    raise RuntimeError("unreachable checkout transaction retry state")


async def _lookup_idempotency(
    pool: AsyncConnectionPool,
    key: str,
) -> tuple[str, str, int | None, str | None] | None:
    async with pool.connection() as conn:
        cursor = await conn.execute(
            "SELECT request_hash, status, response_code, response_body "
            "FROM idempotency_keys WHERE scope = %s AND key = %s",
            (IDEMPOTENCY_SCOPE, key),
        )
        return await cursor.fetchone()


def _completed_response(
    row: tuple[str, str, int | None, str | None],
    request_hash: str,
) -> Response | None:
    stored_hash, status, response_code, response_body = row
    if stored_hash != request_hash:
        return _error_response(422, "IDEMPOTENCY_KEY_REUSED")
    if status != "COMPLETED":
        return None
    if response_code is None or response_body is None:
        raise HTTPException(status_code=503, detail="Checkout result is incomplete")
    return _response(response_body, response_code)


async def _poll_checkout_response(
    pool: AsyncConnectionPool,
    key: str,
    request_hash: str,
) -> Response:
    for _ in range(IDEMPOTENCY_POLL_ATTEMPTS):
        await asyncio.sleep(IDEMPOTENCY_POLL_INTERVAL_S)
        row = await _lookup_idempotency(pool, key)
        if row is not None:
            response = _completed_response(row, request_hash)
            if response is not None:
                return response
    return _error_response(409, "IDEMPOTENCY_IN_PROGRESS")


async def _store_response(
    conn: psycopg.AsyncConnection,
    key: str,
    resource_id: uuid.UUID | None,
    status_code: int,
    response_body: str,
) -> None:
    cursor = await conn.execute(
        "UPDATE idempotency_keys SET status = 'COMPLETED', resource_id = %s, "
        "response_code = %s, response_body = %s, updated_at = clock_timestamp() "
        "WHERE scope = %s AND key = %s",
        (resource_id, status_code, response_body, IDEMPOTENCY_SCOPE, key),
    )
    if cursor.rowcount != 1:
        raise RuntimeError("claimed checkout idempotency key disappeared")


async def _mark_in_progress(
    conn: psycopg.AsyncConnection,
    key: str,
    order_id: uuid.UUID,
) -> None:
    cursor = await conn.execute(
        "UPDATE idempotency_keys SET status = 'IN_PROGRESS', resource_id = %s, "
        "response_code = NULL, response_body = NULL, updated_at = clock_timestamp() "
        "WHERE scope = %s AND key = %s",
        (order_id, IDEMPOTENCY_SCOPE, key),
    )
    if cursor.rowcount != 1:
        raise RuntimeError("claimed checkout idempotency key disappeared")


async def _read_stock(
    conn: psycopg.AsyncConnection,
    sku_ids: list[str],
    customer_location: dict[str, Any] | None = None,
) -> list[StockRow]:
    cursor = await conn.execute(
        """
        SELECT b.sku_id, b.node_id, b.available, n.latitude, n.longitude
        FROM inventory_balances AS b
        LEFT JOIN fulfillment_nodes AS n ON n.node_id = b.node_id
        WHERE b.sku_id = ANY(%s)
        ORDER BY b.sku_id, b.node_id
        """,
        (sku_ids,),
    )
    try:
        return distance_stock_rows(await cursor.fetchall(), customer_location)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def _lock_plan_stock(
    conn: psycopg.AsyncConnection,
    plan: tuple[Hold, ...],
    customer_location: dict[str, Any] | None,
) -> list[StockRow]:
    cursor = await conn.execute(
        """
        SELECT b.sku_id, b.node_id, b.available, n.latitude, n.longitude
        FROM inventory_balances AS b
        LEFT JOIN fulfillment_nodes AS n ON n.node_id = b.node_id
        WHERE (b.sku_id, b.node_id) IN (
            SELECT * FROM unnest(%s::text[], %s::text[])
        )
        ORDER BY b.sku_id, b.node_id
        FOR NO KEY UPDATE OF b
        """,
        ([hold.sku_id for hold in plan], [hold.node_id for hold in plan]),
    )
    try:
        return distance_stock_rows(await cursor.fetchall(), customer_location)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def _lock_all_cart_stock(
    conn: psycopg.AsyncConnection,
    sku_ids: list[str],
    customer_location: dict[str, Any] | None,
) -> list[StockRow]:
    cursor = await conn.execute(
        """
        SELECT b.sku_id, b.node_id, b.available, n.latitude, n.longitude
        FROM inventory_balances AS b
        LEFT JOIN fulfillment_nodes AS n ON n.node_id = b.node_id
        WHERE b.sku_id = ANY(%s)
        ORDER BY b.sku_id, b.node_id
        FOR NO KEY UPDATE OF b
        """,
        (sku_ids,),
    )
    try:
        return distance_stock_rows(await cursor.fetchall(), customer_location)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def _price_amount(
    conn: psycopg.AsyncConnection,
    demand: dict[str, int],
) -> int:
    cursor = await conn.execute(
        "SELECT sku_id, price_cents FROM sku_prices WHERE sku_id = ANY(%s)",
        (sorted(demand),),
    )
    prices = dict(await cursor.fetchall())
    if prices.keys() != demand.keys():
        missing = sorted(demand.keys() - prices.keys())
        raise CheckoutRejected(f"SKU_PRICE_NOT_FOUND:{','.join(missing)}")
    amount_cents = sum(prices[sku_id] * quantity for sku_id, quantity in demand.items())
    if amount_cents > 2_147_483_647:
        raise CheckoutRejected("ORDER_AMOUNT_TOO_LARGE")
    return amount_cents


async def _create_order_records(
    conn: psycopg.AsyncConnection,
    order_id: uuid.UUID,
    reservation_id: uuid.UUID,
    customer_id: str,
    customer_location: dict[str, Any] | None,
    demand: dict[str, int],
    amount_cents: int,
    settings: Settings,
) -> None:
    await conn.execute(
        "INSERT INTO orders (id, reservation_id, customer_id, customer_location) "
        "VALUES (%s, %s, %s, %s)",
        (
            order_id,
            reservation_id,
            customer_id,
            Jsonb(customer_location) if customer_location is not None else None,
        ),
    )
    for sku_id, quantity in sorted(demand.items()):
        await conn.execute(
            "INSERT INTO order_lines (order_id, sku_id, quantity) VALUES (%s, %s, %s)",
            (order_id, sku_id, quantity),
        )
    await conn.execute(
        "INSERT INTO payments (order_id, provider_key, amount_cents) VALUES (%s, %s, %s)",
        (order_id, f"pay:{order_id}", amount_cents),
    )
    await conn.execute(
        """
        INSERT INTO sagas (order_id, lease_owner, lease_until, lease_version)
        VALUES (%s, %s, clock_timestamp() + make_interval(secs => %s), 1)
        """,
        (order_id, settings.replica_id, SAGA_LEASE_S),
    )


async def _apply_holds(
    conn: psycopg.AsyncConnection,
    reservation_id: uuid.UUID,
    plan: tuple[Hold, ...],
) -> None:
    for hold in plan:
        cursor = await conn.execute(
            "UPDATE inventory_balances "
            "SET available = available - %s, reserved = reserved + %s "
            "WHERE sku_id = %s AND node_id = %s AND available >= %s",
            (hold.quantity, hold.quantity, hold.sku_id, hold.node_id, hold.quantity),
        )
        if cursor.rowcount != 1:
            raise StockChanged()
        await conn.execute(
            "INSERT INTO reservation_holds (reservation_id, sku_id, node_id, quantity) "
            "VALUES (%s, %s, %s, %s)",
            (reservation_id, hold.sku_id, hold.node_id, hold.quantity),
        )


async def _create_direct_checkout(
    conn: psycopg.AsyncConnection,
    key: str,
    body: DirectCheckout,
    demand: dict[str, int],
    plan: tuple[Hold, ...],
    lock_all: bool,
    settings: Settings,
) -> CheckoutStart:
    amount_cents = await _price_amount(conn, demand)
    reservation_id = uuid.uuid4()
    await conn.execute(
        """
        INSERT INTO reservations
            (id, customer_id, customer_location, status, expires_at)
        VALUES (%s, %s, %s, 'CHECKOUT_LOCKED',
                clock_timestamp() + make_interval(secs => %s))
        """,
        (
            reservation_id,
            body.customer_id,
            Jsonb(body.customer_location) if body.customer_location is not None else None,
            settings.reservation_ttl_s,
        ),
    )
    order_id = uuid.uuid4()
    await _create_order_records(
        conn,
        order_id,
        reservation_id,
        body.customer_id,
        body.customer_location,
        demand,
        amount_cents,
        settings,
    )
    locked_rows = (
        await _lock_all_cart_stock(
            conn,
            sorted(demand),
            body.customer_location,
        )
        if lock_all
        else await _lock_plan_stock(conn, plan, body.customer_location)
    )
    locked_plan = plan_reservation(demand, locked_rows)
    if locked_plan is None:
        raise StockChanged()
    await _apply_holds(conn, reservation_id, locked_plan)
    await _mark_in_progress(conn, key, order_id)
    return CheckoutStart(
        order_id,
        reservation_id,
        amount_cents,
        settings.replica_id,
        1,
    )


async def _create_reservation_checkout(
    conn: psycopg.AsyncConnection,
    key: str,
    body: ExistingReservationCheckout,
    settings: Settings,
) -> CheckoutStart:
    cursor = await conn.execute(
        "SELECT customer_id, customer_location, status FROM reservations "
        "WHERE id = %s FOR NO KEY UPDATE",
        (body.reservation_id,),
    )
    reservation = await cursor.fetchone()
    if reservation is None:
        raise CheckoutRejected("RESERVATION_NOT_FOUND")

    customer_id, reservation_location, status = reservation
    if status != "ACTIVE":
        error = "RESERVATION_EXPIRED" if status == "EXPIRED" else "RESERVATION_NOT_ACTIVE"
        raise CheckoutRejected(error, body.reservation_id)

    cursor = await conn.execute(
        "SELECT expires_at <= clock_timestamp() FROM reservations WHERE id = %s",
        (body.reservation_id,),
    )
    expired = (await cursor.fetchone())[0]
    if expired:
        raise CheckoutRejected("RESERVATION_EXPIRED", body.reservation_id)

    cursor = await conn.execute(
        "UPDATE reservations SET status = 'CHECKOUT_LOCKED' "
        "WHERE id = %s AND status = 'ACTIVE'",
        (body.reservation_id,),
    )
    if cursor.rowcount != 1:
        raise CheckoutRejected("RESERVATION_NOT_ACTIVE", body.reservation_id)

    cursor = await conn.execute(
        "SELECT sku_id, node_id, quantity FROM reservation_holds "
        "WHERE reservation_id = %s ORDER BY sku_id, node_id",
        (body.reservation_id,),
    )
    holds = await cursor.fetchall()
    if not holds:
        raise CheckoutRejected("RESERVATION_EMPTY", body.reservation_id)

    totals: Counter[str] = Counter()
    for sku_id, _, quantity in holds:
        totals[sku_id] += quantity
    demand = dict(totals)
    amount_cents = await _price_amount(conn, demand)
    order_id = uuid.uuid4()
    location = (
        body.customer_location
        if body.customer_location is not None
        else reservation_location
    )
    await _create_order_records(
        conn,
        order_id,
        body.reservation_id,
        customer_id,
        location,
        demand,
        amount_cents,
        settings,
    )
    await _mark_in_progress(conn, key, order_id)
    return CheckoutStart(
        order_id,
        body.reservation_id,
        amount_cents,
        settings.replica_id,
        1,
    )


async def _start_checkout(
    pool: AsyncConnectionPool,
    key: str,
    request_hash: str,
    body: CheckoutRequest,
    initial_plan: tuple[Hold, ...] | None,
    settings: Settings,
) -> CheckoutStart | Response | None:
    async def operation(conn: psycopg.AsyncConnection) -> CheckoutStart | Response | None:
        async with conn.transaction():
            cursor = await conn.execute(
                "INSERT INTO idempotency_keys (scope, key, request_hash, status) "
                "VALUES (%s, %s, %s, 'IN_PROGRESS') "
                "ON CONFLICT (scope, key) DO NOTHING",
                (IDEMPOTENCY_SCOPE, key, request_hash),
            )
            if cursor.rowcount == 0:
                return None

            try:
                if isinstance(body, DirectCheckout):
                    if initial_plan is None:
                        raise CheckoutRejected("OUT_OF_STOCK")
                    demand = _demand(body.items)
                    plan = initial_plan
                    for _ in range(LOCK_RETRIES):
                        try:
                            async with conn.transaction():
                                started = await _create_direct_checkout(
                                    conn,
                                    key,
                                    body,
                                    demand,
                                    plan,
                                    False,
                                    settings,
                                )
                            return started
                        except StockChanged:
                            plan = plan_reservation(
                                demand,
                                await _read_stock(
                                    conn,
                                    sorted(demand),
                                    body.customer_location,
                                ),
                            )
                            if plan is None:
                                raise CheckoutRejected("OUT_OF_STOCK")
                    try:
                        async with conn.transaction():
                            return await _create_direct_checkout(
                                conn,
                                key,
                                body,
                                demand,
                                (),
                                True,
                                settings,
                            )
                    except StockChanged:
                        raise CheckoutRejected("OUT_OF_STOCK")

                async with conn.transaction():
                    return await _create_reservation_checkout(
                        conn,
                        key,
                        body,
                        settings,
                    )
            except CheckoutRejected as exc:
                response_body = _json_text({"error": exc.error})
                await _store_response(
                    conn,
                    key,
                    exc.resource_id,
                    409,
                    response_body,
                )
                return _response(response_body, 409)

    return await _run_transaction(pool, operation)


async def _lock_work_rows(
    conn: psycopg.AsyncConnection,
    start: CheckoutStart,
    key: str,
    *,
    order_statuses: tuple[str, ...] = ("PENDING",),
) -> str:
    cursor = await conn.execute(
        "SELECT request_hash FROM idempotency_keys "
        "WHERE scope = %s AND key = %s FOR NO KEY UPDATE",
        (IDEMPOTENCY_SCOPE, key),
    )
    if await cursor.fetchone() is None:
        raise RuntimeError("checkout idempotency key disappeared")

    cursor = await conn.execute(
        "SELECT status FROM reservations WHERE id = %s FOR NO KEY UPDATE",
        (start.reservation_id,),
    )
    reservation = await cursor.fetchone()
    if reservation is None:
        raise RuntimeError("checkout reservation disappeared")
    if reservation[0] != "CHECKOUT_LOCKED":
        raise LeaseLost()

    cursor = await conn.execute(
        "SELECT status FROM orders WHERE id = %s FOR NO KEY UPDATE",
        (start.order_id,),
    )
    order = await cursor.fetchone()
    if order is None:
        raise RuntimeError("checkout order disappeared")
    if order[0] not in order_statuses:
        raise LeaseLost()

    cursor = await conn.execute(
        "SELECT state, lease_owner, lease_version FROM sagas "
        "WHERE order_id = %s FOR NO KEY UPDATE",
        (start.order_id,),
    )
    saga = await cursor.fetchone()
    if (
        saga is None
        or saga[1] != start.lease_owner
        or saga[2] != start.lease_version
    ):
        raise LeaseLost()
    return saga[0]


async def _lock_payment(conn: psycopg.AsyncConnection, order_id: uuid.UUID) -> str:
    cursor = await conn.execute(
        "SELECT status FROM payments WHERE order_id = %s FOR NO KEY UPDATE",
        (order_id,),
    )
    payment = await cursor.fetchone()
    if payment is None:
        raise RuntimeError("checkout payment disappeared")
    return payment[0]


async def _update_order_status(
    conn: psycopg.AsyncConnection,
    order_id: uuid.UUID,
    status: str,
    *,
    expected_statuses: tuple[str, ...] = ("PENDING",),
) -> None:
    cursor = await conn.execute(
        "UPDATE orders SET status = %s, updated_at = clock_timestamp() "
        "WHERE id = %s AND status = ANY(%s)",
        (status, order_id, list(expected_statuses)),
    )
    if cursor.rowcount != 1:
        raise LeaseLost()


async def _update_reservation_status(
    conn: psycopg.AsyncConnection,
    reservation_id: uuid.UUID,
    status: str,
) -> None:
    cursor = await conn.execute(
        "UPDATE reservations SET status = %s "
        "WHERE id = %s AND status = 'CHECKOUT_LOCKED'",
        (status, reservation_id),
    )
    if cursor.rowcount != 1:
        raise LeaseLost()


async def _update_saga(
    conn: psycopg.AsyncConnection,
    start: CheckoutStart,
    previous_state: str,
    state: str,
    *,
    release_lease: bool = False,
    retry_delay_s: float = 1.0,
) -> None:
    cursor = await conn.execute(
        """
        UPDATE sagas
        SET state = %s,
            lease_owner = CASE WHEN %s THEN NULL ELSE lease_owner END,
            lease_until = CASE WHEN %s THEN NULL ELSE lease_until END,
            next_retry_at = CASE WHEN %s
                                 THEN clock_timestamp() + make_interval(secs => %s)
                                 ELSE NULL END,
            attempts = attempts + CASE WHEN %s THEN 1 ELSE 0 END,
            updated_at = clock_timestamp()
        WHERE order_id = %s AND lease_version = %s AND lease_owner = %s
          AND state = %s
        """,
        (
            state,
            release_lease,
            release_lease,
            state == "PAYMENT_UNKNOWN",
            retry_delay_s,
            state == "PAYMENT_UNKNOWN",
            start.order_id,
            start.lease_version,
            start.lease_owner,
            previous_state,
        ),
    )
    if cursor.rowcount != 1:
        raise LeaseLost()


async def _lock_holds_and_inventory(
    conn: psycopg.AsyncConnection,
    reservation_id: uuid.UUID,
) -> list[tuple[str, str, int]]:
    cursor = await conn.execute(
        "SELECT sku_id, node_id, quantity FROM reservation_holds "
        "WHERE reservation_id = %s ORDER BY sku_id, node_id",
        (reservation_id,),
    )
    holds = await cursor.fetchall()
    if not holds:
        raise RuntimeError("checkout reservation has no holds")

    cursor = await conn.execute(
        """
        SELECT sku_id, node_id
        FROM inventory_balances
        WHERE (sku_id, node_id) IN (
            SELECT * FROM unnest(%s::text[], %s::text[])
        )
        ORDER BY sku_id, node_id
        FOR NO KEY UPDATE
        """,
        ([row[0] for row in holds], [row[1] for row in holds]),
    )
    locked = await cursor.fetchall()
    expected = sorted({(row[0], row[1]) for row in holds})
    if locked != expected:
        raise RuntimeError("checkout holds reference missing inventory balances")
    return holds


async def _change_reserved_stock(
    conn: psycopg.AsyncConnection,
    holds: list[tuple[str, str, int]],
    operation: str,
    order_id: uuid.UUID | None = None,
) -> None:
    for sku_id, node_id, quantity in holds:
        if operation == "release":
            cursor = await conn.execute(
                """
                UPDATE inventory_balances
                SET available = available + %s, reserved = reserved - %s
                WHERE sku_id = %s AND node_id = %s AND reserved >= %s
                """,
                (quantity, quantity, sku_id, node_id, quantity),
            )
        else:
            cursor = await conn.execute(
                """
                UPDATE inventory_balances
                SET reserved = reserved - %s, sold = sold + %s
                WHERE sku_id = %s AND node_id = %s AND reserved >= %s
                """,
                (quantity, quantity, sku_id, node_id, quantity),
            )
            if cursor.rowcount == 1 and order_id is not None:
                await conn.execute(
                    "INSERT INTO allocations (order_id, sku_id, node_id, quantity) "
                    "VALUES (%s, %s, %s, %s)",
                    (order_id, sku_id, node_id, quantity),
                )
        if cursor.rowcount != 1:
            raise RuntimeError(
                f"could not {operation} reserved inventory for {sku_id} at {node_id}"
            )


async def _read_allocation_snapshot(
    conn: psycopg.AsyncConnection,
    start: CheckoutStart,
) -> AllocationSnapshot:
    cursor = await conn.execute(
        "SELECT customer_location FROM orders WHERE id = %s",
        (start.order_id,),
    )
    location_row = await cursor.fetchone()
    if location_row is None:
        raise RuntimeError("checkout order disappeared before allocation")
    customer_location = location_row[0]
    if customer_location is not None and not isinstance(customer_location, dict):
        raise RuntimeError("checkout order has an invalid customer location")

    cursor = await conn.execute(
        "SELECT sku_id, quantity FROM order_lines "
        "WHERE order_id = %s ORDER BY sku_id",
        (start.order_id,),
    )
    demand = dict(await cursor.fetchall())
    if not demand:
        raise RuntimeError("checkout order has no lines")

    cursor = await conn.execute(
        "SELECT sku_id, node_id, quantity FROM reservation_holds "
        "WHERE reservation_id = %s ORDER BY sku_id, node_id",
        (start.reservation_id,),
    )
    old_holds = tuple(await cursor.fetchall())
    if not old_holds:
        raise RuntimeError("checkout reservation has no holds")
    held_totals: Counter[str] = Counter()
    own_stock: Counter[tuple[str, str]] = Counter()
    for sku_id, node_id, quantity in old_holds:
        held_totals[sku_id] += quantity
        own_stock[(sku_id, node_id)] += quantity
    if dict(held_totals) != demand:
        raise RuntimeError("checkout reservation holds do not match its order lines")

    rows = await _read_stock(conn, sorted(demand), customer_location)
    stock_with_holds = [
        StockRow(
            row.sku_id,
            row.node_id,
            row.available + own_stock[(row.sku_id, row.node_id)],
            row.distance_m,
        )
        for row in rows
    ]
    return AllocationSnapshot(demand, old_holds, allocate(demand, stock_with_holds))


async def _lock_inventory_union(
    conn: psycopg.AsyncConnection,
    keys: set[tuple[str, str]],
) -> dict[tuple[str, str], tuple[int, int]]:
    ordered = sorted(keys)
    if not ordered:
        raise RuntimeError("allocation must lock at least one inventory row")
    cursor = await conn.execute(
        """
        SELECT b.sku_id, b.node_id, b.available, b.reserved
        FROM inventory_balances AS b
        WHERE (b.sku_id, b.node_id) IN (
            SELECT * FROM unnest(%s::text[], %s::text[])
        )
        ORDER BY b.sku_id, b.node_id
        FOR NO KEY UPDATE OF b
        """,
        ([sku_id for sku_id, _ in ordered], [node_id for _, node_id in ordered]),
    )
    rows = await cursor.fetchall()
    actual = [(row[0], row[1]) for row in rows]
    if actual != ordered:
        raise RuntimeError("allocation plan references missing inventory balances")
    return {
        (sku_id, node_id): (available, reserved)
        for sku_id, node_id, available, reserved in rows
    }


def _hold_map(
    holds: Sequence[tuple[str, str, int]],
) -> dict[tuple[str, str], int]:
    return {(sku_id, node_id): quantity for sku_id, node_id, quantity in holds}


async def _swap_reservation_holds(
    conn: psycopg.AsyncConnection,
    reservation_id: uuid.UUID,
    old_holds: tuple[tuple[str, str, int], ...],
    new_holds: tuple[Hold, ...],
    locked_rows: dict[tuple[str, str], tuple[int, int]],
) -> None:
    old_quantities = _hold_map(old_holds)
    new_quantities = {
        (hold.sku_id, hold.node_id): hold.quantity
        for hold in new_holds
    }
    union = sorted(old_quantities.keys() | new_quantities.keys())
    for sku_id, node_id in union:
        old_quantity = old_quantities.get((sku_id, node_id), 0)
        new_quantity = new_quantities.get((sku_id, node_id), 0)
        available, reserved = locked_rows[(sku_id, node_id)]
        if reserved < old_quantity:
            raise RuntimeError(
                f"reserved stock does not back existing hold for {sku_id} at {node_id}"
            )
        if available + old_quantity < new_quantity:
            raise StockChanged()
        cursor = await conn.execute(
            """
            UPDATE inventory_balances
            SET available = available + %s,
                reserved = reserved - %s
            WHERE sku_id = %s AND node_id = %s
              AND reserved >= %s
              AND available + %s >= %s
            """,
            (
                old_quantity - new_quantity,
                old_quantity - new_quantity,
                sku_id,
                node_id,
                old_quantity,
                old_quantity,
                new_quantity,
            ),
        )
        if cursor.rowcount != 1:
            raise StockChanged()

    await conn.execute(
        "DELETE FROM reservation_holds WHERE reservation_id = %s",
        (reservation_id,),
    )
    for hold in new_holds:
        await conn.execute(
            """
            INSERT INTO reservation_holds
                (reservation_id, sku_id, node_id, quantity)
            VALUES (%s, %s, %s, %s)
            """,
            (reservation_id, hold.sku_id, hold.node_id, hold.quantity),
        )


def _fallback_allocation_trace(
    result: AllocationResult | None,
    old_holds: Sequence[tuple[str, str, int]],
) -> str:
    existing_nodes = {node_id for _, node_id, _ in old_holds}
    trace = (
        json.loads(result.trace_json)
        if result is not None
        else {
            "solver_status": "NOT_RUN",
            "candidate_count": 0,
            "search_expansions": 0,
            "search_capped": False,
            "solve_time_ms": 0.0,
            "greedy_shipments": None,
            "candidates": [],
            "nearer_rejections": [],
        }
    )
    trace["fallback_to_existing_holds"] = True
    trace["reallocation"] = (
        "existing_holds_retained_after_two_contested_plans"
        if result is not None
        else "existing_holds"
    )
    trace["chosen_shipments"] = len(existing_nodes)

    candidates = trace["candidates"]
    for candidate in candidates:
        if candidate["node_id"] in existing_nodes:
            candidate["chosen"] = True
            candidate["reason"] = "existing_hold_retained"
        else:
            candidate["chosen"] = False
            candidate["reason"] = (
                f"rejected_after_contention:{candidate['reason']}"
            )

    selected_distances = [
        candidate["distance_m"]
        for candidate in candidates
        if candidate["chosen"]
    ]
    furthest_chosen_distance = max(selected_distances, default=None)
    trace["nearer_rejections"] = [
        {
            "node_id": candidate["node_id"],
            "distance_m": candidate["distance_m"],
            "reason": candidate["reason"],
        }
        for candidate in candidates
        if not candidate["chosen"]
        and furthest_chosen_distance is not None
        and candidate["distance_m"] < furthest_chosen_distance
    ]
    return _json_text(trace)


async def _finalize_paid_order_tx(
    conn: psycopg.AsyncConnection,
    start: CheckoutStart,
    key: str,
    snapshot: AllocationSnapshot | None,
    *,
    fallback_result: AllocationResult | None = None,
    store_response: bool = True,
    order_statuses: tuple[str, ...] = ("PENDING",),
) -> None:
    state = await _lock_work_rows(
        conn,
        start,
        key,
        order_statuses=order_statuses,
    )
    if state != "PAYMENT_SUCCEEDED":
        raise LeaseLost()
    if await _lock_payment(conn, start.order_id) != "CHARGED":
        raise LeaseLost()

    cursor = await conn.execute(
        "SELECT sku_id, node_id, quantity FROM reservation_holds "
        "WHERE reservation_id = %s ORDER BY sku_id, node_id",
        (start.reservation_id,),
    )
    old_holds = tuple(await cursor.fetchall())
    if not old_holds:
        raise RuntimeError("checkout reservation has no holds")

    if snapshot is None:
        locked_rows = await _lock_inventory_union(
            conn,
            {(sku_id, node_id) for sku_id, node_id, _ in old_holds},
        )
        for sku_id, node_id, quantity in old_holds:
            if locked_rows[(sku_id, node_id)][1] < quantity:
                raise RuntimeError(
                    f"reserved stock does not back existing hold for {sku_id} at {node_id}"
                )
        final_holds = old_holds
        allocation_trace = _fallback_allocation_trace(fallback_result, old_holds)
    else:
        if old_holds != snapshot.old_holds or snapshot.result is None:
            raise StockChanged()
        if snapshot.result.plan is None:
            raise StockChanged()
        new_holds = snapshot.result.plan
        new_keys = {(hold.sku_id, hold.node_id) for hold in new_holds}
        old_keys = {(sku_id, node_id) for sku_id, node_id, _ in old_holds}
        locked_rows = await _lock_inventory_union(conn, old_keys | new_keys)
        old_quantities = _hold_map(old_holds)
        for hold in new_holds:
            available, reserved = locked_rows[(hold.sku_id, hold.node_id)]
            old_quantity = old_quantities.get((hold.sku_id, hold.node_id), 0)
            if reserved < old_quantity:
                raise RuntimeError(
                    "reserved stock does not back existing hold for "
                    f"{hold.sku_id} at {hold.node_id}"
                )
            if available + old_quantity < hold.quantity:
                raise StockChanged()
        await _swap_reservation_holds(
            conn,
            start.reservation_id,
            old_holds,
            new_holds,
            locked_rows,
        )
        final_holds = tuple(
            (hold.sku_id, hold.node_id, hold.quantity)
            for hold in new_holds
        )
        allocation_trace = snapshot.result.trace_json

    await _change_reserved_stock(conn, list(final_holds), "confirm", start.order_id)
    await conn.execute(
        "INSERT INTO allocation_explanations (order_id, trace) VALUES (%s, %s)",
        (start.order_id, allocation_trace),
    )
    await _update_reservation_status(conn, start.reservation_id, "CONFIRMED")
    await _update_order_status(
        conn,
        start.order_id,
        "CONFIRMED",
        expected_statuses=order_statuses,
    )
    await _update_saga(
        conn,
        start,
        "PAYMENT_SUCCEEDED",
        "COMPLETED",
        release_lease=True,
    )
    if store_response:
        await _store_response(
            conn,
            key,
            start.order_id,
            201,
            _order_response(start, "CONFIRMED"),
        )
    _exit_at_test_fault("inside_tx3_before_commit")


def _order_response(
    start: CheckoutStart,
    status: str,
) -> str:
    return _json_text(
        {
            "order_id": str(start.order_id),
            "reservation_id": str(start.reservation_id),
            "status": status,
        }
    )


async def _record_payment_unknown(
    pool: AsyncConnectionPool,
    start: CheckoutStart,
    key: str,
) -> Response:
    response_body = _order_response(start, "PAYMENT_UNKNOWN")

    async def operation(conn: psycopg.AsyncConnection) -> Response:
        async with conn.transaction():
            await _lock_work_rows(conn, start, key)
            payment_status = await _lock_payment(conn, start.order_id)
            if payment_status != "PENDING":
                raise LeaseLost()
            cursor = await conn.execute(
                "UPDATE payments SET status = 'TIMEOUT', updated_at = clock_timestamp() "
                "WHERE order_id = %s AND status = 'PENDING'",
                (start.order_id,),
            )
            if cursor.rowcount != 1:
                raise LeaseLost()
            await _update_saga(
                conn,
                start,
                "CHARGING",
                "PAYMENT_UNKNOWN",
                release_lease=True,
            )
            await _update_order_status(conn, start.order_id, "PAYMENT_UNKNOWN")
            await _store_response(conn, key, start.order_id, 202, response_body)
        return _response(response_body, 202)

    return await _run_transaction(pool, operation)


async def _record_payment_success(
    pool: AsyncConnectionPool,
    start: CheckoutStart,
    key: str,
) -> None:
    async def operation(conn: psycopg.AsyncConnection) -> None:
        async with conn.transaction():
            await _lock_work_rows(conn, start, key)
            payment_status = await _lock_payment(conn, start.order_id)
            if payment_status != "PENDING":
                raise LeaseLost()
            cursor = await conn.execute(
                "UPDATE payments SET status = 'CHARGED', updated_at = clock_timestamp() "
                "WHERE order_id = %s AND status = 'PENDING'",
                (start.order_id,),
            )
            if cursor.rowcount != 1:
                raise LeaseLost()
            await _update_saga(conn, start, "CHARGING", "PAYMENT_SUCCEEDED")

    await _run_transaction(pool, operation)


async def _record_payment_decline(
    pool: AsyncConnectionPool,
    start: CheckoutStart,
    key: str,
) -> Response:
    response_body = _order_response(start, "PAYMENT_DECLINED")

    async def operation(conn: psycopg.AsyncConnection) -> Response:
        async with conn.transaction():
            await _lock_work_rows(conn, start, key)
            payment_status = await _lock_payment(conn, start.order_id)
            if payment_status != "PENDING":
                raise LeaseLost()
            holds = await _lock_holds_and_inventory(conn, start.reservation_id)
            await _change_reserved_stock(conn, holds, "release")
            cursor = await conn.execute(
                "UPDATE payments SET status = 'DECLINED', updated_at = clock_timestamp() "
                "WHERE order_id = %s AND status = 'PENDING'",
                (start.order_id,),
            )
            if cursor.rowcount != 1:
                raise LeaseLost()
            await _update_saga(
                conn,
                start,
                "CHARGING",
                "FAILED",
                release_lease=True,
            )
            await _update_order_status(conn, start.order_id, "PAYMENT_DECLINED")
            await _update_reservation_status(conn, start.reservation_id, "RELEASED")
            await _store_response(conn, key, start.order_id, 402, response_body)
        return _response(response_body, 402)

    return await _run_transaction(pool, operation)


async def _finalize_payment_success(
    pool: AsyncConnectionPool,
    start: CheckoutStart,
    key: str,
) -> Response:
    response_body = _order_response(start, "CONFIRMED")

    async def read_snapshot() -> AllocationSnapshot:
        async with pool.connection() as conn:
            async with conn.transaction():
                return await _read_allocation_snapshot(conn, start)

    last_snapshot: AllocationSnapshot | None = None
    for attempt in range(2):
        snapshot = await read_snapshot()
        last_snapshot = snapshot

        async def operation(conn: psycopg.AsyncConnection) -> None:
            async with conn.transaction():
                await _finalize_paid_order_tx(conn, start, key, snapshot)

        try:
            await _run_transaction(pool, operation)
            return _response(response_body, 201)
        except StockChanged:
            logger.info(
                "checkout allocation changed before finalization order_id=%s attempt=%s",
                start.order_id,
                attempt + 1,
            )

    async def fallback(conn: psycopg.AsyncConnection) -> None:
        async with conn.transaction():
            await _finalize_paid_order_tx(
                conn,
                start,
                key,
                None,
                fallback_result=last_snapshot.result if last_snapshot else None,
            )

    await _run_transaction(pool, fallback)
    return _response(response_body, 201)


async def _make_payment(
    request: Request,
    pool: AsyncConnectionPool,
    start: CheckoutStart,
    key: str,
) -> Response:
    payment_client: httpx.AsyncClient = request.app.state.payment_client
    payment_monitor: asyncio.Task[None] | None = None
    provider_key = f"pay:{start.order_id}"
    if os.environ.get(TEST_FAULT_POINT_ENV) == "during_payment_call":
        payment_monitor = asyncio.create_task(
            _exit_during_test_payment_call(payment_client, provider_key)
        )
    try:
        payment_response = await payment_client.post(
            "/charges",
            headers={"Idempotency-Key": provider_key},
            json={"amount_cents": start.amount_cents},
        )
        _exit_at_test_fault("during_payment_call")
    except httpx.TransportError:
        logger.exception("payment transport failed order_id=%s", start.order_id)
        return await _record_payment_unknown(pool, start, key)
    finally:
        if payment_monitor is not None:
            payment_monitor.cancel()

    if payment_response.status_code >= 500:
        return await _record_payment_unknown(pool, start, key)

    try:
        result = payment_response.json()
    except ValueError as exc:
        raise HTTPException(status_code=502, detail="Payment provider returned invalid JSON") from exc
    if not isinstance(result, dict):
        raise HTTPException(status_code=502, detail="Payment provider returned an invalid result")

    if payment_response.status_code == 402 and result.get("status") == "DECLINED":
        return await _record_payment_decline(pool, start, key)
    if payment_response.status_code == 200 and result.get("status") == "CHARGED":
        await _record_payment_success(pool, start, key)
        _exit_at_test_fault("after_tx2")
        return await _finalize_payment_success(pool, start, key)
    raise HTTPException(status_code=502, detail="Payment provider returned an unsupported result")


async def _plan_direct_checkout(
    pool: AsyncConnectionPool,
    demand: dict[str, int],
    customer_location: dict[str, Any] | None,
) -> tuple[Hold, ...] | None:
    async with pool.connection() as conn:
        async with conn.transaction():
            rows = await _read_stock(conn, sorted(demand), customer_location)
    return plan_reservation(demand, rows)


@router.post("/checkout")
async def checkout(
    body: CheckoutRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> Response:
    if not idempotency_key:
        return _error_response(400, "IDEMPOTENCY_KEY_REQUIRED")

    request_hash = _checkout_hash(body)
    pool: AsyncConnectionPool = request.app.state.request_pool
    settings: Settings = request.app.state.settings
    existing = await _lookup_idempotency(pool, idempotency_key)
    if existing is not None:
        response = _completed_response(existing, request_hash)
        if response is not None:
            return response
        return await _poll_checkout_response(pool, idempotency_key, request_hash)

    initial_plan = None
    if isinstance(body, DirectCheckout):
        initial_plan = await _plan_direct_checkout(
            pool,
            _demand(body.items),
            body.customer_location,
        )

    started = await _start_checkout(
        pool,
        idempotency_key,
        request_hash,
        body,
        initial_plan,
        settings,
    )
    if isinstance(started, Response):
        return started
    if started is None:
        return await _poll_checkout_response(pool, idempotency_key, request_hash)
    _exit_at_test_fault("after_tx1")
    try:
        return await _make_payment(request, pool, started, idempotency_key)
    except LeaseLost:
        return await _poll_checkout_response(pool, idempotency_key, request_hash)


@router.get("/orders/{order_id}")
async def get_order(order_id: uuid.UUID, request: Request) -> dict[str, Any]:
    async with request.app.state.request_pool.connection() as conn:
        async with conn.transaction():
            cursor = await conn.execute(
                "SELECT id, reservation_id, customer_id, status "
                "FROM orders WHERE id = %s",
                (order_id,),
            )
            order = await cursor.fetchone()
            if order is None:
                raise HTTPException(status_code=404, detail="Order not found")
            cursor = await conn.execute(
                "SELECT sku_id, quantity FROM order_lines "
                "WHERE order_id = %s ORDER BY sku_id",
                (order_id,),
            )
            items = [
                {"sku_id": sku_id, "qty": quantity}
                for sku_id, quantity in await cursor.fetchall()
            ]
    return {
        "order_id": str(order[0]),
        "reservation_id": str(order[1]),
        "customer_id": order[2],
        "status": order[3],
        "items": items,
    }


@router.get("/orders/{order_id}/allocation-explanation")
async def get_allocation_explanation(
    order_id: uuid.UUID,
    request: Request,
) -> dict[str, Any]:
    async with request.app.state.request_pool.connection() as conn:
        cursor = await conn.execute(
            """
            SELECT o.id, e.trace
            FROM orders AS o
            LEFT JOIN allocation_explanations AS e ON e.order_id = o.id
            WHERE o.id = %s
            """,
            (order_id,),
        )
        row = await cursor.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    if row[1] is None:
        raise HTTPException(
            status_code=404,
            detail="Allocation explanation not found",
        )
    try:
        explanation = json.loads(row[1])
    except json.JSONDecodeError as exc:
        raise HTTPException(
            status_code=500,
            detail="Stored allocation explanation is invalid",
        ) from exc
    if not isinstance(explanation, dict):
        raise HTTPException(
            status_code=500,
            detail="Stored allocation explanation is invalid",
        )
    return {"order_id": str(row[0]), **explanation}
