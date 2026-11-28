import asyncio
import hashlib
import json
import logging
import random
import uuid
from collections import Counter
from datetime import datetime
from typing import Any

import psycopg
from fastapi import APIRouter, Header, HTTPException, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.domain.allocator import Hold, StockRow, distance_stock_rows, plan_reservation


logger = logging.getLogger(__name__)
router = APIRouter()
IDEMPOTENCY_SCOPE = "reservation"
LOCK_RETRIES = 3


class ReservationItem(BaseModel):
    sku_id: str = Field(min_length=1)
    qty: int = Field(gt=0)


class ReservationRequest(BaseModel):
    customer_id: str = Field(min_length=1)
    customer_location: dict[str, Any] | None = None
    items: list[ReservationItem] = Field(min_length=1)


class StockChanged(Exception):
    pass


def _json_text(body: dict[str, Any]) -> str:
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False)


def _response(body: str, status_code: int) -> Response:
    return Response(content=body, status_code=status_code, media_type="application/json")


def _error_response(status_code: int, code: str) -> Response:
    return _response(_json_text({"error": code}), status_code)


def _request_hash(body: ReservationRequest) -> str:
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


def _demand(body: ReservationRequest) -> dict[str, int]:
    totals: Counter[str] = Counter()
    for item in body.items:
        totals[item.sku_id] += item.qty
    return dict(totals)


async def _read_idempotency(
    conn: psycopg.AsyncConnection,
    key: str,
) -> tuple[str, int | None, str | None] | None:
    cursor = await conn.execute(
        "SELECT request_hash, response_code, response_body "
        "FROM idempotency_keys WHERE scope = %s AND key = %s",
        (IDEMPOTENCY_SCOPE, key),
    )
    return await cursor.fetchone()


def _replay_or_conflict(
    row: tuple[str, int | None, str | None],
    request_hash: str,
) -> Response:
    stored_hash, status_code, response_body = row
    if stored_hash != request_hash:
        return _error_response(422, "IDEMPOTENCY_KEY_REUSED")
    if status_code is None or response_body is None:
        raise HTTPException(status_code=503, detail="Reservation result is incomplete")
    return _response(response_body, status_code)


async def _read_stock(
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
        """,
        (sku_ids,),
    )
    try:
        return distance_stock_rows(await cursor.fetchall(), customer_location)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def _claim_idempotency_key(
    conn: psycopg.AsyncConnection,
    key: str,
    request_hash: str,
) -> Response | None:
    cursor = await conn.execute(
        "INSERT INTO idempotency_keys (scope, key, request_hash) "
        "VALUES (%s, %s, %s) ON CONFLICT (scope, key) DO NOTHING",
        (IDEMPOTENCY_SCOPE, key, request_hash),
    )
    if cursor.rowcount == 1:
        return None
    row = await _read_idempotency(conn, key)
    if row is None:
        raise RuntimeError("conflicting idempotency key disappeared")
    return _replay_or_conflict(row, request_hash)


async def _store_response(
    conn: psycopg.AsyncConnection,
    key: str,
    reservation_id: uuid.UUID | None,
    status_code: int,
    response_body: str,
) -> None:
    cursor = await conn.execute(
        "UPDATE idempotency_keys SET status = 'COMPLETED', resource_id = %s, "
        "response_code = %s, response_body = %s, updated_at = clock_timestamp() "
        "WHERE scope = %s AND key = %s",
        (reservation_id, status_code, response_body, IDEMPOTENCY_SCOPE, key),
    )
    if cursor.rowcount != 1:
        raise RuntimeError("claimed idempotency key disappeared before completion")


async def _lock_chosen_stock(
    conn: psycopg.AsyncConnection,
    plan: tuple[Hold, ...],
    customer_location: dict[str, Any] | None,
) -> list[StockRow]:
    sku_ids = [hold.sku_id for hold in plan]
    node_ids = [hold.node_id for hold in plan]
    cursor = await conn.execute(
        """
        SELECT b.sku_id, b.node_id, b.available, n.latitude, n.longitude
        FROM inventory_balances AS b
        LEFT JOIN fulfillment_nodes AS n ON n.node_id = b.node_id
        WHERE (b.sku_id, b.node_id) IN
          (SELECT * FROM unnest(%s::text[], %s::text[]))
        ORDER BY b.sku_id, b.node_id
        FOR NO KEY UPDATE OF b
        """,
        (sku_ids, node_ids),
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


async def _create_reservation(
    conn: psycopg.AsyncConnection,
    reservation_id: uuid.UUID,
    body: ReservationRequest,
    ttl_seconds: int,
) -> datetime:
    cursor = await conn.execute(
        "INSERT INTO reservations "
        "(id, customer_id, customer_location, expires_at) "
        "VALUES (%s, %s, %s, clock_timestamp() + make_interval(secs => %s)) "
        "RETURNING expires_at",
        (
            reservation_id,
            body.customer_id,
            Jsonb(body.customer_location) if body.customer_location is not None else None,
            ttl_seconds,
        ),
    )
    return (await cursor.fetchone())[0]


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


async def _finish_reservation(
    conn: psycopg.AsyncConnection,
    key: str,
    request_hash: str,
    body: ReservationRequest,
    demand: dict[str, int],
    initial_plan: tuple[Hold, ...],
    customer_location: dict[str, Any] | None,
    ttl_seconds: int,
) -> Response:
    async with conn.transaction():
        replay = await _claim_idempotency_key(conn, key, request_hash)
        if replay is not None:
            return replay

        current_plan = initial_plan
        sku_ids = sorted(demand)
        for _ in range(LOCK_RETRIES):
            try:
                async with conn.transaction():
                    reservation_id = uuid.uuid4()
                    expires_at = await _create_reservation(
                        conn,
                        reservation_id,
                        body,
                        ttl_seconds,
                    )
                    locked_rows = await _lock_chosen_stock(
                        conn,
                        current_plan,
                        customer_location,
                    )
                    locked_plan = plan_reservation(demand, locked_rows)
                    if locked_plan is None:
                        raise StockChanged()
                    await _apply_holds(conn, reservation_id, locked_plan)
                    response_body = _json_text(
                        {
                            "reservation_id": str(reservation_id),
                            "status": "ACTIVE",
                            "expires_at": expires_at.isoformat(),
                        }
                    )
                    await _store_response(
                        conn,
                        key,
                        reservation_id,
                        201,
                        response_body,
                    )
                    return _response(response_body, 201)
            except StockChanged:
                current_plan = plan_reservation(
                    demand,
                    await _read_stock(conn, sku_ids, customer_location),
                )
                if current_plan is None:
                    response_body = _json_text({"error": "OUT_OF_STOCK"})
                    await _store_response(conn, key, None, 409, response_body)
                    return _response(response_body, 409)

        try:
            async with conn.transaction():
                reservation_id = uuid.uuid4()
                expires_at = await _create_reservation(
                    conn,
                    reservation_id,
                    body,
                    ttl_seconds,
                )
                locked_rows = await _lock_all_cart_stock(
                    conn,
                    sku_ids,
                    customer_location,
                )
                final_plan = plan_reservation(demand, locked_rows)
                if final_plan is None:
                    raise StockChanged()
                await _apply_holds(conn, reservation_id, final_plan)
                response_body = _json_text(
                    {
                        "reservation_id": str(reservation_id),
                        "status": "ACTIVE",
                        "expires_at": expires_at.isoformat(),
                    }
                )
                await _store_response(conn, key, reservation_id, 201, response_body)
                return _response(response_body, 201)
        except StockChanged:
            response_body = _json_text({"error": "OUT_OF_STOCK"})
            await _store_response(conn, key, None, 409, response_body)
            return _response(response_body, 409)


async def _record_out_of_stock(
    conn: psycopg.AsyncConnection,
    key: str,
    request_hash: str,
) -> Response:
    async with conn.transaction():
        replay = await _claim_idempotency_key(conn, key, request_hash)
        if replay is not None:
            return replay
        response_body = _json_text({"error": "OUT_OF_STOCK"})
        await _store_response(conn, key, None, 409, response_body)
        return _response(response_body, 409)


async def _record_out_of_stock_with_retries(
    pool: AsyncConnectionPool,
    key: str,
    request_hash: str,
) -> Response:
    for attempt in range(LOCK_RETRIES):
        try:
            async with pool.connection() as conn:
                return await _record_out_of_stock(conn, key, request_hash)
        except psycopg.Error as exc:
            if exc.sqlstate not in {"40P01", "55P03"}:
                raise
            if attempt + 1 == LOCK_RETRIES:
                logger.error(
                    "out-of-stock idempotency transaction exhausted retries sqlstate=%s",
                    exc.sqlstate,
                )
                raise HTTPException(
                    status_code=503,
                    detail="Could not store reservation result",
                ) from exc
            await asyncio.sleep(random.uniform(0.005, 0.025))
    raise RuntimeError("unreachable out-of-stock retry state")


@router.post("/reservations")
async def create_reservation(
    body: ReservationRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> Response:
    if not idempotency_key:
        return _error_response(400, "IDEMPOTENCY_KEY_REQUIRED")

    request_hash = _request_hash(body)
    demand = _demand(body)
    sku_ids = sorted(demand)
    pool = request.app.state.request_pool
    ttl_seconds = request.app.state.settings.reservation_ttl_s

    async with pool.connection() as conn:
        async with conn.transaction():
            existing = await _read_idempotency(conn, idempotency_key)
            if existing is not None:
                return _replay_or_conflict(existing, request_hash)
            stock_rows = await _read_stock(conn, sku_ids, body.customer_location)

    plan = plan_reservation(demand, stock_rows)
    if plan is None:
        return await _record_out_of_stock_with_retries(
            pool,
            idempotency_key,
            request_hash,
        )

    for attempt in range(LOCK_RETRIES):
        try:
            async with pool.connection() as conn:
                return await _finish_reservation(
                    conn,
                    idempotency_key,
                    request_hash,
                    body,
                    demand,
                    plan,
                    body.customer_location,
                    ttl_seconds,
                )
        except psycopg.Error as exc:
            if exc.sqlstate not in {"40P01", "55P03"}:
                raise
            if attempt + 1 == LOCK_RETRIES:
                logger.error(
                    "reservation transaction exhausted lock retries sqlstate=%s",
                    exc.sqlstate,
                )
                raise HTTPException(
                    status_code=503,
                    detail="Reservation could not acquire inventory locks",
                ) from exc
            await asyncio.sleep(random.uniform(0.005, 0.025))
            async with pool.connection() as conn:
                async with conn.transaction():
                    stock_rows = await _read_stock(
                        conn,
                        sku_ids,
                        body.customer_location,
                    )
            plan = plan_reservation(demand, stock_rows)
            if plan is None:
                return await _record_out_of_stock_with_retries(
                    pool,
                    idempotency_key,
                    request_hash,
                )


@router.get("/inventory")
async def get_inventory(
    request: Request,
    sku_id: str | None = Query(default=None),
    node_id: str | None = Query(default=None),
) -> dict[str, list[dict[str, Any]]]:
    clauses = []
    params: list[str] = []
    if sku_id is not None:
        clauses.append("sku_id = %s")
        params.append(sku_id)
    if node_id is not None:
        clauses.append("node_id = %s")
        params.append(node_id)
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    async with request.app.state.request_pool.connection() as conn:
        cursor = await conn.execute(
            "SELECT sku_id, node_id, physical_initial, safety_stock, initial_sellable, "
            "available, reserved, sold FROM inventory_balances"
            f"{where} ORDER BY sku_id, node_id",
            params,
        )
        rows = await cursor.fetchall()
    return {
        "items": [
            {
                "sku_id": row[0],
                "node_id": row[1],
                "physical_initial": row[2],
                "safety_stock": row[3],
                "initial_sellable": row[4],
                "available": row[5],
                "reserved": row[6],
                "sold": row[7],
            }
            for row in rows
        ]
    }
