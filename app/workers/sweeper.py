import asyncio
import logging
import random

import psycopg

from app.config import Settings
from app.db.pool import configure_session


logger = logging.getLogger(__name__)
SWEEP_INTERVAL_S = 1.0
SWEEP_BATCH_SIZE = 100


async def _sweep_expired_batch(
    conn: psycopg.AsyncConnection,
    batch_size: int = SWEEP_BATCH_SIZE,
) -> int:
    async with conn.transaction():
        cursor = await conn.execute(
            """
            SELECT ik.scope, ik.key, ik.resource_id
            FROM idempotency_keys AS ik
            JOIN reservations AS r ON r.id = ik.resource_id
            WHERE ik.scope = 'reservation'
              AND r.status = 'ACTIVE'
            ORDER BY r.expires_at, r.id, ik.scope, ik.key
            LIMIT %s
            FOR NO KEY UPDATE OF ik SKIP LOCKED
            """,
            (batch_size,),
        )
        candidates = await cursor.fetchall()
        reservation_ids = sorted({row[2] for row in candidates})
        if not reservation_ids:
            return 0

        cursor = await conn.execute(
            """
            SELECT id
            FROM reservations
            WHERE id = ANY(%s) AND status = 'ACTIVE'
            ORDER BY id
            FOR NO KEY UPDATE SKIP LOCKED
            """,
            (reservation_ids,),
        )
        locked_ids = [row[0] for row in await cursor.fetchall()]
        if not locked_ids:
            return 0

        cursor = await conn.execute(
            """
            SELECT id
            FROM reservations
            WHERE id = ANY(%s)
              AND status = 'ACTIVE'
              AND expires_at <= clock_timestamp()
            ORDER BY id
            """,
            (locked_ids,),
        )
        expired_ids = [row[0] for row in await cursor.fetchall()]
        if not expired_ids:
            return 0

        cursor = await conn.execute(
            """
            SELECT b.sku_id, b.node_id
            FROM inventory_balances AS b
            WHERE EXISTS (
                SELECT 1
                FROM reservation_holds AS h
                WHERE h.reservation_id = ANY(%s)
                  AND h.sku_id = b.sku_id
                  AND h.node_id = b.node_id
            )
            ORDER BY b.sku_id, b.node_id
            FOR NO KEY UPDATE
            """,
            (expired_ids,),
        )
        locked_balances = await cursor.fetchall()

        cursor = await conn.execute(
            """
            SELECT sku_id, node_id, sum(quantity)::bigint
            FROM reservation_holds
            WHERE reservation_id = ANY(%s)
            GROUP BY sku_id, node_id
            ORDER BY sku_id, node_id
            """,
            (expired_ids,),
        )
        hold_totals = await cursor.fetchall()
        if len(locked_balances) != len(hold_totals):
            raise RuntimeError("reservation holds reference missing inventory balances")

        for sku_id, node_id, quantity in hold_totals:
            cursor = await conn.execute(
                """
                UPDATE inventory_balances
                SET available = available + %s,
                    reserved = reserved - %s
                WHERE sku_id = %s AND node_id = %s AND reserved >= %s
                """,
                (quantity, quantity, sku_id, node_id, quantity),
            )
            if cursor.rowcount != 1:
                raise RuntimeError(
                    f"could not release reserved inventory for {sku_id} at {node_id}"
                )

        cursor = await conn.execute(
            """
            UPDATE reservations
            SET status = 'EXPIRED'
            WHERE id = ANY(%s) AND status = 'ACTIVE'
            """,
            (expired_ids,),
        )
        if cursor.rowcount != len(expired_ids):
            raise RuntimeError("reservation state changed while releasing expired holds")
        return len(expired_ids)


async def sweep_expired_batch(
    conn: psycopg.AsyncConnection,
    batch_size: int = SWEEP_BATCH_SIZE,
) -> int:
    for attempt in range(3):
        try:
            return await _sweep_expired_batch(conn, batch_size)
        except psycopg.Error as exc:
            if exc.sqlstate not in {"40P01", "55P03"} or attempt == 2:
                raise
            await asyncio.sleep(random.uniform(0.005, 0.025))
    raise RuntimeError("unreachable sweeper retry state")


async def run_sweeper(settings: Settings, stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    while not stop_event.is_set():
        started = loop.time()
        try:
            async with await psycopg.AsyncConnection.connect(settings.database_url) as conn:
                await configure_session(conn, settings)
                released = await sweep_expired_batch(conn)
            if released:
                logger.info("expired reservations released count=%s", released)
        except psycopg.Error:
            logger.exception("reservation sweeper database operation failed")

        wait_s = max(0.0, SWEEP_INTERVAL_S - (loop.time() - started))
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=wait_s)
        except TimeoutError:
            pass
