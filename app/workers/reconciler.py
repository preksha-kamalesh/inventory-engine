import asyncio
import logging
import random
from dataclasses import dataclass
from typing import Awaitable, Callable, TypeVar
import uuid

import httpx
import psycopg

from app.api.checkout import (
    AllocationSnapshot,
    CheckoutStart,
    LeaseLost,
    StockChanged,
    _change_reserved_stock,
    _finalize_paid_order_tx,
    _lock_holds_and_inventory,
    _lock_payment,
    _lock_work_rows,
    _order_response,
    _read_allocation_snapshot,
    _update_order_status,
    _update_reservation_status,
    _update_saga,
)
from app.config import Settings
from app.db.pool import configure_session


logger = logging.getLogger(__name__)
RECONCILE_INTERVAL_S = 1.0
RECONCILE_BATCH_SIZE = 100
SAGA_LEASE_S = 10
LOCK_RETRIES = 3
T = TypeVar("T")


@dataclass(frozen=True)
class SagaClaim:
    order_id: uuid.UUID
    reservation_id: uuid.UUID
    idempotency_key: str
    provider_key: str
    amount_cents: int
    lease_owner: str
    lease_version: int
    state: str
    attempts: int

    def checkout_start(self) -> CheckoutStart:
        return CheckoutStart(
            order_id=self.order_id,
            reservation_id=self.reservation_id,
            amount_cents=self.amount_cents,
            lease_owner=self.lease_owner,
            lease_version=self.lease_version,
        )


async def _transaction(
    settings: Settings,
    operation: Callable[[psycopg.AsyncConnection], Awaitable[T]],
) -> T:
    for attempt in range(LOCK_RETRIES):
        try:
            async with await psycopg.AsyncConnection.connect(
                settings.database_url
            ) as conn:
                await configure_session(conn, settings)
                async with conn.transaction():
                    return await operation(conn)
        except psycopg.Error as exc:
            if exc.sqlstate not in {"40P01", "55P03"} or attempt == LOCK_RETRIES - 1:
                raise
            await asyncio.sleep(random.uniform(0.005, 0.025))
    raise RuntimeError("unreachable reconciler retry state")


async def _claim_due_saga(
    settings: Settings,
    order_id: uuid.UUID | None = None,
) -> SagaClaim | None:
    async def operation(conn: psycopg.AsyncConnection) -> SagaClaim | None:
        cursor = await conn.execute(
            """
            SELECT ik.key, r.id, o.id, p.provider_key, p.amount_cents
            FROM sagas AS s
            JOIN orders AS o ON o.id = s.order_id
            JOIN reservations AS r ON r.id = o.reservation_id
            JOIN payments AS p ON p.order_id = o.id
            JOIN idempotency_keys AS ik
              ON ik.scope = 'checkout' AND ik.resource_id = o.id
            WHERE (
                (
                    s.state = 'PAYMENT_UNKNOWN'
                    AND COALESCE(s.next_retry_at, '-infinity'::timestamptz)
                        <= clock_timestamp()
                    AND (s.lease_owner IS NULL OR s.lease_until IS NULL
                         OR s.lease_until <= clock_timestamp())
                )
                OR (
                    s.state IN ('CHARGING', 'PAYMENT_SUCCEEDED')
                    AND (s.lease_owner IS NULL OR s.lease_until IS NULL
                         OR s.lease_until <= clock_timestamp())
                )
            )
              AND (%s::uuid IS NULL OR s.order_id = %s)
            ORDER BY COALESCE(s.next_retry_at, s.lease_until, s.updated_at),
                     s.order_id
            LIMIT 1
            """,
            (order_id, order_id),
        )
        candidate = await cursor.fetchone()
        if candidate is None:
            return None
        key, reservation_id, candidate_order_id, provider_key, amount_cents = candidate

        cursor = await conn.execute(
            """
            SELECT status, resource_id
            FROM idempotency_keys
            WHERE scope = 'checkout' AND key = %s
            FOR NO KEY UPDATE SKIP LOCKED
            """,
            (key,),
        )
        idempotency = await cursor.fetchone()
        if idempotency is None or idempotency[1] != candidate_order_id:
            return None

        cursor = await conn.execute(
            """
            SELECT status
            FROM reservations
            WHERE id = %s
            FOR NO KEY UPDATE SKIP LOCKED
            """,
            (reservation_id,),
        )
        reservation = await cursor.fetchone()
        if reservation is None:
            return None
        if reservation[0] != "CHECKOUT_LOCKED":
            raise RuntimeError("recoverable saga reservation is not checkout-locked")

        cursor = await conn.execute(
            """
            SELECT status
            FROM orders
            WHERE id = %s
            FOR NO KEY UPDATE SKIP LOCKED
            """,
            (candidate_order_id,),
        )
        order = await cursor.fetchone()
        if order is None:
            return None
        if order[0] not in {"PENDING", "PAYMENT_UNKNOWN"}:
            raise RuntimeError("recoverable saga has a terminal order")

        cursor = await conn.execute(
            """
            SELECT state, lease_owner, lease_until, next_retry_at,
                   lease_version, attempts, clock_timestamp()
            FROM sagas
            WHERE order_id = %s
            FOR NO KEY UPDATE SKIP LOCKED
            """,
            (candidate_order_id,),
        )
        saga = await cursor.fetchone()
        if saga is None:
            return None
        state, owner, lease_until, next_retry_at, version, attempts, now = saga
        lease_is_expired = owner is None or lease_until is None or lease_until <= now
        retry_is_due = next_retry_at is None or next_retry_at <= now
        if state == "PAYMENT_UNKNOWN":
            due = lease_is_expired and retry_is_due
        else:
            due = state in {"CHARGING", "PAYMENT_SUCCEEDED"} and lease_is_expired
        if not due:
            return None

        cursor = await conn.execute(
            """
            UPDATE sagas
            SET lease_owner = %s,
                lease_until = clock_timestamp() + make_interval(secs => %s),
                lease_version = lease_version + 1,
                updated_at = clock_timestamp()
            WHERE order_id = %s AND lease_version = %s
            RETURNING lease_version
            """,
            (settings.replica_id, SAGA_LEASE_S, candidate_order_id, version),
        )
        claimed = await cursor.fetchone()
        if claimed is None:
            return None
        return SagaClaim(
            candidate_order_id,
            reservation_id,
            key,
            provider_key,
            amount_cents,
            settings.replica_id,
            claimed[0],
            state,
            attempts,
        )

    return await _transaction(settings, operation)


async def _lease_is_current(
    settings: Settings,
    claim: SagaClaim,
) -> bool:
    start = claim.checkout_start()

    async def operation(conn: psycopg.AsyncConnection) -> bool:
        try:
            state = await _lock_work_rows(
                conn,
                start,
                claim.idempotency_key,
                order_statuses=("PENDING", "PAYMENT_UNKNOWN"),
            )
        except LeaseLost:
            return False
        return state in {"CHARGING", "PAYMENT_UNKNOWN", "PAYMENT_SUCCEEDED"}

    return await _transaction(settings, operation)


async def _complete_key_if_in_progress(
    conn: psycopg.AsyncConnection,
    claim: SagaClaim,
    response_code: int,
    response_body: str,
) -> None:
    cursor = await conn.execute(
        """
        UPDATE idempotency_keys
        SET status = 'COMPLETED', resource_id = %s, response_code = %s,
            response_body = %s, updated_at = clock_timestamp()
        WHERE scope = 'checkout' AND key = %s AND status = 'IN_PROGRESS'
        """,
        (claim.order_id, response_code, response_body, claim.idempotency_key),
    )
    if cursor.rowcount == 1:
        return
    cursor = await conn.execute(
        "SELECT status FROM idempotency_keys WHERE scope = 'checkout' AND key = %s",
        (claim.idempotency_key,),
    )
    row = await cursor.fetchone()
    if row is None or row[0] != "COMPLETED":
        raise RuntimeError("reconciler checkout idempotency key disappeared")


async def _record_provider_charge(
    settings: Settings,
    claim: SagaClaim,
) -> None:
    start = claim.checkout_start()

    async def operation(conn: psycopg.AsyncConnection) -> None:
        state = await _lock_work_rows(
            conn,
            start,
            claim.idempotency_key,
            order_statuses=("PENDING", "PAYMENT_UNKNOWN"),
        )
        if state == "PAYMENT_SUCCEEDED":
            return
        if state not in {"CHARGING", "PAYMENT_UNKNOWN"}:
            raise LeaseLost()
        payment_status = await _lock_payment(conn, claim.order_id)
        if payment_status in {"PENDING", "TIMEOUT"}:
            cursor = await conn.execute(
                """
                UPDATE payments
                SET status = 'CHARGED', updated_at = clock_timestamp()
                WHERE order_id = %s AND status = %s
                """,
                (claim.order_id, payment_status),
            )
            if cursor.rowcount != 1:
                raise LeaseLost()
        elif payment_status != "CHARGED":
            raise LeaseLost()
        await _update_saga(conn, start, state, "PAYMENT_SUCCEEDED")

    await _transaction(settings, operation)


async def _finalize_provider_charge(
    settings: Settings,
    claim: SagaClaim,
) -> None:
    start = claim.checkout_start()

    async def read_snapshot(conn: psycopg.AsyncConnection) -> AllocationSnapshot:
        return await _read_allocation_snapshot(conn, start)

    for attempt in range(2):
        snapshot = await _transaction(settings, read_snapshot)

        async def operation(conn: psycopg.AsyncConnection) -> None:
            await _finalize_paid_order_tx(
                conn,
                start,
                claim.idempotency_key,
                snapshot,
                store_response=False,
                order_statuses=("PENDING", "PAYMENT_UNKNOWN"),
            )
            await _complete_key_if_in_progress(
                conn,
                claim,
                201,
                _order_response(start, "CONFIRMED"),
            )

        try:
            await _transaction(settings, operation)
            return
        except StockChanged:
            logger.info(
                "reconciler allocation changed before finalization order_id=%s attempt=%s",
                claim.order_id,
                attempt + 1,
            )

    async def fallback(conn: psycopg.AsyncConnection) -> None:
        await _finalize_paid_order_tx(
            conn,
            start,
            claim.idempotency_key,
            None,
            store_response=False,
            order_statuses=("PENDING", "PAYMENT_UNKNOWN"),
        )
        await _complete_key_if_in_progress(
            conn,
            claim,
            201,
            _order_response(start, "CONFIRMED"),
        )

    await _transaction(settings, fallback)


async def _release_unpaid_order(
    settings: Settings,
    claim: SagaClaim,
    payment_status: str,
    order_status: str,
) -> None:
    start = claim.checkout_start()
    response_body = _order_response(start, order_status)

    async def operation(conn: psycopg.AsyncConnection) -> None:
        state = await _lock_work_rows(
            conn,
            start,
            claim.idempotency_key,
            order_statuses=("PENDING", "PAYMENT_UNKNOWN"),
        )
        if state not in {"CHARGING", "PAYMENT_UNKNOWN"}:
            raise LeaseLost()
        current_payment = await _lock_payment(conn, claim.order_id)
        if payment_status == "DECLINED":
            allowed_payments = {"PENDING", "TIMEOUT", "DECLINED"}
        else:
            allowed_payments = {"PENDING", "TIMEOUT", "CHARGED", "VOID"}
        if current_payment not in allowed_payments:
            raise LeaseLost()
        holds = await _lock_holds_and_inventory(conn, claim.reservation_id)
        await _change_reserved_stock(conn, holds, "release")
        cursor = await conn.execute(
            """
            UPDATE payments
            SET status = %s, updated_at = clock_timestamp()
            WHERE order_id = %s AND status = %s
            """,
            (payment_status, claim.order_id, current_payment),
        )
        if cursor.rowcount != 1:
            raise LeaseLost()
        await _update_saga(
            conn,
            start,
            state,
            "FAILED",
            release_lease=True,
        )
        await _update_order_status(
            conn,
            claim.order_id,
            order_status,
            expected_statuses=("PENDING", "PAYMENT_UNKNOWN"),
        )
        await _update_reservation_status(conn, claim.reservation_id, "RELEASED")
        await _complete_key_if_in_progress(conn, claim, 402, response_body)

    await _transaction(settings, operation)


def _retry_delay(attempts: int) -> float:
    base = min(15.0, float(2 ** min(max(attempts - 1, 0), 4)))
    return random.uniform(base / 2, base)


async def _defer_claim(
    settings: Settings,
    claim: SagaClaim,
    reason: str,
) -> None:
    start = claim.checkout_start()
    retry_delay = _retry_delay(claim.attempts)

    async def operation(conn: psycopg.AsyncConnection) -> None:
        state = await _lock_work_rows(
            conn,
            start,
            claim.idempotency_key,
            order_statuses=("PENDING", "PAYMENT_UNKNOWN"),
        )
        if state == "CHARGING":
            payment_status = await _lock_payment(conn, claim.order_id)
            if payment_status == "PENDING":
                cursor = await conn.execute(
                    """
                    UPDATE payments
                    SET status = 'TIMEOUT', updated_at = clock_timestamp()
                    WHERE order_id = %s AND status = 'PENDING'
                    """,
                    (claim.order_id,),
                )
                if cursor.rowcount != 1:
                    raise LeaseLost()
            elif payment_status != "TIMEOUT":
                raise LeaseLost()
            await _update_order_status(
                conn,
                claim.order_id,
                "PAYMENT_UNKNOWN",
                expected_statuses=("PENDING",),
            )
        elif state != "PAYMENT_UNKNOWN":
            raise LeaseLost()
        await _update_saga(
            conn,
            start,
            state,
            "PAYMENT_UNKNOWN",
            release_lease=True,
            retry_delay_s=retry_delay,
        )
        await _complete_key_if_in_progress(
            conn,
            claim,
            202,
            _order_response(start, "PAYMENT_UNKNOWN"),
        )

    try:
        await _transaction(settings, operation)
        logger.warning(
            "payment reconciliation deferred order_id=%s retry_in_s=%.3f reason=%s",
            claim.order_id,
            retry_delay,
            reason,
        )
    except LeaseLost:
        logger.info("payment reconciliation lease lost order_id=%s", claim.order_id)


async def _process_claimed_saga(
    settings: Settings,
    claim: SagaClaim,
    payment_client: httpx.AsyncClient,
) -> None:
    if claim.state == "PAYMENT_SUCCEEDED":
        try:
            await _finalize_provider_charge(settings, claim)
        except LeaseLost:
            logger.info("payment reconciliation lease lost order_id=%s", claim.order_id)
        return

    try:
        response = await payment_client.get(f"/charges/{claim.provider_key}")
        response.raise_for_status()
        result = response.json()
        if not isinstance(result, dict):
            raise ValueError("payment provider status is not an object")
        provider_status = result.get("status")

        if provider_status == "CHARGED":
            await _record_provider_charge(settings, claim)
            await _finalize_provider_charge(settings, claim)
            return
        if provider_status == "DECLINED":
            await _release_unpaid_order(
                settings,
                claim,
                "DECLINED",
                "PAYMENT_DECLINED",
            )
            return
        if provider_status == "VOID":
            await _release_unpaid_order(
                settings,
                claim,
                "VOID",
                "PAYMENT_FAILED",
            )
            return
        if provider_status not in {"NOT_FOUND", "PENDING"}:
            raise ValueError(f"unsupported provider status: {provider_status!r}")

        if not await _lease_is_current(settings, claim):
            logger.info("payment reconciliation lease lost order_id=%s", claim.order_id)
            return
        void_response = await payment_client.post(
            f"/charges/{claim.provider_key}/void"
        )
        void_result = void_response.json()
        if void_response.status_code == 409 and isinstance(void_result, dict):
            if void_result.get("status") == "ALREADY_CHARGED":
                await _record_provider_charge(settings, claim)
                await _finalize_provider_charge(settings, claim)
                return
        else:
            void_response.raise_for_status()
            if isinstance(void_result, dict) and void_result.get("status") == "VOID":
                await _release_unpaid_order(
                    settings,
                    claim,
                    "VOID",
                    "PAYMENT_FAILED",
                )
                return
        raise ValueError("payment provider returned an unsupported void result")
    except (httpx.HTTPError, ValueError) as exc:
        await _defer_claim(settings, claim, str(exc))
    except LeaseLost:
        logger.info("payment reconciliation lease lost order_id=%s", claim.order_id)


async def reconcile_due_sagas_once(
    settings: Settings,
    payment_client: httpx.AsyncClient | None = None,
    batch_size: int = RECONCILE_BATCH_SIZE,
) -> int:
    if payment_client is not None:
        return await _reconcile_batch(settings, payment_client, batch_size)
    async with httpx.AsyncClient(
        base_url=settings.payment_url,
        timeout=3.0,
    ) as client:
        return await _reconcile_batch(settings, client, batch_size)


async def _reconcile_batch(
    settings: Settings,
    payment_client: httpx.AsyncClient,
    batch_size: int,
) -> int:
    processed = 0
    for _ in range(batch_size):
        claim = await _claim_due_saga(settings)
        if claim is None:
            break
        processed += 1
        await _process_claimed_saga(settings, claim, payment_client)
    return processed


async def run_reconciler(settings: Settings, stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    async with httpx.AsyncClient(
        base_url=settings.payment_url,
        timeout=3.0,
    ) as payment_client:
        while not stop_event.is_set():
            started = loop.time()
            try:
                processed = await reconcile_due_sagas_once(
                    settings,
                    payment_client,
                )
                if processed:
                    logger.info("sagas reconciled count=%s", processed)
            except psycopg.Error:
                logger.exception("saga reconciler database operation failed")

            wait_s = max(0.0, RECONCILE_INTERVAL_S - (loop.time() - started))
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=wait_s)
            except TimeoutError:
                pass
