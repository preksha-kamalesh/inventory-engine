import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
import json
import os
import random
from typing import Any

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
import psycopg
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field


FORCED_OUTCOMES = {
    "success",
    "decline",
    "timeout_charged",
    "timeout_not_charged",
    "late_charge",
    "unreachable",
}
DEFAULT_DATABASE_URL = "postgresql://inventory:inventory@localhost:5432/inventory"
PROVIDER_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS mock_payment.charges (
    provider_key TEXT PRIMARY KEY,
    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
    status TEXT NOT NULL CHECK (
        status IN ('CHARGED', 'DECLINED', 'NOT_FOUND', 'PENDING', 'VOID')
    ),
    response_code INTEGER NOT NULL,
    response_body TEXT NOT NULL,
    charged_at TIMESTAMPTZ,
    CHECK ((status = 'CHARGED') = (charged_at IS NOT NULL))
)
"""


@dataclass(frozen=True)
class Charge:
    amount_cents: int
    status: str
    response_code: int
    response_body: dict[str, Any]


class ChargeRequest(BaseModel):
    amount_cents: int = Field(gt=0)


class ConfigRequest(BaseModel):
    mode: str = "default"
    late_charge_delay_s: float = Field(default=1.0, ge=0, le=60)
    response_delay_s: float = Field(default=0.0, ge=0, le=60)


class PaymentState:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.late_tasks: dict[str, asyncio.Task[None]] = {}
        self.mode = "default"
        self.late_charge_delay_s = 1.0
        self.response_delay_s = 0.0
        self.random = random.Random()

    def choose_default_outcome(self) -> str:
        draw = self.random.random()
        if draw < 0.15:
            return "decline"
        if draw < 0.20:
            return (
                "timeout_charged"
                if self.random.random() < 0.5
                else "timeout_not_charged"
            )
        return "success"


def _charge_from_row(row: tuple[Any, ...]) -> Charge:
    return Charge(
        amount_cents=row[1],
        status=row[2],
        response_code=row[3],
        response_body=json.loads(row[4]),
    )


def _response_body_text(body: dict[str, Any]) -> str:
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False)


def create_app(database_url: str | None = None) -> FastAPI:
    db_url = database_url or os.environ.get(
        "DATABASE_URL",
        DEFAULT_DATABASE_URL,
    )
    pool = AsyncConnectionPool(
        conninfo=db_url,
        min_size=1,
        max_size=15,
        open=False,
    )
    state = PaymentState()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await pool.open(wait=True, timeout=30)
        try:
            async with pool.connection(timeout=30) as conn:
                await conn.execute("CREATE SCHEMA IF NOT EXISTS mock_payment")
                await conn.execute(PROVIDER_TABLE_SQL)
            app.state.payment_pool = pool
            yield
        finally:
            pending = [task for task in state.late_tasks.values() if not task.done()]
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            await pool.close()

    app = FastAPI(title="Inventory Mock Payment Provider", lifespan=lifespan)
    app.state.payment_state = state

    async def select_charge(
        conn: psycopg.AsyncConnection,
        key: str,
        *,
        for_update: bool,
    ) -> tuple[Any, ...] | None:
        lock_clause = " FOR UPDATE" if for_update else ""
        cursor = await conn.execute(
            "SELECT provider_key, amount_cents, status, response_code, "
            "response_body FROM mock_payment.charges "
            "WHERE provider_key = %s" + lock_clause,
            (key,),
        )
        return await cursor.fetchone()

    async def late_charge(key: str, delay_s: float) -> None:
        await asyncio.sleep(delay_s)
        async with pool.connection(timeout=30) as conn:
            async with conn.transaction():
                row = await select_charge(conn, key, for_update=True)
                if row is None or row[2] != "PENDING":
                    return
                await conn.execute(
                    "UPDATE mock_payment.charges "
                    "SET status = 'CHARGED', charged_at = clock_timestamp() "
                    "WHERE provider_key = %s AND status = 'PENDING'",
                    (key,),
                )

    @app.post("/charges")
    async def post_charge(
        body: ChargeRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Any:
        if not idempotency_key:
            raise HTTPException(status_code=400, detail="Idempotency-Key is required")

        schedule_late_charge = False
        response_delay_s = 0.0
        async with pool.connection(timeout=30) as conn:
            async with conn.transaction():
                row = await select_charge(conn, idempotency_key, for_update=True)
                if row is not None:
                    charge = _charge_from_row(row)
                else:
                    async with state.lock:
                        using_default = state.mode == "default"
                        outcome = (
                            state.choose_default_outcome()
                            if using_default
                            else state.mode
                        )
                        late_delay_s = state.late_charge_delay_s
                        response_delay_s = state.response_delay_s
                        if outcome == "unreachable":
                            raise HTTPException(
                                status_code=503,
                                detail="Provider unreachable",
                            )

                    status = "NOT_FOUND"
                    response_code = 504
                    response_body = {
                        "key": idempotency_key,
                        "status": "UNKNOWN",
                    }
                    charged = False
                    if outcome == "success":
                        status = "CHARGED"
                        response_code = 200
                        response_body["status"] = "CHARGED"
                        charged = True
                    elif outcome == "decline":
                        status = "DECLINED"
                        response_code = 402
                        response_body["status"] = "DECLINED"
                    elif outcome == "timeout_charged":
                        status = "CHARGED"
                        charged = True
                    elif outcome == "late_charge":
                        status = "PENDING"
                        schedule_late_charge = True
                    elif using_default and state.random.random() < 0.1:
                        status = "PENDING"
                        schedule_late_charge = True

                    response_body_text = _response_body_text(response_body)
                    cursor = await conn.execute(
                        """
                        INSERT INTO mock_payment.charges (
                            provider_key, amount_cents, status, response_code,
                            response_body, charged_at
                        )
                        VALUES (
                            %s, %s, %s, %s, %s,
                            CASE WHEN %s THEN clock_timestamp() ELSE NULL END
                        )
                        ON CONFLICT (provider_key) DO NOTHING
                        RETURNING provider_key, amount_cents, status,
                                  response_code, response_body
                        """,
                        (
                            idempotency_key,
                            body.amount_cents,
                            status,
                            response_code,
                            response_body_text,
                            charged,
                        ),
                    )
                    row = await cursor.fetchone()
                    if row is None:
                        row = await select_charge(
                            conn,
                            idempotency_key,
                            for_update=True,
                        )
                        if row is None:
                            raise RuntimeError("provider charge disappeared after conflict")
                        schedule_late_charge = False
                    charge = _charge_from_row(row)

                if charge.status == "VOID" and charge.amount_cents == 0:
                    await conn.execute(
                        "UPDATE mock_payment.charges SET amount_cents = %s "
                        "WHERE provider_key = %s AND status = 'VOID' AND amount_cents = 0",
                        (body.amount_cents, idempotency_key),
                    )
                    charge = Charge(
                        amount_cents=body.amount_cents,
                        status=charge.status,
                        response_code=charge.response_code,
                        response_body=charge.response_body,
                    )

                if charge.amount_cents != body.amount_cents:
                    raise HTTPException(
                        status_code=422,
                        detail="Idempotency-Key was already used with a different amount",
                    )

        if schedule_late_charge and charge.status == "PENDING":
            state.late_tasks[idempotency_key] = asyncio.create_task(
                late_charge(idempotency_key, late_delay_s)
            )
        if response_delay_s:
            await asyncio.sleep(response_delay_s)
        return JSONResponse(
            content=charge.response_body,
            status_code=charge.response_code,
        )

    @app.get("/charges/{key}")
    async def get_charge(key: str) -> dict[str, str]:
        async with pool.connection(timeout=30) as conn:
            row = await select_charge(conn, key, for_update=False)
        if row is None or row[2] in {"NOT_FOUND", "PENDING"}:
            return {"key": key, "status": "NOT_FOUND"}
        return {"key": key, "status": row[2]}

    @app.post("/charges/{key}/void")
    async def void_charge(key: str) -> JSONResponse:
        async with pool.connection(timeout=30) as conn:
            async with conn.transaction():
                row = await select_charge(conn, key, for_update=True)
                if row is None:
                    cursor = await conn.execute(
                        """
                        INSERT INTO mock_payment.charges (
                            provider_key, amount_cents, status, response_code,
                            response_body
                        )
                        VALUES (%s, 0, 'VOID', 200, %s)
                        ON CONFLICT (provider_key) DO NOTHING
                        RETURNING status
                        """,
                        (key, _response_body_text({"key": key, "status": "VOID"})),
                    )
                    inserted = await cursor.fetchone()
                    if inserted is None:
                        row = await select_charge(conn, key, for_update=True)
                        if row is None:
                            raise RuntimeError("provider void tombstone disappeared")
                    else:
                        return JSONResponse(
                            content={"key": key, "status": "VOID"},
                            status_code=200,
                        )

                if row is not None and row[2] == "CHARGED":
                    return JSONResponse(
                        content={"key": key, "status": "ALREADY_CHARGED"},
                        status_code=409,
                    )

                body_text = _response_body_text({"key": key, "status": "VOID"})
                await conn.execute(
                    """
                    UPDATE mock_payment.charges
                    SET status = 'VOID', response_code = 200,
                        response_body = %s, charged_at = NULL
                    WHERE provider_key = %s AND status <> 'CHARGED'
                    """,
                    (body_text, key),
                )

        return JSONResponse(
            content={"key": key, "status": "VOID"},
            status_code=200,
        )

    @app.get("/admin/ledger")
    async def get_ledger() -> dict[str, Any]:
        async with pool.connection(timeout=30) as conn:
            cursor = await conn.execute(
                "SELECT provider_key, amount_cents, charged_at "
                "FROM mock_payment.charges WHERE status = 'CHARGED' "
                "ORDER BY provider_key"
            )
            charges = [
                {
                    "key": key,
                    "amount_cents": amount_cents,
                    "charged_at": charged_at.isoformat(),
                }
                for key, amount_cents, charged_at in await cursor.fetchall()
            ]
            cursor = await conn.execute(
                "SELECT provider_key FROM mock_payment.charges "
                "WHERE status = 'VOID' ORDER BY provider_key"
            )
            voided = [row[0] for row in await cursor.fetchall()]
        return {"charges": charges, "voided_keys": voided}

    @app.post("/admin/config")
    async def configure(body: ConfigRequest) -> dict[str, Any]:
        if body.mode not in FORCED_OUTCOMES | {"default"}:
            raise HTTPException(status_code=422, detail="Unsupported payment mode")
        async with state.lock:
            state.mode = body.mode
            state.late_charge_delay_s = body.late_charge_delay_s
            state.response_delay_s = body.response_delay_s
        return {
            "mode": body.mode,
            "late_charge_delay_s": body.late_charge_delay_s,
            "response_delay_s": body.response_delay_s,
        }

    return app


app = create_app()
