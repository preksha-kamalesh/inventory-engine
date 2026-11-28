import asyncio
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field


FORCED_OUTCOMES = {
    "success",
    "decline",
    "timeout_charged",
    "timeout_not_charged",
    "late_charge",
    "unreachable",
}


@dataclass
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


class PaymentState:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.charges: dict[str, Charge] = {}
        self.ledger: dict[str, dict[str, Any]] = {}
        self.late_tasks: dict[str, asyncio.Task[None]] = {}
        self.mode = "default"
        self.late_charge_delay_s = 1.0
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


def create_app() -> FastAPI:
    app = FastAPI(title="Inventory Mock Payment Provider")
    state = PaymentState()
    app.state.payment_state = state

    async def late_charge(key: str, delay_s: float) -> None:
        await asyncio.sleep(delay_s)
        async with state.lock:
            charge = state.charges[key]
            if charge.status != "PENDING":
                return
            charge.status = "CHARGED"
            state.ledger[key] = {
                "key": key,
                "amount_cents": charge.amount_cents,
                "charged_at": datetime.now(timezone.utc).isoformat(),
            }

    @app.post("/charges")
    async def post_charge(
        body: ChargeRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Any:
        if not idempotency_key:
            raise HTTPException(status_code=400, detail="Idempotency-Key is required")

        async with state.lock:
            previous = state.charges.get(idempotency_key)
            if previous is not None:
                if previous.amount_cents != body.amount_cents:
                    raise HTTPException(
                        status_code=422,
                        detail="Idempotency-Key was already used with a different amount",
                    )
                response_code = previous.response_code
                response_body = previous.response_body
            else:
                using_default = state.mode == "default"
                outcome = state.choose_default_outcome() if using_default else state.mode
                if outcome == "unreachable":
                    raise HTTPException(status_code=503, detail="Provider unreachable")

                if outcome == "success":
                    charge = Charge(
                        body.amount_cents,
                        "CHARGED",
                        200,
                        {"key": idempotency_key, "status": "CHARGED"},
                    )
                    state.ledger[idempotency_key] = {
                        "key": idempotency_key,
                        "amount_cents": body.amount_cents,
                        "charged_at": datetime.now(timezone.utc).isoformat(),
                    }
                elif outcome == "decline":
                    charge = Charge(
                        body.amount_cents,
                        "DECLINED",
                        402,
                        {"key": idempotency_key, "status": "DECLINED"},
                    )
                elif outcome == "timeout_charged":
                    charge = Charge(
                        body.amount_cents,
                        "CHARGED",
                        504,
                        {"key": idempotency_key, "status": "UNKNOWN"},
                    )
                    state.ledger[idempotency_key] = {
                        "key": idempotency_key,
                        "amount_cents": body.amount_cents,
                        "charged_at": datetime.now(timezone.utc).isoformat(),
                    }
                elif outcome == "late_charge":
                    charge = Charge(
                        body.amount_cents,
                        "PENDING",
                        504,
                        {"key": idempotency_key, "status": "UNKNOWN"},
                    )
                    state.late_tasks[idempotency_key] = asyncio.create_task(
                        late_charge(idempotency_key, state.late_charge_delay_s)
                    )
                else:
                    charge = Charge(
                        body.amount_cents,
                        "NOT_FOUND",
                        504,
                        {"key": idempotency_key, "status": "UNKNOWN"},
                    )
                    if using_default and state.random.random() < 0.1:
                        charge.status = "PENDING"
                        state.late_tasks[idempotency_key] = asyncio.create_task(
                            late_charge(idempotency_key, state.late_charge_delay_s)
                        )

                state.charges[idempotency_key] = charge
                response_code = charge.response_code
                response_body = charge.response_body

        return JSONResponse(content=response_body, status_code=response_code)

    @app.get("/charges/{key}")
    async def get_charge(key: str) -> dict[str, str]:
        async with state.lock:
            charge = state.charges.get(key)
            if charge is None or charge.status in {"NOT_FOUND", "PENDING"}:
                return {"key": key, "status": "NOT_FOUND"}
            return {"key": key, "status": charge.status}

    @app.post("/charges/{key}/void")
    async def void_charge(key: str) -> Any:
        async with state.lock:
            charge = state.charges.get(key)
            if charge is not None and charge.status == "CHARGED":
                return JSONResponse(
                    content={"key": key, "status": "ALREADY_CHARGED"},
                    status_code=409,
                )
            if charge is None:
                charge = Charge(0, "VOID", 200, {"key": key, "status": "VOID"})
                state.charges[key] = charge
            else:
                charge.status = "VOID"
                charge.response_code = 200
                charge.response_body = {"key": key, "status": "VOID"}
            return charge.response_body

    @app.get("/admin/ledger")
    async def get_ledger() -> dict[str, Any]:
        async with state.lock:
            charges = sorted(state.ledger.values(), key=lambda entry: entry["key"])
            voided = sorted(
                key for key, charge in state.charges.items() if charge.status == "VOID"
            )
            return {"charges": [dict(charge) for charge in charges], "voided_keys": voided}

    @app.post("/admin/config")
    async def configure(body: ConfigRequest) -> dict[str, Any]:
        if body.mode not in FORCED_OUTCOMES | {"default"}:
            raise HTTPException(status_code=422, detail="Unsupported payment mode")
        async with state.lock:
            state.mode = body.mode
            state.late_charge_delay_s = body.late_charge_delay_s
        return {
            "mode": body.mode,
            "late_charge_delay_s": body.late_charge_delay_s,
        }

    return app


app = create_app()
