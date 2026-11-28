import argparse
import asyncio
import base64
import json
import math
import os
import random
import sys
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TextIO

import httpx
import psycopg


SKU_IDS = tuple(f"SKU-{index:03d}" for index in range(1, 51))
REPLAYABLE_STATUSES = {201, 202, 402, 409}
DEFAULT_DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://inventory:inventory@postgres:5432/inventory",
)
DEFAULT_PAYMENT_URL = os.environ.get("PAYMENT_URL", "http://mock-payment:8001")


@dataclass(frozen=True)
class RequestRecord:
    kind: str
    path: str
    key: str
    body: bytes
    status: int | None
    response: bytes | None
    latency_ms: float
    transport_errors: tuple[dict[str, str], ...]


@dataclass(frozen=True)
class WorkCase:
    kind: str
    cart: dict[str, Any]
    reservation_key: str
    checkout_key: str


def build_cases(
    count: int,
    *,
    seed: int,
    abandoned_fraction: float,
    reserved_checkout_fraction: float,
) -> list[WorkCase]:
    rng = random.Random(seed)
    cases = []
    for index in range(count):
        customer_id = f"load-{seed}-{index}"
        item_count = rng.randint(1, 3)
        sku_indexes = rng.sample(range(len(SKU_IDS)), item_count)
        cart = {
            "customer_id": customer_id,
            "customer_location": {
                "latitude": round(rng.uniform(25, 49), 6),
                "longitude": round(rng.uniform(-124, -67), 6),
            },
            "items": [
                {"sku_id": SKU_IDS[sku_index], "qty": rng.choice((1, 1, 1, 2))}
                for sku_index in sku_indexes
            ],
        }
        selection = rng.random()
        if selection < abandoned_fraction:
            kind = "abandoned"
        elif selection < abandoned_fraction + reserved_checkout_fraction:
            kind = "reserved_checkout"
        else:
            kind = "direct_checkout"
        cases.append(
            WorkCase(
                kind=kind,
                cart=cart,
                reservation_key=f"load-reservation-{uuid.uuid4().hex}",
                checkout_key=f"load-checkout-{uuid.uuid4().hex}",
            )
        )
    return cases


def select_replay_records(
    records: list[RequestRecord],
    count: int,
    rng: random.Random,
) -> list[RequestRecord]:
    by_status: dict[int, list[int]] = defaultdict(list)
    for index, record in enumerate(records):
        if record.status in REPLAYABLE_STATUSES:
            by_status[record.status].append(index)

    eligible_indexes = [index for indexes in by_status.values() for index in indexes]
    if len(eligible_indexes) < count:
        raise ValueError(
            f"requested {count} replays but only {len(eligible_indexes)} "
            "deterministic responses are available"
        )
    if len(by_status) > count:
        raise ValueError(
            f"requested {count} replays but observed {len(by_status)} "
            "replayable status codes"
        )

    selected_indexes = [rng.choice(by_status[status]) for status in sorted(by_status)]
    selected_set = set(selected_indexes)
    remaining = [index for index in eligible_indexes if index not in selected_set]
    selected_indexes.extend(rng.sample(remaining, count - len(selected_indexes)))
    rng.shuffle(selected_indexes)
    return [records[index] for index in selected_indexes]


def _request_bytes(body: dict[str, Any]) -> bytes:
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _record_json(record: RequestRecord, *, replay_matches: bool | None = None) -> str:
    response_text = (
        record.response.decode("utf-8", errors="replace")
        if record.response is not None
        else None
    )
    value: dict[str, Any] = {
        "kind": record.kind,
        "method": "POST",
        "path": record.path,
        "key": record.key,
        "body": record.body.decode("utf-8"),
        "body_base64": base64.b64encode(record.body).decode("ascii"),
        "status": record.status,
        "response": response_text,
        "response_base64": (
            base64.b64encode(record.response).decode("ascii")
            if record.response is not None
            else None
        ),
        "latency_ms": round(record.latency_ms, 3),
        "transport_errors": list(record.transport_errors),
    }
    if replay_matches is not None:
        value["replay_matches_original"] = replay_matches
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


async def _post(
    client: httpx.AsyncClient,
    path: str,
    key: str,
    body: bytes,
    *,
    kind: str,
    retries: int,
) -> RequestRecord:
    errors: list[dict[str, str]] = []
    started = time.perf_counter()
    for attempt in range(1, retries + 2):
        try:
            response = await client.post(
                path,
                content=body,
                headers={
                    "Content-Type": "application/json",
                    "Idempotency-Key": key,
                },
            )
            if (
                response.status_code == 502
                and b"<h1>502 Bad Gateway</h1>" in response.content
            ):
                errors.append(
                    {
                        "type": "Gateway502",
                        "message": "HAProxy received an incomplete backend response",
                        "attempt": str(attempt),
                    }
                )
                if attempt <= retries:
                    print(
                        f"GATEWAY_502_RETRY key={key} attempt={attempt}",
                        file=sys.stderr,
                    )
                    await asyncio.sleep(min(0.05 * attempt, 0.5))
                    continue
            return RequestRecord(
                kind=kind,
                path=path,
                key=key,
                body=body,
                status=response.status_code,
                response=response.content,
                latency_ms=(time.perf_counter() - started) * 1000,
                transport_errors=tuple(errors),
            )
        except httpx.RequestError as exc:
            error = {
                "type": type(exc).__name__,
                "message": str(exc),
                "attempt": str(attempt),
            }
            errors.append(error)
            if isinstance(exc, httpx.PoolTimeout):
                print(
                    f"LOCAL_HTTP_POOL_TIMEOUT key={key} attempt={attempt}",
                    file=sys.stderr,
                )
            if attempt <= retries:
                await asyncio.sleep(min(0.05 * attempt, 0.5))

    return RequestRecord(
        kind=kind,
        path=path,
        key=key,
        body=body,
        status=None,
        response=None,
        latency_ms=(time.perf_counter() - started) * 1000,
        transport_errors=tuple(errors),
    )


async def _store_record(
    record: RequestRecord,
    records: list[RequestRecord],
    output: TextIO,
    output_lock: asyncio.Lock,
    *,
    replay_matches: bool | None = None,
) -> None:
    records.append(record)
    async with output_lock:
        output.write(_record_json(record, replay_matches=replay_matches))
        output.write("\n")
        output.flush()


async def _run_case(
    client: httpx.AsyncClient,
    case: WorkCase,
    records: list[RequestRecord],
    output: TextIO,
    output_lock: asyncio.Lock,
    *,
    retries: int,
) -> None:
    if case.kind == "direct_checkout":
        record = await _post(
            client,
            "/checkout",
            case.checkout_key,
            _request_bytes(case.cart),
            kind="workload",
            retries=retries,
        )
        await _store_record(record, records, output, output_lock)
        return

    reservation_body = _request_bytes(case.cart)
    reservation_record = await _post(
        client,
        "/reservations",
        case.reservation_key,
        reservation_body,
        kind="workload",
        retries=retries,
    )
    await _store_record(reservation_record, records, output, output_lock)
    if case.kind == "abandoned" or reservation_record.status != 201:
        return

    try:
        reservation_result = json.loads(reservation_record.response or b"{}")
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError("successful reservation response was not valid JSON") from exc
    reservation_id = reservation_result.get("reservation_id")
    if not isinstance(reservation_id, str):
        raise ValueError("successful reservation response omitted reservation_id")
    checkout_body = _request_bytes(
        {
            "reservation_id": reservation_id,
            "customer_location": case.cart["customer_location"],
        }
    )
    checkout_record = await _post(
        client,
        "/checkout",
        case.checkout_key,
        checkout_body,
        kind="workload",
        retries=retries,
    )
    await _store_record(checkout_record, records, output, output_lock)


async def _configure_default_payment(payment_url: str) -> None:
    async with httpx.AsyncClient(
        base_url=payment_url.rstrip("/"),
        timeout=httpx.Timeout(10),
    ) as client:
        response = await client.post("/admin/config", json={"mode": "default"})
        response.raise_for_status()
        configuration = response.json()
    if configuration.get("mode") != "default":
        raise ValueError("payment provider did not accept default mode")


def _database_metrics(database_url: str) -> tuple[int, int]:
    with psycopg.connect(database_url, connect_timeout=10) as conn:
        orders = conn.execute("SELECT count(*) FROM orders").fetchone()[0]
        deadlocks = conn.execute(
            "SELECT deadlocks FROM pg_stat_database "
            "WHERE datname = current_database()"
        ).fetchone()[0]
    return orders, deadlocks


def _status_counts(records: list[RequestRecord]) -> dict[str, int]:
    counts = Counter(
        str(record.status) if record.status is not None else "TRANSPORT_ERROR"
        for record in records
    )
    return dict(sorted(counts.items()))


def _percentile(values: list[float], percentile: int) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(percentile / 100 * len(ordered)) - 1)
    return round(ordered[index], 3)


def _latency_summary(records: list[RequestRecord]) -> dict[str, float | None]:
    latencies = [record.latency_ms for record in records]
    return {
        f"p{percentile}_ms": _percentile(latencies, percentile)
        for percentile in (50, 90, 95, 99)
    }


def _default_output(requests: int) -> Path:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    return Path(__file__).resolve().parent / f"load-results-{requests}-{timestamp}.jsonl"


async def run(args: argparse.Namespace) -> int:
    output_path = Path(args.output) if args.output else _default_output(args.requests)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    await _configure_default_payment(args.payment_url)
    records: list[RequestRecord] = []
    output_lock = asyncio.Lock()
    cases = build_cases(
        args.requests,
        seed=args.seed,
        abandoned_fraction=args.abandoned_fraction,
        reserved_checkout_fraction=args.reserved_checkout_fraction,
    )
    initial_orders, initial_deadlocks = _database_metrics(args.database_url)
    effective_concurrency = min(args.concurrency, args.max_connections)
    if effective_concurrency != args.concurrency:
        print(
            "HTTP_CONCURRENCY_CAPPED "
            f"requested={args.concurrency} max_connections={args.max_connections}",
            file=sys.stderr,
        )
    semaphore = asyncio.Semaphore(effective_concurrency)
    limits = httpx.Limits(
        max_connections=args.max_connections,
        max_keepalive_connections=args.max_connections,
    )
    timeout = httpx.Timeout(connect=5, read=60, write=10, pool=30)

    with output_path.open("x", encoding="utf-8") as output:
        async with httpx.AsyncClient(
            base_url=args.base_url.rstrip("/"),
            limits=limits,
            timeout=timeout,
            follow_redirects=False,
        ) as client:

            async def bounded_case(case: WorkCase) -> None:
                async with semaphore:
                    await _run_case(
                        client,
                        case,
                        records,
                        output,
                        output_lock,
                        retries=args.transport_retries,
                    )

            await asyncio.gather(*(bounded_case(case) for case in cases))

            orders_before_replay, deadlocks_after_workload = _database_metrics(
                args.database_url
            )
            workload_records = list(records)
            replay_records = select_replay_records(
                workload_records,
                args.replay_count,
                random.Random(args.seed ^ 0xA5A5),
            )
            mismatches = 0
            for original in replay_records:
                replay = await _post(
                    client,
                    original.path,
                    original.key,
                    original.body,
                    kind="replay",
                    retries=args.transport_retries,
                )
                matches = (
                    replay.status == original.status
                    and replay.response == original.response
                )
                if not matches:
                    mismatches += 1
                await _store_record(
                    replay,
                    records,
                    output,
                    output_lock,
                    replay_matches=matches,
                )

    orders_after_replay, final_deadlocks = _database_metrics(args.database_url)
    workload_records = [record for record in records if record.kind == "workload"]
    replay_results = [record for record in records if record.kind == "replay"]
    replay_errors = sum(
        1 for record in replay_results if record.status is None or record.status >= 500
    )
    workload_errors = sum(
        1 for record in workload_records if record.status is None or record.status >= 500
    )
    pool_timeouts = sum(
        1
        for record in records
        for error in record.transport_errors
        if error["type"] == "PoolTimeout"
    )
    gateway_502_retries = sum(
        1
        for record in records
        for error in record.transport_errors
        if error["type"] == "Gateway502"
    )
    server_pool_timeout_responses = sum(
        1
        for record in records
        if record.response is not None
        and b"pooltimeout" in record.response.lower().replace(b" ", b"")
    )
    new_orders_on_replay = orders_after_replay - orders_before_replay
    summary = {
        "base_url": args.base_url,
        "payment_mode": "default",
        "requested_cases": args.requests,
        "case_counts": dict(sorted(Counter(case.kind for case in cases).items())),
        "requested_concurrency": args.concurrency,
        "effective_concurrency": effective_concurrency,
        "max_http_connections": args.max_connections,
        "workload_requests_recorded": len(workload_records),
        "workload_status_counts": _status_counts(workload_records),
        "responses_excluded_from_replay": _status_counts(
            [
                record
                for record in workload_records
                if record.status not in REPLAYABLE_STATUSES
            ]
        ),
        "workload_errors": workload_errors,
        "errors": workload_errors + replay_errors,
        "workload_latency": _latency_summary(workload_records),
        "replay_requested": args.replay_count,
        "replay_completed": len(replay_results),
        "replay_status_counts": _status_counts(replay_results),
        "replay_mismatches": mismatches,
        "orders_before_replay": orders_before_replay,
        "orders_after_replay": orders_after_replay,
        "new_orders_on_replay": new_orders_on_replay,
        "replay_errors": replay_errors,
        "replay_latency": _latency_summary(replay_results),
        "deadlocks_during_workload": deadlocks_after_workload - initial_deadlocks,
        "deadlocks_during_replay": final_deadlocks - deadlocks_after_workload,
        "client_pool_timeouts": pool_timeouts,
        "gateway_502_retries": gateway_502_retries,
        "server_pool_timeout_responses": server_pool_timeout_responses,
        "results_file": str(output_path),
    }
    print(json.dumps(summary, indent=2))
    return int(
        workload_errors > 0
        or replay_errors > 0
        or mismatches > 0
        or new_orders_on_replay != 0
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load-test checkout and idempotent replay through HAProxy"
    )
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=100)
    parser.add_argument("--max-connections", type=int, default=1000)
    parser.add_argument("--replay-count", type=int, default=500)
    parser.add_argument("--transport-retries", type=int, default=3)
    parser.add_argument("--abandoned-fraction", type=float, default=0.02)
    parser.add_argument("--reserved-checkout-fraction", type=float, default=0.4)
    parser.add_argument("--seed", type=int, default=481516)
    parser.add_argument(
        "--base-url",
        default=os.environ.get("APP_URL", "http://localhost:8080"),
    )
    parser.add_argument("--payment-url", default=DEFAULT_PAYMENT_URL)
    parser.add_argument("--database-url", default=DEFAULT_DATABASE_URL)
    parser.add_argument("--output")
    args = parser.parse_args()
    if args.requests < 1 or args.concurrency < 1 or args.max_connections < 1:
        parser.error("requests, concurrency, and max-connections must be positive")
    if args.replay_count < 1 or args.transport_retries < 0:
        parser.error("replay-count must be positive and transport-retries nonnegative")
    if not 0 <= args.abandoned_fraction <= 1:
        parser.error("abandoned-fraction must be between 0 and 1")
    if not 0 <= args.reserved_checkout_fraction <= 1:
        parser.error("reserved-checkout-fraction must be between 0 and 1")
    if args.abandoned_fraction + args.reserved_checkout_fraction > 1:
        parser.error("abandoned and reserved-checkout fractions must sum to at most 1")
    return args


def main() -> int:
    args = parse_args()
    try:
        return asyncio.run(run(args))
    except (httpx.HTTPError, psycopg.Error, OSError, ValueError) as exc:
        print(f"load runner failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
