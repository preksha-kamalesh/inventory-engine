import argparse
import os
import sys
import uuid
from dataclasses import dataclass
from typing import Any

import httpx
import psycopg


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str


def check_invariants(
    conn: psycopg.Connection,
    ledger: dict[str, Any],
    *,
    drained: bool = False,
    payment_order_ids: list[uuid.UUID] | None = None,
) -> list[CheckResult]:
    """Check all invariants; payment_order_ids scopes only focused test checks."""
    results: list[CheckResult] = []

    row = conn.execute(
        "SELECT count(*) FROM inventory_balances "
        "WHERE physical_initial < 0 OR safety_stock < 0 OR available < 0 "
        "OR reserved < 0 OR sold < 0 "
        "OR sold + reserved + available <> initial_sellable"
    ).fetchone()
    results.append(
        CheckResult("invariant 1", row[0] == 0, f"{row[0]} invalid inventory rows")
    )

    row = conn.execute(
        "SELECT count(*) FROM inventory_balances "
        "WHERE physical_initial - sold < LEAST(physical_initial, safety_stock)"
    ).fetchone()
    results.append(
        CheckResult("invariant 2", row[0] == 0, f"{row[0]} safety-stock breaches")
    )

    row = conn.execute(
        """
        SELECT count(*)
        FROM inventory_balances b
        LEFT JOIN (
            SELECT h.sku_id, h.node_id, sum(h.quantity) AS quantity
            FROM reservation_holds h
            JOIN reservations r ON r.id = h.reservation_id
            WHERE r.status IN ('ACTIVE', 'CHECKOUT_LOCKED')
            GROUP BY h.sku_id, h.node_id
        ) h ON h.sku_id = b.sku_id AND h.node_id = b.node_id
        WHERE b.reserved <> COALESCE(h.quantity, 0)
        """
    ).fetchone()
    results.append(
        CheckResult("invariant 3", row[0] == 0, f"{row[0]} hold/balance mismatches")
    )

    row = conn.execute(
        """
        SELECT count(*)
        FROM inventory_balances b
        LEFT JOIN (
            SELECT a.sku_id, a.node_id, sum(a.quantity) AS quantity
            FROM allocations a
            JOIN orders o ON o.id = a.order_id
            WHERE o.status = 'CONFIRMED'
            GROUP BY a.sku_id, a.node_id
        ) a ON a.sku_id = b.sku_id AND a.node_id = b.node_id
        WHERE b.sold <> COALESCE(a.quantity, 0)
        """
    ).fetchone()
    sold_mismatches = row[0]
    row = conn.execute(
        """
        WITH confirmed_lines AS (
            SELECT l.order_id, l.sku_id, sum(l.quantity) AS quantity
            FROM order_lines l
            JOIN orders o ON o.id = l.order_id
            WHERE o.status = 'CONFIRMED'
            GROUP BY l.order_id, l.sku_id
        ), confirmed_allocations AS (
            SELECT a.order_id, a.sku_id, sum(a.quantity) AS quantity
            FROM allocations a
            JOIN orders o ON o.id = a.order_id
            WHERE o.status = 'CONFIRMED'
            GROUP BY a.order_id, a.sku_id
        )
        SELECT count(*)
        FROM confirmed_lines l
        FULL OUTER JOIN confirmed_allocations a
          ON a.order_id = l.order_id AND a.sku_id = l.sku_id
        WHERE l.quantity IS DISTINCT FROM a.quantity
        """
    ).fetchone()
    line_mismatches = row[0]
    results.append(
        CheckResult(
            "invariant 4",
            sold_mismatches == 0 and line_mismatches == 0,
            f"{sold_mismatches} sold/allocation and {line_mismatches} line/allocation mismatches",
        )
    )

    if drained:
        reserved = conn.execute(
            "SELECT COALESCE(sum(reserved), 0) FROM inventory_balances"
        ).fetchone()[0]
        unfinished_sagas = conn.execute(
            "SELECT count(*) FROM sagas WHERE state NOT IN ('COMPLETED', 'FAILED')"
        ).fetchone()[0]
        in_progress_keys = conn.execute(
            "SELECT count(*) FROM idempotency_keys WHERE status = 'IN_PROGRESS'"
        ).fetchone()[0]
        passed = reserved == 0 and unfinished_sagas == 0 and in_progress_keys == 0
        results.append(
            CheckResult(
                "invariant 5",
                passed,
                f"reserved={reserved}, unfinished_sagas={unfinished_sagas}, "
                f"in_progress_keys={in_progress_keys}",
            )
        )

    charges_value = ledger.get("charges")
    if not isinstance(charges_value, list):
        raise ValueError("provider ledger must contain a charges list")
    charges_by_key: dict[str, list[int]] = {}
    for charge in charges_value:
        if not isinstance(charge, dict) or not isinstance(charge.get("key"), str):
            raise ValueError("provider ledger contains a charge without a string key")
        amount = charge.get("amount_cents")
        if not isinstance(amount, int) or isinstance(amount, bool):
            raise ValueError("provider ledger contains a charge without integer amount_cents")
        charges_by_key.setdefault(charge["key"], []).append(amount)

    orders = conn.execute(
        """
        SELECT o.status, p.provider_key, p.amount_cents
        FROM orders o
        LEFT JOIN payments p ON p.order_id = o.id
        WHERE (%s::uuid[] IS NULL OR o.id = ANY(%s))
        """,
        (payment_order_ids, payment_order_ids),
    ).fetchall()
    payment_errors = 0
    for status, provider_key, amount_cents in orders:
        if status == "CONFIRMED":
            matching_charges = charges_by_key.get(provider_key, []) if provider_key else []
            if (
                provider_key is None
                or amount_cents is None
                or len(matching_charges) != 1
                or matching_charges[0] != amount_cents
            ):
                payment_errors += 1
        elif status in {"PAYMENT_DECLINED", "PAYMENT_FAILED"}:
            if provider_key and charges_by_key.get(provider_key):
                payment_errors += 1
    results.append(
        CheckResult(
            "invariant 6",
            payment_errors == 0,
            f"{payment_errors} order/provider ledger mismatches",
        )
    )
    return results


def print_results(results: list[CheckResult]) -> None:
    name_width = max((len(result.name) for result in results), default=9)
    print(f"{'Check':<{name_width}}  {'Result':<6}  Details")
    for result in results:
        status = "PASS" if result.passed else "FAIL"
        print(f"{result.name:<{name_width}}  {status:<4}  {result.detail}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Check inventory and payment invariants")
    parser.add_argument(
        "--drained",
        action="store_true",
        help="also require no reserved stock, unfinished sagas, or in-progress keys",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get(
            "DATABASE_URL",
            "postgresql://inventory:inventory@postgres:5432/inventory",
        ),
    )
    parser.add_argument(
        "--payment-url",
        default=os.environ.get("PAYMENT_URL", "http://mock-payment:8001"),
    )
    args = parser.parse_args()
    try:
        response = httpx.get(f"{args.payment_url.rstrip('/')}/admin/ledger", timeout=10)
        response.raise_for_status()
        ledger = response.json()
        if not isinstance(ledger, dict):
            raise ValueError("provider ledger must be a JSON object")
        with psycopg.connect(args.database_url) as conn:
            results = check_invariants(conn, ledger, drained=args.drained)
    except (httpx.HTTPError, psycopg.Error, ValueError) as exc:
        print(f"ERROR: invariant check could not complete: {exc}", file=sys.stderr)
        return 2

    print_results(results)
    return 0 if all(result.passed for result in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
