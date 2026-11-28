from collections.abc import Mapping, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class StockRow:
    sku_id: str
    node_id: str
    available: int


@dataclass(frozen=True, order=True)
class Hold:
    sku_id: str
    node_id: str
    quantity: int


def plan_reservation(
    demand: Mapping[str, int],
    stock_rows: Sequence[StockRow],
) -> tuple[Hold, ...] | None:
    """Choose deterministic holds, splitting an SKU only when no single node suffices."""
    plan: list[Hold] = []
    rows_by_sku: dict[str, list[StockRow]] = {}
    for row in stock_rows:
        rows_by_sku.setdefault(row.sku_id, []).append(row)

    for sku_id, required in sorted(demand.items()):
        if required <= 0:
            raise ValueError("reservation demand must be positive")
        remaining = required
        for row in sorted(rows_by_sku.get(sku_id, []), key=lambda stock: stock.node_id):
            quantity = min(remaining, row.available)
            if quantity > 0:
                plan.append(Hold(sku_id, row.node_id, quantity))
                remaining -= quantity
            if remaining == 0:
                break
        if remaining:
            return None

    return tuple(sorted(plan))
