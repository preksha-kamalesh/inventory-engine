import argparse
import math
import os
import random
import statistics
import uuid
from collections import Counter
from typing import Any

import httpx
import psycopg


SEED = 20261128
CART_COUNT = 200
LINES_PER_CART = 2
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://inventory:inventory@localhost:5432/inventory",
)
APP_URL = os.environ.get("APP_URL", "http://localhost:8080")


def _distance_m(
    origin: tuple[float, float],
    destination: tuple[float, float],
) -> int:
    latitude_a, longitude_a = map(math.radians, origin)
    latitude_b, longitude_b = map(math.radians, destination)
    latitude_delta = latitude_b - latitude_a
    longitude_delta = longitude_b - longitude_a
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(latitude_a)
        * math.cos(latitude_b)
        * math.sin(longitude_delta / 2) ** 2
    )
    central_angle = 2 * math.asin(min(1.0, math.sqrt(haversine)))
    return int(round(6_371_000 * central_angle))


def _load_fixture(
    database_url: str,
) -> tuple[
    dict[tuple[str, str], int],
    dict[str, tuple[float, float]],
    list[str],
]:
    with psycopg.connect(database_url) as conn:
        rows = conn.execute(
            """
            SELECT b.sku_id, b.node_id, b.available, b.initial_sellable,
                   b.reserved, b.sold, n.latitude, n.longitude
            FROM inventory_balances AS b
            LEFT JOIN fulfillment_nodes AS n ON n.node_id = b.node_id
            ORDER BY b.sku_id, b.node_id
            """
        ).fetchall()

    if not rows:
        raise RuntimeError("no inventory is seeded; run harness/data_gen.py first")
    if any(available != initial or reserved != 0 or sold != 0
           for _, _, available, initial, reserved, sold, _, _ in rows):
        raise RuntimeError(
            "greedy baseline requires fresh inventory with no reservations or sales"
        )
    if any(latitude is None or longitude is None for *_, latitude, longitude in rows):
        raise RuntimeError("every seeded inventory node must have coordinates")

    stock = {
        (sku_id, node_id): available
        for sku_id, node_id, available, *_ in rows
    }
    node_locations = {
        node_id: (latitude, longitude)
        for _, node_id, _, _, _, _, latitude, longitude in rows
    }
    return stock, node_locations, sorted({sku_id for sku_id, *_ in rows})


def _build_carts(
    sku_ids: list[str],
) -> list[tuple[dict[str, Any], dict[str, int]]]:
    rng = random.Random(SEED)
    carts = []
    for index in range(CART_COUNT):
        customer_location = {
            "latitude": round(rng.uniform(25, 49), 6),
            "longitude": round(rng.uniform(-124, -67), 6),
        }
        demand = {
            sku_id: 1
            for sku_id in sorted(rng.sample(sku_ids, LINES_PER_CART))
        }
        carts.append((customer_location, demand))
    return carts


def _greedy_plan(
    demand: dict[str, int],
    stock: dict[tuple[str, str], int],
    distances: dict[str, int],
) -> list[tuple[str, str, int]] | None:
    planned: Counter[tuple[str, str]] = Counter()
    for sku_id, quantity in sorted(demand.items()):
        remaining = quantity
        nodes = sorted(
            (node_id for candidate_sku, node_id in stock if candidate_sku == sku_id),
            key=lambda node_id: (distances[node_id], node_id),
        )
        for node_id in nodes:
            available = stock[(sku_id, node_id)] - planned[(sku_id, node_id)]
            taken = min(remaining, available)
            if taken:
                planned[(sku_id, node_id)] += taken
                remaining -= taken
            if remaining == 0:
                break
        if remaining:
            return None

    for (sku_id, node_id), quantity in planned.items():
        stock[(sku_id, node_id)] -= quantity
    return [
        (sku_id, node_id, quantity)
        for (sku_id, node_id), quantity in sorted(planned.items())
    ]


def _summarize(
    plans: list[list[tuple[str, str, int]]],
    distances_by_plan: list[dict[str, int]],
) -> tuple[float, float, float]:
    if not plans:
        return 0.0, 0.0, 0.0
    shipment_counts = [len({node_id for _, node_id, _ in plan}) for plan in plans]
    split_rate = sum(count > 1 for count in shipment_counts) / len(plans)
    total_distances = [
        sum(distances[node_id] for node_id in {node for _, node, _ in plan})
        for plan, distances in zip(plans, distances_by_plan)
    ]
    return split_rate, statistics.mean(shipment_counts), statistics.mean(total_distances)


def _cleanup(
    database_url: str,
    keys: list[str],
) -> None:
    with psycopg.connect(database_url) as conn:
        with conn.transaction():
            conn.execute(
                """
                SELECT scope, key FROM idempotency_keys
                WHERE scope = 'reservation' AND key = ANY(%s)
                ORDER BY scope, key
                FOR NO KEY UPDATE
                """,
                (keys,),
            )
            reservations = conn.execute(
                """
                SELECT resource_id FROM idempotency_keys
                WHERE scope = 'reservation' AND key = ANY(%s)
                  AND resource_id IS NOT NULL
                ORDER BY resource_id
                """,
                (keys,),
            ).fetchall()
            reservation_ids = [row[0] for row in reservations]
            if not reservation_ids:
                conn.execute(
                    "DELETE FROM idempotency_keys "
                    "WHERE scope = 'reservation' AND key = ANY(%s)",
                    (keys,),
                )
                return

            conn.execute(
                """
                SELECT id FROM reservations
                WHERE id = ANY(%s)
                ORDER BY id
                FOR NO KEY UPDATE
                """,
                (reservation_ids,),
            )
            holds = conn.execute(
                """
                SELECT sku_id, node_id, quantity
                FROM reservation_holds
                WHERE reservation_id = ANY(%s)
                ORDER BY sku_id, node_id
                """,
                (reservation_ids,),
            ).fetchall()
            inventory_keys = sorted({(sku_id, node_id) for sku_id, node_id, _ in holds})
            if inventory_keys:
                conn.execute(
                    """
                    SELECT sku_id, node_id FROM inventory_balances
                    WHERE (sku_id, node_id) IN (
                        SELECT * FROM unnest(%s::text[], %s::text[])
                    )
                    ORDER BY sku_id, node_id
                    FOR NO KEY UPDATE
                    """,
                    (
                        [sku_id for sku_id, _ in inventory_keys],
                        [node_id for _, node_id in inventory_keys],
                    ),
                )
                for sku_id, node_id, quantity in holds:
                    updated = conn.execute(
                        """
                        UPDATE inventory_balances
                        SET available = available + %s, reserved = reserved - %s
                        WHERE sku_id = %s AND node_id = %s AND reserved >= %s
                        """,
                        (quantity, quantity, sku_id, node_id, quantity),
                    )
                    if updated.rowcount != 1:
                        raise RuntimeError(
                            f"failed to release baseline hold for {sku_id} at {node_id}"
                        )
            conn.execute(
                "DELETE FROM reservation_holds WHERE reservation_id = ANY(%s)",
                (reservation_ids,),
            )
            conn.execute(
                "DELETE FROM reservations WHERE id = ANY(%s)",
                (reservation_ids,),
            )
            conn.execute(
                "DELETE FROM idempotency_keys "
                "WHERE scope = 'reservation' AND key = ANY(%s)",
                (keys,),
            )


def run(
    database_url: str = DATABASE_URL,
    app_url: str = APP_URL,
) -> None:
    initial_stock, node_locations, sku_ids = _load_fixture(database_url)
    carts = _build_carts(sku_ids)
    greedy_stock = dict(initial_stock)
    greedy_plans: list[list[tuple[str, str, int]]] = []
    greedy_distances: list[dict[str, int]] = []
    for customer_location, demand in carts:
        origin = (customer_location["latitude"], customer_location["longitude"])
        distances = {
            node_id: _distance_m(origin, node_location)
            for node_id, node_location in node_locations.items()
        }
        plan = _greedy_plan(demand, greedy_stock, distances)
        if plan is not None:
            greedy_plans.append(plan)
            greedy_distances.append(distances)

    run_id = uuid.uuid4()
    keys = [f"greedy-baseline:{SEED}:{run_id}:{index}" for index in range(len(carts))]
    engine_plans: list[list[tuple[str, str, int]]] = []
    engine_distances: list[dict[str, int]] = []
    try:
        with (
            httpx.Client(base_url=app_url, timeout=30.0) as client,
            psycopg.connect(database_url) as conn,
        ):
            for index, (customer_location, demand) in enumerate(carts):
                response = client.post(
                    "/reservations",
                    headers={"Idempotency-Key": keys[index]},
                    json={
                        "customer_id": f"greedy-baseline-{index}",
                        "customer_location": customer_location,
                        "items": [
                            {"sku_id": sku_id, "qty": quantity}
                            for sku_id, quantity in sorted(demand.items())
                        ],
                    },
                )
                if response.status_code == 409:
                    continue
                if response.status_code != 201:
                    raise RuntimeError(
                        f"reservation {index} failed with {response.status_code}: "
                        f"{response.text}"
                    )
                reservation_id = response.json().get("reservation_id")
                if not isinstance(reservation_id, str):
                    raise RuntimeError(f"reservation {index} response has no reservation_id")
                rows = conn.execute(
                    """
                    SELECT sku_id, node_id, quantity
                    FROM reservation_holds
                    WHERE reservation_id = %s
                    ORDER BY sku_id, node_id
                    """,
                    (reservation_id,),
                ).fetchall()
                if not rows:
                    raise RuntimeError(f"reservation {index} created no inventory holds")
                engine_plans.append(rows)
                origin = (customer_location["latitude"], customer_location["longitude"])
                engine_distances.append(
                    {
                        node_id: _distance_m(origin, node_location)
                        for node_id, node_location in node_locations.items()
                    }
                )
    finally:
        _cleanup(database_url, keys)

    greedy = _summarize(greedy_plans, greedy_distances)
    engine = _summarize(engine_plans, engine_distances)
    print(f"seed={SEED} carts={CART_COUNT} initial_units={sum(initial_stock.values())}")
    print(
        "greedy nearest-node: "
        f"accepted={len(greedy_plans)} "
        f"split_shipment_rate={greedy[0]:.4f} "
        f"mean_shipments={greedy[1]:.3f} "
        f"mean_distance_m={greedy[2]:.1f}"
    )
    print(
        "allocator engine: "
        f"accepted={len(engine_plans)} "
        f"split_shipment_rate={engine[0]:.4f} "
        f"mean_shipments={engine[1]:.3f} "
        f"mean_distance_m={engine[2]:.1f}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Compare nearest-node greedy plans with live reservation allocation"
    )
    parser.add_argument("--database-url", default=DATABASE_URL)
    parser.add_argument("--app-url", default=APP_URL)
    args = parser.parse_args()
    run(args.database_url, args.app_url)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
