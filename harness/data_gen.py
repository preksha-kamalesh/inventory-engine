import argparse
import json
import os
import random
import sys
from typing import Any

import psycopg


SEED = 481516
NODE_COUNT = 205
SKU_COUNT = 50
INITIAL_SELLABLE = 1200
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://inventory:inventory@postgres:5432/inventory",
)


def generate_dataset() -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[tuple]]:
    rng = random.Random(SEED)
    nodes = []
    for index in range(NODE_COUNT):
        if index < 5:
            node_id = f"W{index + 1}"
            latitude = 37.0 + index * 0.7
            longitude = -122.0 + index * 0.9
            node_type = "warehouse"
        else:
            store_number = index - 4
            node_id = f"S{store_number}"
            row, col = divmod(store_number - 1, 20)
            latitude = 25.0 + row * 0.55
            longitude = -124.0 + col * 0.5
            node_type = "store"
        nodes.append(
            {
                "node_id": node_id,
                "type": node_type,
                "latitude": round(latitude, 6),
                "longitude": round(longitude, 6),
            }
        )

    skus = [
        {
            "sku_id": f"SKU-{index:03d}",
            "price_cents": rng.randint(499, 24999),
        }
        for index in range(1, SKU_COUNT + 1)
    ]

    cell_count = NODE_COUNT * SKU_COUNT
    sellable = [0] * cell_count
    indexes = list(range(cell_count))
    rng.shuffle(indexes)
    remaining = INITIAL_SELLABLE
    for offset, cell in enumerate(indexes):
        cells_left = len(indexes) - offset
        if remaining == 0:
            break
        max_units = min(5, remaining)
        min_units = max(0, remaining - 5 * (cells_left - 1))
        units = rng.randint(min_units, max_units)
        sellable[cell] = units
        remaining -= units
    if remaining:
        raise RuntimeError(f"Could not distribute initial stock: {remaining} units remain")

    inventory = []
    for sku_index, sku in enumerate(skus):
        for node_index, node in enumerate(nodes):
            quantity = sellable[sku_index * NODE_COUNT + node_index]
            safety_stock = rng.randint(0, 3)
            inventory.append(
                (
                    sku["sku_id"],
                    node["node_id"],
                    safety_stock + quantity,
                    safety_stock,
                    quantity,
                )
            )

    return nodes, skus, inventory


def seed_database(
    database_url: str,
    nodes: list[dict[str, Any]],
    skus: list[dict[str, Any]],
    inventory: list[tuple],
) -> None:
    with psycopg.connect(database_url) as conn:
        with conn.transaction():
            existing = conn.execute(
                "SELECT EXISTS (SELECT 1 FROM inventory_balances) "
                "OR EXISTS (SELECT 1 FROM fulfillment_nodes)"
            ).fetchone()[0]
            if existing:
                raise RuntimeError(
                    "inventory or fulfillment nodes are not empty; refusing to overwrite seed data"
                )
            with conn.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO fulfillment_nodes (node_id, latitude, longitude) "
                    "VALUES (%s, %s, %s)",
                    [
                        (node["node_id"], node["latitude"], node["longitude"])
                        for node in nodes
                    ],
                )
                cursor.executemany(
                    "INSERT INTO sku_prices (sku_id, price_cents) VALUES (%s, %s)",
                    [(sku["sku_id"], sku["price_cents"]) for sku in skus],
                )
                cursor.executemany(
                    "INSERT INTO inventory_balances "
                    "(sku_id, node_id, physical_initial, safety_stock, available) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    inventory,
                )


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate deterministic inventory seed data")
    parser.add_argument("--database-url", default=DATABASE_URL)
    parser.add_argument(
        "--no-database",
        action="store_true",
        help="print the deterministic manifest without seeding PostgreSQL",
    )
    args = parser.parse_args()

    nodes, skus, inventory = generate_dataset()
    if not args.no_database:
        seed_database(args.database_url, nodes, skus, inventory)
    manifest = {
        "seed": SEED,
        "nodes": nodes,
        "skus": skus,
        "inventory_rows": len(inventory),
        "total_initial_sellable": sum(row[4] for row in inventory),
    }
    json.dump(manifest, sys.stdout, indent=2)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
