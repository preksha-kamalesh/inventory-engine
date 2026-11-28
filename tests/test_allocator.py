import json
import itertools
import random
import time

from app.domain.allocator import StockRow, allocate, haversine_distance_m


def _objective(result: object) -> tuple[int, int]:
    return result.shipments, result.total_distance_m


def _brute_force(
    demand: dict[str, int],
    rows: list[StockRow],
) -> tuple[int, int] | None:
    node_ids = sorted({row.node_id for row in rows})
    stock = {(row.sku_id, row.node_id): row.available for row in rows}
    distance = {row.node_id: row.distance_m for row in rows}
    best: tuple[int, int] | None = None

    for size in range(1, len(node_ids) + 1):
        for selected in itertools.combinations(node_ids, size):
            if any(
                sum(stock.get((sku_id, node_id), 0) for node_id in selected)
                < quantity
                for sku_id, quantity in demand.items()
            ):
                continue
            objective = (size, sum(distance[node_id] for node_id in selected))
            if best is None or objective < best:
                best = objective
        if best is not None:
            return best
    return best


def test_worked_example_5_prefers_one_farther_shipment() -> None:
    rows = [
        StockRow("A", "W1", 1, 10_000),
        StockRow("B", "W1", 1, 10_000),
        StockRow("C", "S7", 1, 5_000),
        StockRow("A", "W2", 1, 40_000),
        StockRow("B", "W2", 1, 40_000),
        StockRow("C", "W2", 1, 40_000),
    ]

    result = allocate({"A": 1, "B": 1, "C": 1}, rows)

    assert result.plan is not None
    assert {(hold.sku_id, hold.node_id, hold.quantity) for hold in result.plan} == {
        ("A", "W2", 1),
        ("B", "W2", 1),
        ("C", "W2", 1),
    }
    assert _objective(result) == (1, 40_000)
    trace = json.loads(result.trace_json)
    assert trace["solver_status"] == "OPTIMAL"
    assert trace["candidate_count"] == 3
    assert trace["search_expansions"] > 0
    assert trace["solve_time_ms"] >= 0
    assert trace["greedy_shipments"] == 1
    assert trace["chosen_shipments"] == 1
    nearer = {node["node_id"]: node["reason"] for node in trace["nearer_rejections"]}
    assert set(nearer) == {"S7", "W1"}
    assert all(
        reason == "cannot_cover_full_cart; extra_shipments_lose_to_one_shipment"
        for reason in nearer.values()
    )


def test_worked_example_6_does_not_consume_safety_stock() -> None:
    rows = [
        StockRow("A", "S7", 1, 5_000),
        StockRow("A", "W1", 2, 10_000),
    ]

    result = allocate({"A": 2}, rows)

    assert result.plan is not None
    assert len(result.plan) == 1
    assert (result.plan[0].node_id, result.plan[0].quantity) == ("W1", 2)
    trace = json.loads(result.trace_json)
    assert trace["solver_status"] == "OPTIMAL"
    assert trace["candidate_count"] == 2
    assert trace["greedy_shipments"] == 1
    assert trace["chosen_shipments"] == 1
    assert trace["nearer_rejections"] == [
        {
            "node_id": "S7",
            "distance_m": 5_000,
            "reason": "cannot_cover_full_cart; extra_shipments_lose_to_one_shipment",
        }
    ]


def test_greedy_max_cover_trap_finds_two_shipments() -> None:
    rows = [
        StockRow("A", "A-greedy", 1, 1_000),
        StockRow("B", "A-greedy", 1, 1_000),
        StockRow("C", "A-greedy", 1, 1_000),
        StockRow("A", "B-optimal", 1, 2_000),
        StockRow("B", "B-optimal", 1, 2_000),
        StockRow("D", "B-optimal", 1, 2_000),
        StockRow("C", "C-optimal", 1, 3_000),
        StockRow("E", "C-optimal", 1, 3_000),
        StockRow("D", "D-only", 1, 4_000),
        StockRow("E", "E-only", 1, 5_000),
    ]

    result = allocate({sku: 1 for sku in "ABCDE"}, rows)

    assert result.plan is not None
    assert {hold.node_id for hold in result.plan} == {"B-optimal", "C-optimal"}
    assert _objective(result) == (2, 5_000)


def test_haversine_distance_is_rounded_to_integer_metres() -> None:
    assert haversine_distance_m((0.0, 0.0), (0.0, 1.0)) == 111_195


def test_equal_objective_uses_sorted_node_ids_and_traces_rejection() -> None:
    result = allocate(
        {"A": 1},
        [
            StockRow("A", "N2", 1, 500),
            StockRow("A", "N1", 1, 500),
            StockRow("A", "N3", 0, 500),
        ],
    )

    assert result.plan is not None
    assert {hold.node_id for hold in result.plan} == {"N1"}
    reasons = {decision.node_id: decision.reason for decision in result.trace}
    assert reasons["N2"] == "dominated_by:N1"
    assert reasons["N3"] == "no_demanded_stock"
    assert '"search_capped":false' in result.trace_json


def test_allocator_matches_independent_brute_force_for_2000_instances() -> None:
    rng = random.Random(20261128)
    for case in range(2_000):
        node_count = rng.randint(1, 10)
        sku_count = rng.randint(1, 4)
        node_ids = [f"N{index:02d}" for index in range(node_count)]
        sku_ids = [f"K{index}" for index in range(sku_count)]
        demand = {sku_id: rng.randint(1, 3) for sku_id in sku_ids}
        distances = {
            node_id: rng.randint(0, 20_000)
            for node_id in node_ids
        }
        rows = [
            StockRow(sku_id, node_id, rng.randint(0, 3), distances[node_id])
            for sku_id in sku_ids
            for node_id in node_ids
        ]

        expected = _brute_force(demand, rows)
        result = allocate(demand, rows)

        if expected is None:
            assert result.plan is None, f"case {case}: expected infeasible"
            continue
        assert result.plan is not None, f"case {case}: expected {expected}"
        assert _objective(result) == expected, f"case {case}: expected {expected}"
        assert {
            sku_id: sum(hold.quantity for hold in result.plan if hold.sku_id == sku_id)
            for sku_id in sku_ids
        } == demand
        assert all(
            hold.quantity <= next(
                row.available
                for row in rows
                if row.sku_id == hold.sku_id and row.node_id == hold.node_id
            )
            for hold in result.plan
        )


def test_205_node_timing_reports_percentiles_and_cap_hits() -> None:
    rng = random.Random(205_2026)
    node_ids = [f"N{index:03d}" for index in range(205)]
    sku_ids = [f"K{index:02d}" for index in range(50)]
    demand = {sku: rng.randint(1, 3) for sku in sku_ids[:8]}
    durations: list[float] = []
    cap_hits = 0

    for _ in range(100):
        distances = {
            node_id: rng.randint(0, 2_000_000)
            for node_id in node_ids
        }
        rows = [
            StockRow(
                sku_id,
                node_id,
                rng.randint(0, 5),
                distances[node_id],
            )
            for sku_id in sku_ids
            for node_id in node_ids
        ]
        started = time.perf_counter()
        result = allocate(demand, rows)
        durations.append((time.perf_counter() - started) * 1_000)
        cap_hits += result.search_capped

    ordered = sorted(durations)

    def percentile(value: float) -> float:
        index = min(len(ordered) - 1, int((len(ordered) - 1) * value))
        return ordered[index]

    print(
        "205-node allocator timing: "
        f"p50={percentile(0.50):.3f}ms "
        f"p95={percentile(0.95):.3f}ms "
        f"p99={percentile(0.99):.3f}ms "
        f"cap_hits={cap_hits}/100"
    )
