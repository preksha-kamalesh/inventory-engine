from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from math import asin, ceil, cos, isfinite, radians, sin, sqrt
from time import perf_counter


MAX_SEARCH_EXPANSIONS = 5_000
MAX_SEARCH_SECONDS = 0.050
EARTH_RADIUS_M = 6_371_000


@dataclass(frozen=True)
class StockRow:
    sku_id: str
    node_id: str
    available: int
    distance_m: int = 0


@dataclass(frozen=True, order=True)
class Hold:
    sku_id: str
    node_id: str
    quantity: int


@dataclass(frozen=True)
class NodeDecision:
    node_id: str
    chosen: bool
    reason: str
    distance_m: int


@dataclass(frozen=True)
class AllocationResult:
    plan: tuple[Hold, ...] | None
    trace: tuple[NodeDecision, ...]
    shipments: int
    total_distance_m: int
    search_expansions: int
    search_capped: bool
    candidate_count: int
    greedy_shipments: int | None
    solve_time_ms: float
    nearer_rejections: tuple[dict[str, int | str], ...]

    @property
    def solver_status(self) -> str:
        if self.plan is None:
            return "INFEASIBLE"
        return "SEARCH_CAPPED" if self.search_capped else "OPTIMAL"

    @property
    def trace_json(self) -> str:
        return json.dumps(
            {
                "solver_status": self.solver_status,
                "candidate_count": self.candidate_count,
                "search_expansions": self.search_expansions,
                "search_capped": self.search_capped,
                "solve_time_ms": round(self.solve_time_ms, 3),
                "greedy_shipments": self.greedy_shipments,
                "chosen_shipments": self.shipments,
                "fallback_to_existing_holds": False,
                "reallocation": "optimized",
                "candidates": [
                    {
                        "node_id": decision.node_id,
                        "distance_m": decision.distance_m,
                        "chosen": decision.chosen,
                        "reason": decision.reason,
                    }
                    for decision in self.trace
                ],
                "nearer_rejections": list(self.nearer_rejections),
            },
            separators=(",", ":"),
            sort_keys=True,
        )


@dataclass(frozen=True)
class _Candidate:
    node_id: str
    distance_m: int
    supply: tuple[int, ...]


def haversine_distance_m(
    origin: tuple[float, float],
    destination: tuple[float, float],
) -> int:
    latitude_a, longitude_a = origin
    latitude_b, longitude_b = destination
    for latitude, longitude in (origin, destination):
        if (
            not isfinite(latitude)
            or not isfinite(longitude)
            or not -90 <= latitude <= 90
            or not -180 <= longitude <= 180
        ):
            raise ValueError("coordinates must be finite latitude/longitude values")

    latitude_delta = radians(latitude_b - latitude_a)
    longitude_delta = radians(longitude_b - longitude_a)
    haversine = (
        sin(latitude_delta / 2) ** 2
        + cos(radians(latitude_a))
        * cos(radians(latitude_b))
        * sin(longitude_delta / 2) ** 2
    )
    central_angle = 2 * asin(min(1.0, sqrt(haversine)))
    return int(round(EARTH_RADIUS_M * central_angle))


def distance_stock_rows(
    rows: Sequence[tuple[str, str, int, float | None, float | None]],
    customer_location: Mapping[str, object] | None,
) -> list[StockRow]:
    """Use equal zero distances when customer or node coordinates are unavailable."""
    customer_coordinates: tuple[float, float] | None = None
    if customer_location is not None:
        latitude = customer_location.get("latitude")
        longitude = customer_location.get("longitude")
        if (
            isinstance(latitude, bool)
            or isinstance(longitude, bool)
            or not isinstance(latitude, (int, float))
            or not isinstance(longitude, (int, float))
        ):
            raise ValueError("customer location requires numeric latitude and longitude")
        customer_coordinates = (float(latitude), float(longitude))
        haversine_distance_m(customer_coordinates, customer_coordinates)

    stock_rows = []
    for sku_id, node_id, available, latitude, longitude in rows:
        if customer_coordinates is None or (latitude is None and longitude is None):
            distance_m = 0
        elif latitude is None or longitude is None:
            raise ValueError(f"incomplete coordinates for node {node_id}")
        else:
            distance_m = haversine_distance_m(
                customer_coordinates,
                (float(latitude), float(longitude)),
            )
        stock_rows.append(StockRow(sku_id, node_id, available, distance_m))
    return stock_rows


def _validate_input(
    demand: Mapping[str, int],
    stock_rows: Sequence[StockRow],
) -> tuple[list[str], list[_Candidate]]:
    if not demand:
        raise ValueError("allocation demand must not be empty")
    for sku_id, quantity in demand.items():
        if not sku_id or not isinstance(quantity, int) or quantity <= 0:
            raise ValueError("allocation demand must contain positive integer quantities")

    sku_ids = sorted(demand)
    stock: dict[tuple[str, str], int] = {}
    distances: dict[str, int] = {}
    for row in stock_rows:
        if (
            not row.sku_id
            or not row.node_id
            or not isinstance(row.available, int)
            or row.available < 0
            or not isinstance(row.distance_m, int)
            or row.distance_m < 0
        ):
            raise ValueError("stock and distance values must be non-negative integers")
        key = (row.sku_id, row.node_id)
        if key in stock:
            raise ValueError(f"duplicate stock row for {row.sku_id} at {row.node_id}")
        stock[key] = row.available
        previous_distance = distances.setdefault(row.node_id, row.distance_m)
        if previous_distance != row.distance_m:
            raise ValueError(f"inconsistent distance for node {row.node_id}")

    candidates = []
    for node_id in sorted(distances):
        supply = tuple(
            min(demand[sku_id], stock.get((sku_id, node_id), 0))
            for sku_id in sku_ids
        )
        candidates.append(_Candidate(node_id, distances[node_id], supply))
    return sku_ids, candidates


def _prune_candidates(
    candidates: list[_Candidate],
    demand: tuple[int, ...],
) -> tuple[list[_Candidate], dict[str, str]]:
    rejected: dict[str, str] = {}
    survivors: list[_Candidate] = []

    for candidate in candidates:
        if not any(candidate.supply):
            rejected[candidate.node_id] = "no_demanded_stock"
            continue
        dominator = next(
            (
                other
                for other in candidates
                if other.node_id != candidate.node_id
                and (other.distance_m, other.node_id)
                < (candidate.distance_m, candidate.node_id)
                and all(
                    supplied == 0 or other.supply[index] >= demand[index]
                    for index, supplied in enumerate(candidate.supply)
                )
            ),
            None,
        )
        if dominator is None:
            survivors.append(candidate)
        else:
            rejected[candidate.node_id] = f"dominated_by:{dominator.node_id}"

    groups: dict[tuple[int, ...], list[_Candidate]] = {}
    for candidate in survivors:
        groups.setdefault(candidate.supply, []).append(candidate)

    duplicate_rejections: dict[str, str] = {}
    for group in groups.values():
        prefix: list[_Candidate] = []
        combined = [0] * len(demand)
        for candidate in sorted(group, key=lambda node: (node.distance_m, node.node_id)):
            if all(combined[index] >= demand[index] for index in range(len(demand))):
                duplicate_rejections[candidate.node_id] = (
                    "duplicate_supply_after:"
                    + ",".join(node.node_id for node in prefix)
                )
                continue
            prefix.append(candidate)
            for index, supplied in enumerate(candidate.supply):
                combined[index] += supplied

    rejected.update(duplicate_rejections)
    survivors = [
        candidate
        for candidate in survivors
        if candidate.node_id not in duplicate_rejections
    ]
    return survivors, rejected


def _greedy_seed(
    candidates: Sequence[_Candidate],
    demand: tuple[int, ...],
) -> tuple[tuple[str, ...], dict[str, tuple[int, ...]]] | None:
    remaining = list(demand)
    available = list(candidates)
    selected: list[str] = []
    allocations: dict[str, tuple[int, ...]] = {}

    while any(remaining):
        scored = []
        for candidate in available:
            quantities = tuple(
                min(remaining[index], candidate.supply[index])
                for index in range(len(demand))
            )
            coverage = sum(quantities)
            if coverage:
                scored.append(
                    (
                        -coverage,
                        candidate.distance_m,
                        candidate.node_id,
                        candidate,
                        quantities,
                    )
                )
        if not scored:
            return None

        _, _, _, chosen, quantities = min(scored)
        selected.append(chosen.node_id)
        allocations[chosen.node_id] = quantities
        remaining = [
            remaining[index] - quantities[index]
            for index in range(len(demand))
        ]
        available.remove(chosen)

    return tuple(selected), allocations


def _materialize_plan(
    sku_ids: Sequence[str],
    selected: Sequence[str],
    allocations: Mapping[str, tuple[int, ...]],
) -> tuple[Hold, ...]:
    return tuple(
        sorted(
            Hold(sku_id, node_id, quantity)
            for node_id in selected
            for sku_id, quantity in zip(sku_ids, allocations[node_id])
            if quantity
        )
    )


def _total_distance(
    selected: Sequence[str],
    candidates: Sequence[_Candidate],
) -> int:
    distances = {candidate.node_id: candidate.distance_m for candidate in candidates}
    return sum(distances[node_id] for node_id in selected)


def _nearer_rejections(
    demand: tuple[int, ...],
    candidates: Sequence[_Candidate],
    selected_ids: set[str],
    reasons: Mapping[str, str],
    shipments: int,
    search_capped: bool,
) -> tuple[dict[str, int | str], ...]:
    selected_distances = [
        candidate.distance_m
        for candidate in candidates
        if candidate.node_id in selected_ids
    ]
    if not selected_distances:
        return ()

    furthest_chosen_distance = max(selected_distances)
    decisions = []
    for candidate in sorted(candidates, key=lambda node: node.node_id):
        if (
            candidate.node_id in selected_ids
            or candidate.distance_m >= furthest_chosen_distance
        ):
            continue

        reason = reasons.get(candidate.node_id)
        if reason is None:
            covers_cart = all(
                supplied >= needed
                for supplied, needed in zip(candidate.supply, demand)
            )
            if shipments == 1 and not covers_cart:
                reason = (
                    "cannot_cover_full_cart; "
                    "extra_shipments_lose_to_one_shipment"
                )
            elif search_capped:
                reason = "search_capped_before_node_was_in_incumbent"
            else:
                reason = "not_in_lexicographic_optimum"

        decisions.append(
            {
                "node_id": candidate.node_id,
                "distance_m": candidate.distance_m,
                "reason": reason,
            }
        )
    return tuple(decisions)


def _is_better(
    selected: Sequence[str],
    distance_m: int,
    best_nodes: tuple[str, ...],
    best_distance_m: int,
) -> bool:
    return (
        len(selected),
        distance_m,
        tuple(sorted(selected)),
    ) < (
        len(best_nodes),
        best_distance_m,
        best_nodes,
    )


def allocate(
    demand: Mapping[str, int],
    stock_rows: Sequence[StockRow],
) -> AllocationResult:
    allocation_started = perf_counter()
    sku_ids, raw_candidates = _validate_input(demand, stock_rows)
    demand_vector = tuple(demand[sku_id] for sku_id in sku_ids)
    candidates, rejected = _prune_candidates(raw_candidates, demand_vector)
    candidates.sort(
        key=lambda node: (
            -sum(node.supply),
            node.distance_m,
            node.node_id,
        )
    )

    total_supply = tuple(
        sum(candidate.supply[index] for candidate in candidates)
        for index in range(len(sku_ids))
    )
    if any(total_supply[index] < demand_vector[index] for index in range(len(sku_ids))):
        trace = tuple(
            NodeDecision(
                node.node_id,
                False,
                rejected.get(node.node_id, "insufficient_total_stock"),
                node.distance_m,
            )
            for node in sorted(raw_candidates, key=lambda item: item.node_id)
        )
        return AllocationResult(
            None,
            trace,
            0,
            0,
            0,
            False,
            len(raw_candidates),
            None,
            (perf_counter() - allocation_started) * 1_000,
            (),
        )

    seed = _greedy_seed(candidates, demand_vector)
    if seed is None:
        trace = tuple(
            NodeDecision(
                node.node_id,
                False,
                rejected.get(node.node_id, "insufficient_total_stock"),
                node.distance_m,
            )
            for node in sorted(raw_candidates, key=lambda item: item.node_id)
        )
        return AllocationResult(
            None,
            trace,
            0,
            0,
            0,
            False,
            len(raw_candidates),
            None,
            (perf_counter() - allocation_started) * 1_000,
            (),
        )

    best_nodes, best_allocations = seed
    greedy_shipments = len(best_nodes)
    best_nodes = tuple(sorted(best_nodes))
    best_distance_m = _total_distance(best_nodes, candidates)
    best_plan = _materialize_plan(sku_ids, best_nodes, best_allocations)
    expansions = 0
    capped = False

    suffix_supply = [[0] * len(sku_ids) for _ in range(len(candidates) + 1)]
    suffix_max_supply = [[0] * len(sku_ids) for _ in range(len(candidates) + 1)]
    for index in range(len(candidates) - 1, -1, -1):
        for sku_index, quantity in enumerate(candidates[index].supply):
            suffix_supply[index][sku_index] = (
                suffix_supply[index + 1][sku_index] + quantity
            )
            suffix_max_supply[index][sku_index] = max(
                suffix_max_supply[index + 1][sku_index],
                quantity,
            )

    def search(
        index: int,
        remaining: tuple[int, ...],
        selected: tuple[str, ...],
        allocations: dict[str, tuple[int, ...]],
        distance_m: int,
    ) -> None:
        nonlocal best_nodes, best_allocations, best_plan, best_distance_m
        nonlocal expansions, capped

        if capped:
            return
        expansions += 1
        if (
            expansions > MAX_SEARCH_EXPANSIONS
            or perf_counter() - allocation_started >= MAX_SEARCH_SECONDS
        ):
            capped = True
            return

        if not any(remaining):
            selected_nodes = tuple(sorted(selected))
            if _is_better(selected_nodes, distance_m, best_nodes, best_distance_m):
                best_nodes = selected_nodes
                best_allocations = allocations
                best_plan = _materialize_plan(sku_ids, selected_nodes, allocations)
                best_distance_m = distance_m
            return

        if index >= len(candidates) or len(selected) >= len(best_nodes):
            return
        if any(
            suffix_supply[index][sku_index] < remaining[sku_index]
            for sku_index in range(len(sku_ids))
        ):
            return

        lower_bound = 1
        for sku_index, quantity in enumerate(remaining):
            if quantity:
                maximum = suffix_max_supply[index][sku_index]
                if maximum == 0:
                    return
                lower_bound = max(lower_bound, ceil(quantity / maximum))
        if len(selected) + lower_bound > len(best_nodes):
            return

        candidate = candidates[index]
        quantities = tuple(
            min(remaining[sku_index], candidate.supply[sku_index])
            for sku_index in range(len(sku_ids))
        )
        if any(quantities):
            next_remaining = tuple(
                remaining[sku_index] - quantities[sku_index]
                for sku_index in range(len(sku_ids))
            )
            next_distance = distance_m + candidate.distance_m
            if len(selected) + 1 <= len(best_nodes):
                next_allocations = dict(allocations)
                next_allocations[candidate.node_id] = quantities
                search(
                    index + 1,
                    next_remaining,
                    selected + (candidate.node_id,),
                    next_allocations,
                    next_distance,
                )

        search(index + 1, remaining, selected, allocations, distance_m)

    search(0, demand_vector, (), {}, 0)

    selected_ids = {hold.node_id for hold in best_plan}
    raw_ids = {candidate.node_id for candidate in raw_candidates}
    decisions: list[NodeDecision] = []
    for candidate in sorted(raw_candidates, key=lambda node: node.node_id):
        if candidate.node_id in selected_ids:
            reason = "selected_for_optimal_plan"
            chosen = True
        else:
            reason = rejected.get(candidate.node_id, "not_selected_by_optimal_search")
            chosen = False
        decisions.append(
            NodeDecision(candidate.node_id, chosen, reason, candidate.distance_m)
        )
    for node_id, reason in rejected.items():
        if node_id not in raw_ids:
            decisions.append(NodeDecision(node_id, False, reason, 0))

    nearer_rejections = _nearer_rejections(
        demand_vector,
        raw_candidates,
        selected_ids,
        rejected,
        len(selected_ids),
        capped,
    )

    return AllocationResult(
        best_plan,
        tuple(decisions),
        len(selected_ids),
        best_distance_m,
        expansions,
        capped,
        len(raw_candidates),
        greedy_shipments,
        (perf_counter() - allocation_started) * 1_000,
        nearer_rejections,
    )


def plan_reservation(
    demand: Mapping[str, int],
    stock_rows: Sequence[StockRow],
) -> tuple[Hold, ...] | None:
    """Compatibility wrapper returning only the selected reservation holds."""
    return allocate(demand, stock_rows).plan
