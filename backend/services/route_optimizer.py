from __future__ import annotations

import math
from typing import Any


def _distance(a: dict[str, Any], b: dict[str, Any]) -> float:
    return math.sqrt((float(a["x"]) - float(b["x"])) ** 2 + (float(a["y"]) - float(b["y"])) ** 2)


def route_seconds(points: list[dict[str, Any]]) -> int:
    return int(round(sum(_distance(points[idx], points[idx + 1]) / 1.25 for idx in range(len(points) - 1))))


def optimize_open_route(points_by_zone: dict[int, dict[str, Any]], zone_ids: list[int], *, start_zone: int = 0, end_zone: int | None = None) -> list[dict[str, Any]]:
    if end_zone is None:
        end_zone = max(points_by_zone)
    middle = [zone for zone in dict.fromkeys(zone_ids) if zone in points_by_zone and zone not in {start_zone, end_zone}]
    nodes = [start_zone, *middle, end_zone]
    if len(middle) > 2:
        try:
            from ortools.constraint_solver import pywrapcp, routing_enums_pb2

            manager = pywrapcp.RoutingIndexManager(len(nodes), 1, 0, len(nodes) - 1)
            routing = pywrapcp.RoutingModel(manager)

            def distance_callback(from_index: int, to_index: int) -> int:
                return int(
                    round(
                        _distance(
                            points_by_zone[nodes[manager.IndexToNode(from_index)]],
                            points_by_zone[nodes[manager.IndexToNode(to_index)]],
                        )
                        * 100
                    )
                )

            transit = routing.RegisterTransitCallback(distance_callback)
            routing.SetArcCostEvaluatorOfAllVehicles(transit)
            params = pywrapcp.DefaultRoutingSearchParameters()
            params.first_solution_strategy = routing_enums_pb2.FirstSolutionStrategy.PATH_CHEAPEST_ARC
            params.time_limit.seconds = 2
            solution = routing.SolveWithParameters(params)
            if solution:
                index = routing.Start(0)
                ordered = []
                while not routing.IsEnd(index):
                    ordered.append(nodes[manager.IndexToNode(index)])
                    index = solution.Value(routing.NextVar(index))
                ordered.append(end_zone)
                nodes = ordered
        except Exception:
            current = start_zone
            remaining = set(middle)
            nodes = [start_zone]
            while remaining:
                next_zone = min(remaining, key=lambda zone: _distance(points_by_zone[current], points_by_zone[zone]))
                nodes.append(next_zone)
                remaining.remove(next_zone)
                current = next_zone
            nodes.append(end_zone)

    out = []
    cumulative = 0
    for stop_seq, zone_id in enumerate(nodes):
        point = dict(points_by_zone[zone_id])
        if stop_seq > 0:
            cumulative += route_seconds([out[-1], point])
        point["stop_seq"] = stop_seq
        point["travel_sec_cumulative"] = cumulative
        out.append(point)
    return out
