from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from backend.services.lakebase import LakebasePoolManager
from backend.services.reroute_contracts import ReroutePoint, RerouteRequest


@dataclass(frozen=True)
class RouteContext:
    request: RerouteRequest
    baseline_seconds: int
    before_seconds: int
    candidate_count: int
    source: str = "memory"
    request_summary: dict[str, Any] = field(default_factory=dict)


class RouteContextBuilder:
    """Builds compact solver payloads from live route state and new order zones."""

    def __init__(self, pools: LakebasePoolManager | None = None, *, max_candidates: int = 25) -> None:
        self.pools = pools
        self.max_candidates = max_candidates

    async def build(
        self,
        *,
        branch_id: str,
        session_id: str,
        scenario_id: str,
        route_id: str,
        order_id: str,
        picker_id: str | None,
        points_by_zone: dict[int, dict[str, Any]],
        new_zone_ids: list[int],
        active_item: dict[str, Any] | None = None,
        active_route: dict[str, Any] | None = None,
        reason: str = "rush_order",
    ) -> RouteContext:
        if self.pools and active_item:
            lakebase_context = await self._try_build_from_lakebase(
                branch_id=branch_id,
                session_id=session_id,
                scenario_id=scenario_id,
                route_id=route_id,
                order_id=order_id,
                picker_id=picker_id,
                points_by_zone=points_by_zone,
                new_zone_ids=new_zone_ids,
                active_item=active_item,
                reason=reason,
            )
            if lakebase_context:
                return lakebase_context
        return self.build_from_memory(
            scenario_id=scenario_id,
            route_id=route_id,
            order_id=order_id,
            picker_id=picker_id,
            points_by_zone=points_by_zone,
            new_zone_ids=new_zone_ids,
            active_item=active_item,
            active_route=active_route,
            reason=reason,
        )

    def build_from_memory(
        self,
        *,
        scenario_id: str,
        route_id: str,
        order_id: str,
        picker_id: str | None,
        points_by_zone: dict[int, dict[str, Any]],
        new_zone_ids: list[int],
        active_item: dict[str, Any] | None = None,
        active_route: dict[str, Any] | None = None,
        reason: str = "rush_order",
    ) -> RouteContext:
        current_stop_seq = int((active_item or {}).get("current_stop_seq") or 0)
        route_points = list((active_route or {}).get("points") or [])
        end_zone = max(points_by_zone)
        completed_zone_ids = [
            int(point["zone_id"])
            for point in route_points
            if int(point.get("stop_seq") or 0) <= current_stop_seq
        ]
        remaining_zone_ids = [
            int(point["zone_id"])
            for point in route_points
            if int(point.get("stop_seq") or 0) > current_stop_seq
            and int(point["zone_id"]) not in {0, end_zone}
        ]
        start_zone = completed_zone_ids[-1] if completed_zone_ids else 0
        candidate_zone_ids = self._candidate_zone_ids(
            points_by_zone=points_by_zone,
            start_zone=start_zone,
            end_zone=end_zone,
            remaining_zone_ids=remaining_zone_ids,
            new_zone_ids=new_zone_ids,
        )
        compact_points = [ReroutePoint.from_mapping(points_by_zone[zone]) for zone in candidate_zone_ids if zone in points_by_zone]
        request = RerouteRequest(
            scenario_id=scenario_id,
            route_id=route_id,
            order_id=order_id,
            picker_id=picker_id,
            points=compact_points,
            completed_zone_ids=completed_zone_ids,
            remaining_zone_ids=remaining_zone_ids,
            new_zone_ids=new_zone_ids,
            start_zone=start_zone,
            end_zone=end_zone,
            reason=reason,
            cost_matrix=self._cost_matrix([point.to_mapping() for point in compact_points]),
        )
        before_seconds = int((active_route or {}).get("optimized_seconds") or 0)
        return RouteContext(
            request=request,
            baseline_seconds=self._path_seconds(points_by_zone, [start_zone, *remaining_zone_ids, *new_zone_ids, end_zone]),
            before_seconds=before_seconds,
            candidate_count=len(candidate_zone_ids),
            source="memory",
            request_summary=self._summary(request, source="memory", candidate_count=len(candidate_zone_ids)),
        )

    async def _try_build_from_lakebase(
        self,
        *,
        branch_id: str,
        session_id: str,
        scenario_id: str,
        route_id: str,
        order_id: str,
        picker_id: str | None,
        points_by_zone: dict[int, dict[str, Any]],
        new_zone_ids: list[int],
        active_item: dict[str, Any],
        reason: str,
    ) -> RouteContext | None:
        try:
            route_id_for_suffix = active_item.get("route_id")
            if not route_id_for_suffix:
                return None
            current_stop_seq = int(active_item.get("current_stop_seq") or 0)
            end_zone = max(points_by_zone)
            stop_rows = await self.pools.fetch(
                branch_id,
                """
                SELECT stop_seq, zone_id, label, x, y, travel_sec_cumulative
                FROM app.plan_route_stops
                WHERE route_id = $1 AND strategy = 'optimized'
                ORDER BY stop_seq
                """,
                route_id_for_suffix,
            )
            if not stop_rows:
                return None
            route_row = await self.pools.fetchrow(
                branch_id,
                """
                SELECT optimized_seconds
                FROM app.plan_routes
                WHERE route_id = $1
                """,
                route_id_for_suffix,
            )
            completed_zone_ids = [
                int(stop["zone_id"])
                for stop in stop_rows
                if int(stop["stop_seq"]) <= current_stop_seq
            ]
            remaining_zone_ids = [
                int(stop["zone_id"])
                for stop in stop_rows
                if int(stop["stop_seq"]) > current_stop_seq
                and int(stop["zone_id"]) not in {0, end_zone}
            ]
            row_points_by_zone = {**points_by_zone}
            for stop in stop_rows:
                row_points_by_zone[int(stop["zone_id"])] = {
                    "zone_id": int(stop["zone_id"]),
                    "label": stop["label"],
                    "x": float(stop["x"]),
                    "y": float(stop["y"]),
                    "stop_seq": int(stop["stop_seq"]),
                    "travel_sec_cumulative": int(stop["travel_sec_cumulative"] or 0),
                }
            start_zone = completed_zone_ids[-1] if completed_zone_ids else 0
            candidate_zone_ids = self._candidate_zone_ids(
                points_by_zone=row_points_by_zone,
                start_zone=start_zone,
                end_zone=end_zone,
                remaining_zone_ids=remaining_zone_ids,
                new_zone_ids=new_zone_ids,
            )
            compact_points = [ReroutePoint.from_mapping(row_points_by_zone[zone]) for zone in candidate_zone_ids if zone in row_points_by_zone]
            request = RerouteRequest(
                scenario_id=scenario_id,
                route_id=route_id,
                order_id=order_id,
                picker_id=picker_id,
                points=compact_points,
                completed_zone_ids=completed_zone_ids,
                remaining_zone_ids=remaining_zone_ids,
                new_zone_ids=new_zone_ids,
                start_zone=start_zone,
                end_zone=end_zone,
                reason=reason,
                cost_matrix=self._cost_matrix([point.to_mapping() for point in compact_points]),
            )
            return RouteContext(
                request=request,
                baseline_seconds=self._path_seconds(row_points_by_zone, [start_zone, *remaining_zone_ids, *new_zone_ids, end_zone]),
                before_seconds=int((route_row or {}).get("optimized_seconds") or 0),
                candidate_count=len(candidate_zone_ids),
                source="lakebase",
                request_summary=self._summary(request, source="lakebase", candidate_count=len(candidate_zone_ids)),
            )
        except Exception:
            return None

    def _candidate_zone_ids(
        self,
        *,
        points_by_zone: dict[int, dict[str, Any]],
        start_zone: int,
        end_zone: int,
        remaining_zone_ids: list[int],
        new_zone_ids: list[int],
    ) -> list[int]:
        required = [start_zone, *remaining_zone_ids, *new_zone_ids, end_zone]
        required = [zone for zone in dict.fromkeys(required) if zone in points_by_zone]
        anchor = points_by_zone.get(new_zone_ids[0]) or points_by_zone.get(start_zone) or next(iter(points_by_zone.values()))
        nearby = sorted(
            (
                zone
                for zone in points_by_zone
                if zone not in required and zone not in {0, end_zone}
            ),
            key=lambda zone: self._distance(anchor, points_by_zone[zone]),
        )
        return [*required, *nearby[: max(self.max_candidates - len(required), 0)]]

    def _path_seconds(self, points_by_zone: dict[int, dict[str, Any]], zone_ids: list[int]) -> int:
        zones = [zone for zone in dict.fromkeys(zone_ids) if zone in points_by_zone]
        return int(round(sum(self._distance(points_by_zone[zones[idx]], points_by_zone[zones[idx + 1]]) / 1.25 for idx in range(len(zones) - 1))))

    def _cost_matrix(self, points: list[dict[str, Any]]) -> list[list[float]]:
        return [
            [
                round(self._distance(origin, destination) / 1.25, 3)
                for destination in points
            ]
            for origin in points
        ]

    def _summary(self, request: RerouteRequest, *, source: str, candidate_count: int) -> dict[str, Any]:
        return {
            "source": source,
            "candidate_count": candidate_count,
            "completed_zone_ids": request.completed_zone_ids,
            "remaining_zone_ids": request.remaining_zone_ids,
            "new_zone_ids": request.new_zone_ids,
            "start_zone": request.start_zone,
            "end_zone": request.end_zone,
        }

    def _distance(self, a: dict[str, Any], b: dict[str, Any]) -> float:
        return math.sqrt((float(a["x"]) - float(b["x"])) ** 2 + (float(a["y"]) - float(b["y"])) ** 2)
