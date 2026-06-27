from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ReroutePoint:
    zone_id: int
    label: str
    x: float
    y: float
    stop_seq: int | None = None
    travel_sec_cumulative: int = 0

    @classmethod
    def from_mapping(cls, value: dict[str, Any]) -> "ReroutePoint":
        return cls(
            zone_id=int(value["zone_id"]),
            label=str(value.get("label") or value["zone_id"]),
            x=float(value["x"]),
            y=float(value["y"]),
            stop_seq=int(value["stop_seq"]) if value.get("stop_seq") is not None else None,
            travel_sec_cumulative=int(value.get("travel_sec_cumulative") or 0),
        )

    def to_mapping(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "zone_id": self.zone_id,
            "label": self.label,
            "x": self.x,
            "y": self.y,
            "travel_sec_cumulative": self.travel_sec_cumulative,
        }
        if self.stop_seq is not None:
            out["stop_seq"] = self.stop_seq
        return out


@dataclass(frozen=True)
class RerouteRequest:
    scenario_id: str
    route_id: str
    order_id: str
    picker_id: str | None
    points: list[ReroutePoint]
    remaining_zone_ids: list[int]
    new_zone_ids: list[int] = field(default_factory=list)
    completed_zone_ids: list[int] = field(default_factory=list)
    start_zone: int = 0
    end_zone: int | None = None
    reason: str = "reroute"
    cost_matrix: list[list[float]] | None = None

    @classmethod
    def from_record(cls, record: dict[str, Any]) -> "RerouteRequest":
        raw_points = _json_or_value(record.get("points_json"), record.get("points") or [])
        legacy_zone_ids = _json_or_value(record.get("zone_ids_json"), record.get("zone_ids") or [])
        remaining_zone_ids = _as_int_list(record.get("remaining_zone_ids") or legacy_zone_ids)
        new_zone_ids = _as_int_list(record.get("new_zone_ids") or [])
        completed_zone_ids = _as_int_list(record.get("completed_zone_ids") or record.get("locked_prefix_zone_ids") or [])
        points = [ReroutePoint.from_mapping(point) for point in raw_points]
        points_by_zone = {point.zone_id: point for point in points}
        end_zone = record.get("end_zone")
        if end_zone is None and points_by_zone:
            end_zone = max(points_by_zone)
        return cls(
            scenario_id=str(record.get("scenario_id") or record.get("route_id") or "reroute"),
            route_id=str(record.get("route_id") or record.get("scenario_id") or "reroute"),
            order_id=str(record.get("order_id") or record.get("route_id") or "reroute"),
            picker_id=str(record["picker_id"]) if record.get("picker_id") else None,
            points=points,
            remaining_zone_ids=remaining_zone_ids,
            new_zone_ids=new_zone_ids,
            completed_zone_ids=completed_zone_ids,
            start_zone=int(record.get("start_zone", 0)),
            end_zone=int(end_zone) if end_zone is not None else None,
            reason=str(record.get("reason") or "reroute"),
            cost_matrix=record.get("cost_matrix"),
        )

    @property
    def visit_zone_ids(self) -> list[int]:
        return _dedupe([*self.remaining_zone_ids, *self.new_zone_ids])

    @property
    def points_by_zone(self) -> dict[int, dict[str, Any]]:
        return {point.zone_id: point.to_mapping() for point in self.points}

    def to_record(self, *, json_fields: bool = False) -> dict[str, Any]:
        points = [point.to_mapping() for point in self.points]
        record: dict[str, Any] = {
            "scenario_id": self.scenario_id,
            "route_id": self.route_id,
            "order_id": self.order_id,
            "picker_id": self.picker_id,
            "completed_zone_ids": self.completed_zone_ids,
            "remaining_zone_ids": self.remaining_zone_ids,
            "new_zone_ids": self.new_zone_ids,
            "start_zone": self.start_zone,
            "end_zone": self.end_zone,
            "reason": self.reason,
        }
        if self.cost_matrix is not None:
            record["cost_matrix"] = self.cost_matrix
        if json_fields:
            record["points_json"] = json.dumps(points)
            record["zone_ids_json"] = json.dumps(self.visit_zone_ids)
        else:
            record["points"] = points
            record["zone_ids"] = self.visit_zone_ids
        return record


@dataclass(frozen=True)
class RerouteResponse:
    scenario_id: str
    route_id: str
    order_id: str
    picker_id: str | None
    optimized_seconds: int
    points: list[dict[str, Any]]
    completed_zone_ids: list[int] = field(default_factory=list)
    reason: str = "reroute"

    def to_record(self, *, json_fields: bool = False) -> dict[str, Any]:
        record: dict[str, Any] = {
            "scenario_id": self.scenario_id,
            "route_id": self.route_id,
            "order_id": self.order_id,
            "picker_id": self.picker_id,
            "optimized_seconds": self.optimized_seconds,
            "completed_zone_ids": self.completed_zone_ids,
            "reason": self.reason,
        }
        if json_fields:
            record["points_json"] = json.dumps(self.points)
        else:
            record["points"] = self.points
        return record


def records_from_model_input(model_input: Any) -> list[dict[str, Any]]:
    if hasattr(model_input, "to_dict") and hasattr(model_input, "columns"):
        return model_input.to_dict(orient="records")
    if isinstance(model_input, dict):
        records = model_input.get("inputs") or model_input.get("dataframe_records")
        return records if records is not None else [model_input]
    return list(model_input)


def _json_or_value(json_value: Any, fallback: Any) -> Any:
    if json_value:
        return json.loads(json_value) if isinstance(json_value, str) else json_value
    return fallback


def _as_int_list(values: Any) -> list[int]:
    if isinstance(values, str):
        values = json.loads(values)
    return [int(value) for value in values]


def _dedupe(values: list[int]) -> list[int]:
    return list(dict.fromkeys(values))
