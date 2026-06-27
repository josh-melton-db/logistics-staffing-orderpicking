from __future__ import annotations

from typing import Any

from mlflow.models import set_model
from mlflow.pyfunc import PythonModel

from backend.services.route_optimizer import optimize_open_route, route_seconds
from backend.services.reroute_contracts import RerouteRequest, RerouteResponse, records_from_model_input


class RouteOptimizerModel(PythonModel):
    def predict(self, model_input: Any, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        out = []
        for record in records_from_model_input(model_input):
            request = RerouteRequest.from_record(record)
            route_points = optimize_open_route(
                request.points_by_zone,
                request.visit_zone_ids,
                start_zone=request.start_zone,
                end_zone=request.end_zone,
            )
            out.append(
                RerouteResponse(
                    scenario_id=request.scenario_id,
                    route_id=request.route_id,
                    order_id=request.order_id,
                    picker_id=request.picker_id,
                    optimized_seconds=route_seconds(route_points),
                    points=route_points,
                    completed_zone_ids=request.completed_zone_ids,
                    reason=request.reason,
                ).to_record(json_fields=bool(record.get("points_json")))
            )
        return out


set_model(RouteOptimizerModel())
