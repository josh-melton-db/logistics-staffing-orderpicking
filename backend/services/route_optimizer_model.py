from __future__ import annotations

from typing import Any

from mlflow.models import set_model
from mlflow.pyfunc import PythonModel

from backend.services.route_optimizer import optimize_open_route, route_seconds


class RouteOptimizerModel(PythonModel):
    def predict(self, model_input: Any, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if hasattr(model_input, "to_dict") and hasattr(model_input, "columns"):
            records = model_input.to_dict(orient="records")
        elif isinstance(model_input, dict):
            records = model_input.get("inputs") or model_input.get("dataframe_records") or [model_input]
        else:
            records = list(model_input)

        out = []
        for record in records:
            points = {
                int(point["zone_id"]): point
                for point in record["points"]
            }
            route_points = optimize_open_route(
                points,
                [int(zone_id) for zone_id in record["zone_ids"]],
                start_zone=int(record.get("start_zone", 0)),
                end_zone=int(record.get("end_zone", max(points))),
            )
            out.append(
                {
                    "route_id": record.get("route_id"),
                    "order_id": record.get("order_id"),
                    "optimized_seconds": route_seconds(route_points),
                    "points": route_points,
                }
            )
        return out


set_model(RouteOptimizerModel())
