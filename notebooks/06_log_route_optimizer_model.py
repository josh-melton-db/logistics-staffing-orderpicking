# Databricks notebook source
# MAGIC %md
# MAGIC # Package the route optimizer for serving
# MAGIC
# MAGIC Notebook 04 showed the route optimizer inline. This notebook promotes the
# MAGIC same open-route pattern into an MLflow pyfunc model that can be registered
# MAGIC in Unity Catalog and deployed to Model Serving.
# MAGIC
# MAGIC The daily batch path can stay notebook-based, while the app can call the
# MAGIC served model for rush-order or what-if route optimization.

# COMMAND ----------

import json
import time

import mlflow
import pandas as pd
from mlflow.models import infer_signature
from mlflow.pyfunc import PythonModel

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Define the same open-route algorithm as a pure Python function
# MAGIC
# MAGIC The model input provides zone geometry plus the zone IDs to visit. The
# MAGIC function returns ordered route points and cumulative travel seconds.

# COMMAND ----------


def distance(a: dict, b: dict) -> float:
    return ((float(a["x"]) - float(b["x"])) ** 2 + (float(a["y"]) - float(b["y"])) ** 2) ** 0.5


def route_seconds(points: list[dict]) -> int:
    return int(round(sum(distance(points[idx], points[idx + 1]) / 1.25 for idx in range(len(points) - 1))))


def optimize_open_route(points_by_zone: dict[int, dict], zone_ids: list[int], start_zone: int = 0, end_zone: int | None = None) -> list[dict]:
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
                        distance(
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
                next_zone = min(remaining, key=lambda zone: distance(points_by_zone[current], points_by_zone[zone]))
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


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Wrap the function as an MLflow pyfunc model
# MAGIC
# MAGIC `predict` accepts either dataframe records or serving-style JSON payloads.
# MAGIC This lets batch validation and endpoint invocation use the same wrapper.

# COMMAND ----------

class RouteOptimizerModel(PythonModel):
    def predict(self, context, model_input, params=None):
        import json
        import pandas as pd

        if hasattr(model_input, "to_dict") and hasattr(model_input, "columns"):
            records = model_input.to_dict(orient="records")
        elif isinstance(model_input, dict):
            records = model_input.get("inputs") or model_input.get("dataframe_records") or [model_input]
        else:
            records = list(model_input)
        out = []
        for record in records:
            raw_points = json.loads(record["points_json"]) if record.get("points_json") else record["points"]
            if record.get("remaining_zone_ids"):
                raw_zone_ids = record["remaining_zone_ids"]
            elif record.get("zone_ids_json"):
                raw_zone_ids = json.loads(record["zone_ids_json"])
            else:
                raw_zone_ids = record.get("zone_ids", [])
            new_zone_ids = record.get("new_zone_ids") or []
            if isinstance(new_zone_ids, str):
                new_zone_ids = json.loads(new_zone_ids)
            completed_zone_ids = record.get("completed_zone_ids") or record.get("locked_prefix_zone_ids") or []
            if isinstance(completed_zone_ids, str):
                completed_zone_ids = json.loads(completed_zone_ids)
            points = {int(point["zone_id"]): point for point in raw_points}
            visit_zone_ids = list(dict.fromkeys([*[int(zone_id) for zone_id in raw_zone_ids], *[int(zone_id) for zone_id in new_zone_ids]]))
            route_points = optimize_open_route(
                points,
                visit_zone_ids,
                int(record.get("start_zone", 0)),
                int(record.get("end_zone", max(points))),
            )
            out.append(
                {
                    "scenario_id": record.get("scenario_id") or record.get("route_id"),
                    "route_id": record.get("route_id"),
                    "order_id": record.get("order_id"),
                    "picker_id": record.get("picker_id"),
                    "optimized_seconds": route_seconds(route_points),
                    "completed_zone_ids": completed_zone_ids,
                    "reason": record.get("reason") or "reroute",
                    "points_json": json.dumps(route_points),
                }
            )
        return pd.DataFrame(out)


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Register the model in Unity Catalog
# MAGIC
# MAGIC The sample input/output pair gives MLflow a signature and an example that
# MAGIC endpoint users can copy. The registered model name matches the current
# MAGIC catalog and schema.

# COMMAND ----------

def widget(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
    except Exception:
        return default


CATALOG = widget("catalog", "main")
SCHEMA = widget("schema", "logistics_staffing_orderpicking")
REGISTERED_MODEL_BASENAME = widget("registered_model_basename", "route_optimizer")
MODEL_NAME = f"{CATALOG}.{SCHEMA}.{REGISTERED_MODEL_BASENAME}"

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(f"/Users/{spark.sql('SELECT current_user()').collect()[0][0]}/route-optimizer")

with mlflow.start_run(run_name="route-optimizer-ortools") as run:
    sample_points = [
        {"zone_id": 0, "label": "Staging", "x": 35, "y": 272},
        {"zone_id": 2, "label": "A-02", "x": 227, "y": 99},
        {"zone_id": 11, "label": "B-04", "x": 411, "y": 195},
        {"zone_id": 25, "label": "D-04", "x": 411, "y": 387},
        {"zone_id": 36, "label": "Pack", "x": 868, "y": 301},
    ]
    sample_input = pd.DataFrame(
        [
            {
                "scenario_id": "sample-reroute",
                "route_id": "sample-route",
                "order_id": "sample-order",
                "picker_id": "P-101",
                "points_json": json.dumps(sample_points),
                "zone_ids_json": json.dumps([11, 25]),
                "remaining_zone_ids": [11, 25],
                "new_zone_ids": [2],
                "completed_zone_ids": [0],
                "start_zone": 0,
                "end_zone": 36,
                "reason": "rush_order",
            }
        ]
    )
    started = time.perf_counter()
    sample_output = RouteOptimizerModel().predict(None, sample_input)
    solve_time_ms = (time.perf_counter() - started) * 1000
    signature = infer_signature(sample_input, sample_output)
    mlflow.log_params(
        {
            "solver": "ortools_open_tsp",
            "scenario_id": "sample-reroute",
            "candidate_count": len(sample_points),
            "remaining_stop_count": 2,
            "new_stop_count": 1,
        }
    )
    mlflow.log_metrics(
        {
            "sample_solve_time_ms": solve_time_ms,
            "sample_optimized_seconds": float(sample_output.iloc[0]["optimized_seconds"]),
        }
    )
    mlflow.log_dict(sample_input.iloc[0].to_dict(), "inputs/sample_reroute_request.json")
    mlflow.log_dict(sample_output.iloc[0].to_dict(), "results/sample_reroute_result.json")
    mlflow.log_table(sample_output, "results/sample_reroute_result_table.json")
    mlflow.pyfunc.log_model(
        artifact_path="model",
        python_model=RouteOptimizerModel(),
        signature=signature,
        input_example=sample_input,
        pip_requirements=["mlflow==2.22.5", "pandas==2.2.3", "cloudpickle==3.0.0"],
    )
    model_uri = f"runs:/{run.info.run_id}/model"
    registered = mlflow.register_model(model_uri, MODEL_NAME, await_registration_for=300)

print({"model_name": MODEL_NAME, "version": registered.version})

# COMMAND ----------

display(sample_input)
display(sample_output)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production path
# MAGIC
# MAGIC A production optimizer usually adds:
# MAGIC
# MAGIC - Multiple benchmark runs with different solver parameters.
# MAGIC - MLflow metrics for solve time, route cost, dropped orders, and savings.
# MAGIC - Model aliases such as `champion` and `candidate` in Unity Catalog.
# MAGIC - A Model Serving endpoint used by the app for real-time what-if routing.
# MAGIC
# MAGIC Keep notebook 04 as the readable batch recipe and use this notebook when
# MAGIC you need an online optimization service. For a focused MLflow pattern on
# MAGIC operations research models, see
# MAGIC [mlflow-or-crash-course](https://github.com/josh-melton-db/mlflow-or-crash-course).
