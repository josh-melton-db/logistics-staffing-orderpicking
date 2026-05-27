# Databricks notebook source
# MAGIC %md
# MAGIC # Optimize warehouse pick routes
# MAGIC
# MAGIC This notebook solves a small open-route problem for warehouse picking:
# MAGIC
# MAGIC 1. Read orders and order lines for a wave.
# MAGIC 2. Convert each order into the set of warehouse zones that must be visited.
# MAGIC 3. Compare a baseline zone sequence with an optimized open TSP route.
# MAGIC 4. Write route and route-stop tables for both analytics and the app.
# MAGIC
# MAGIC The algorithm is deliberately compact so the route-optimization pattern
# MAGIC is visible in one notebook.

# COMMAND ----------

import json
import math
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F


def widget(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
    except Exception:
        return default


CATALOG = widget("catalog", "main")
SCHEMA = widget("schema", "logistics_staffing_orderpicking")
FQ = f"{CATALOG}.{SCHEMA}"
RUN_ID = "routes-2026w22"
spark.sql(f"USE {FQ}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Helper functions: layout geometry and open TSP
# MAGIC
# MAGIC Warehouse routing starts by turning slot geometry into points. The solver
# MAGIC starts at staging (`zone_id = 0`), ends at pack, and optimizes the middle
# MAGIC pick zones for each order.

# COMMAND ----------


def zone_centers(layout: dict) -> dict[int, dict]:
    centers = {
        int(layout["staging"]["id"]): {
            "zone_id": int(layout["staging"]["id"]),
            "label": layout["staging"]["label"],
            "x": layout["staging"]["x"] + layout["staging"]["w"] / 2,
            "y": layout["staging"]["y"] + layout["staging"]["h"] / 2,
        }
    }
    for zone in layout["zones"]:
        centers[int(zone["id"])] = {
            "zone_id": int(zone["id"]),
            "label": zone["label"],
            "x": zone["x"] + zone["w"] / 2,
            "y": zone["y"] + zone["h"] / 2,
        }
    return centers


def euclidean(a: dict, b: dict) -> float:
    return math.sqrt((a["x"] - b["x"]) ** 2 + (a["y"] - b["y"]) ** 2)


def route_seconds(points: list[dict]) -> int:
    return int(round(sum(euclidean(points[i], points[i + 1]) / 1.25 for i in range(len(points) - 1))))


def solve_open_tsp(zone_ids: list[int], centers: dict[int, dict]) -> list[int]:
    start, end = 0, max(centers)
    middle = [zone for zone in dict.fromkeys(zone_ids) if zone not in {start, end}]
    nodes = [start] + middle + [end]
    if len(middle) <= 2:
        return nodes
    try:
        from ortools.constraint_solver import pywrapcp, routing_enums_pb2

        manager = pywrapcp.RoutingIndexManager(len(nodes), 1, 0, len(nodes) - 1)
        routing = pywrapcp.RoutingModel(manager)

        def distance_callback(from_index: int, to_index: int) -> int:
            from_node = nodes[manager.IndexToNode(from_index)]
            to_node = nodes[manager.IndexToNode(to_index)]
            return int(round(euclidean(centers[from_node], centers[to_node]) * 100))

        transit = routing.RegisterTransitCallback(distance_callback)
        routing.SetArcCostEvaluatorOfAllVehicles(transit)
        params = pywrapcp.DefaultRoutingSearchParameters()
        params.first_solution_strategy = routing_enums_pb2.FirstSolutionStrategy.PATH_CHEAPEST_ARC
        solution = routing.SolveWithParameters(params)
        if solution:
            index = routing.Start(0)
            out = []
            while not routing.IsEnd(index):
                out.append(nodes[manager.IndexToNode(index)])
                index = solution.Value(routing.NextVar(index))
            out.append(end)
            return out
    except Exception:
        pass
    current = start
    remaining = set(middle)
    out = [start]
    while remaining:
        next_zone = min(remaining, key=lambda zone: euclidean(centers[current], centers[zone]))
        out.append(next_zone)
        remaining.remove(next_zone)
        current = next_zone
    out.append(end)
    return out


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Build the wave-level route problem
# MAGIC
# MAGIC Each row in `wave_orders` is one customer order summarized to the unique
# MAGIC zones that must be visited. The route solver will run once per order.

# COMMAND ----------

layout_index = spark.table(f"{FQ}.warehouse_layouts").toPandas()
layout_by_id = {}
for row in layout_index.to_dict("records"):
    with open(row["volume_path"], "r", encoding="utf-8") as handle:
        layout_by_id[row["layout_id"]] = json.load(handle)

dc_layouts = spark.table(f"{FQ}.distribution_centers").select("dc_id", "layout_id").toPandas().set_index("dc_id")["layout_id"].to_dict()

orders = spark.table(f"{FQ}.orders")
lines = spark.table(f"{FQ}.order_lines")
wave_orders = (
    orders
    .join(lines, "order_id")
    .where(F.col("wave_id") == "wave-de-cen-thu-am")
    .groupBy("wave_id", "dc_id", "order_id", "priority")
    .agg(F.collect_set("zone_id").alias("zone_ids"), F.count("*").alias("pick_lines"))
    .limit(18)
    .toPandas()
)

# COMMAND ----------

display(spark.createDataFrame(wave_orders).orderBy("priority", "order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Solve and compare baseline vs optimized pick paths
# MAGIC
# MAGIC The baseline follows the natural order of zones in the order data. The
# MAGIC optimized route uses OR-Tools when available and a nearest-neighbor
# MAGIC fallback otherwise. Both paths are written so the app can explain the
# MAGIC walking-time savings.

# COMMAND ----------

route_rows = []
stop_rows = []
payloads = []
created_at = datetime.now(timezone.utc)
pickers = [
    {"picker_id": "P-101", "name": "Anna Keller", "color": "#2563eb"},
    {"picker_id": "P-104", "name": "Milan Horak", "color": "#16a34a"},
    {"picker_id": "P-108", "name": "Emilia Fischer", "color": "#d97706"},
]

for route_idx, order in enumerate(wave_orders.to_dict("records"), start=1):
    layout_id = dc_layouts[order["dc_id"]]
    layout = layout_by_id[layout_id]
    centers = zone_centers(layout)
    baseline_zone_ids = [0] + [int(zone) for zone in order["zone_ids"]] + [max(centers)]
    optimized_zone_ids = solve_open_tsp([int(zone) for zone in order["zone_ids"]], centers)
    baseline_points = [centers[zone] for zone in baseline_zone_ids]
    optimized_points = [centers[zone] for zone in optimized_zone_ids]
    baseline_seconds = route_seconds(baseline_points)
    optimized_seconds = route_seconds(optimized_points)
    route_id = f"route-{route_idx:03d}"
    picker = pickers[(route_idx - 1) % len(pickers)]
    route_rows.append(
        {
            "run_id": RUN_ID,
            "wave_id": order["wave_id"],
            "dc_id": order["dc_id"],
            "route_id": route_id,
            "order_id": order["order_id"],
            "layout_id": layout_id,
            "baseline_seconds": baseline_seconds,
            "optimized_seconds": optimized_seconds,
            "savings_seconds": baseline_seconds - optimized_seconds,
            "savings_pct": (baseline_seconds - optimized_seconds) / baseline_seconds if baseline_seconds else 0.0,
            "pick_lines": int(order["pick_lines"]),
            "picker_id": picker["picker_id"],
            "picker_name": picker["name"],
            "picker_color": picker["color"],
            "notebook_path": "notebooks/04_optimize_pick_routes.py",
            "created_at": created_at,
        }
    )
    for strategy, points in [("baseline", baseline_points), ("optimized", optimized_points)]:
        cumulative = 0
        for stop_seq, point in enumerate(points):
            if stop_seq > 0:
                cumulative += route_seconds([points[stop_seq - 1], point])
            stop_rows.append(
                {
                    "run_id": RUN_ID,
                    "wave_id": order["wave_id"],
                    "route_id": route_id,
                    "strategy": strategy,
                    "stop_seq": stop_seq,
                    "zone_id": int(point["zone_id"]),
                    "label": point["label"],
                    "x": float(point["x"]),
                    "y": float(point["y"]),
                    "travel_sec_cumulative": int(cumulative),
                    "created_at": created_at,
                }
            )

summary = {
    "wave_id": "wave-de-cen-thu-am",
    "dc_id": "DE-CEN",
    "layout_id": "layout-central-eu",
    "summary": {
        "baseline_seconds": int(sum(row["baseline_seconds"] for row in route_rows)),
        "optimized_seconds": int(sum(row["optimized_seconds"] for row in route_rows)),
        "savings_seconds": int(sum(row["savings_seconds"] for row in route_rows)),
        "savings_pct": float(sum(row["savings_seconds"] for row in route_rows) / max(sum(row["baseline_seconds"] for row in route_rows), 1)),
        "orders": len(route_rows),
        "pick_lines": int(sum(row["pick_lines"] for row in route_rows)),
    },
}
def payload_points(points):
    return [
        {key: value for key, value in point.items() if key != "created_at"}
        for point in points
    ]


summary["routes"] = [
    {
        "route_id": route["route_id"],
        "order_id": route["order_id"],
        "picker_id": route["picker_id"],
        "picker_name": route["picker_name"],
        "color": route["picker_color"],
        "pick_lines": int(route["pick_lines"]),
        "optimized_seconds": int(route["optimized_seconds"]),
        "points": payload_points(
            [row for row in stop_rows if row["route_id"] == route["route_id"] and row["strategy"] == "optimized"]
        ),
    }
    for route in route_rows
]
summary["pickers"] = pickers
payloads.append({"wave_id": "wave-de-cen-thu-am", "payload_json": json.dumps(summary), "created_at": created_at})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write route contracts for analytics and the app
# MAGIC
# MAGIC `planned_pick_routes` is one row per order route, `planned_pick_route_stops`
# MAGIC is the ordered path geometry, and `planned_pick_route_payloads` is a
# MAGIC pre-shaped JSON payload used by the FastAPI bootstrap path.

# COMMAND ----------

spark.createDataFrame(pd.DataFrame(route_rows)).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.planned_pick_routes")
spark.createDataFrame(pd.DataFrame(stop_rows)).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.planned_pick_route_stops")
spark.createDataFrame(pd.DataFrame(payloads)).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.planned_pick_route_payloads")

comparison = (
    spark.table(f"{FQ}.planned_pick_routes")
    .groupBy("wave_id", "dc_id", "layout_id")
    .agg(
        F.sum("baseline_seconds").alias("baseline_seconds"),
        F.sum("optimized_seconds").alias("optimized_seconds"),
        F.sum("savings_seconds").alias("savings_seconds"),
        F.avg("savings_pct").alias("avg_route_savings_pct"),
        F.sum("pick_lines").alias("pick_lines"),
        F.count("*").alias("orders"),
    )
)
comparison.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.pick_route_comparison")
print(f"Wrote pick route tables to {FQ}")

# COMMAND ----------

display(spark.table(f"{FQ}.pick_route_comparison"))
display(
    spark.table(f"{FQ}.planned_pick_routes")
    .select("route_id", "order_id", "picker_name", "pick_lines", "baseline_seconds", "optimized_seconds", "savings_seconds", "savings_pct")
    .orderBy(F.desc("savings_seconds"))
)
display(
    spark.table(f"{FQ}.planned_pick_route_stops")
    .where(F.col("strategy") == "optimized")
    .orderBy("route_id", "stop_seq")
    .limit(40)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production path
# MAGIC
# MAGIC This example uses Euclidean travel time over a simple slot map. Real
# MAGIC warehouse routing usually adds:
# MAGIC
# MAGIC - Directed aisle graphs and one-way travel rules.
# MAGIC - Congestion and equipment constraints.
# MAGIC - Batch picking, zone picking, or cart-capacity constraints.
# MAGIC - Fragility, hazmat, cold-chain, or high-value handling rules.
# MAGIC - A served optimizer endpoint for real-time rush-order scenarios.
# MAGIC
# MAGIC Notebook 06 shows how to package the same open-route logic behind MLflow
# MAGIC Model Serving for app-driven what-if calls. For a deeper industry pattern,
# MAGIC see [databricks-industry-solutions/optimized-picking](https://github.com/databricks-industry-solutions/optimized-picking).
