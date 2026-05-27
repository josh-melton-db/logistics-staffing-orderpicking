# Databricks notebook source
# MAGIC %md
# MAGIC # Solve a staffing MILP
# MAGIC
# MAGIC This notebook turns role-level labor requirements into named worker
# MAGIC assignments. It uses a mixed-integer linear program with:
# MAGIC
# MAGIC - **Decision variables**: assign worker `w` to requirement `r`, plus shortage variables.
# MAGIC - **Coverage constraints**: assigned workers + shortage must meet demand.
# MAGIC - **Eligibility constraints**: role, site, certification, and synthetic availability.
# MAGIC - **Work rules**: one shift per worker per day and max shifts per week.
# MAGIC - **Objective**: minimize labor cost, worker activation cost, and high shortage penalties.
# MAGIC
# MAGIC The point is not to model every labor rule; it is to show the reusable
# MAGIC structure of a staffing optimizer.

# COMMAND ----------

from collections import defaultdict
from datetime import datetime, timezone

import pandas as pd
import pulp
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
RUN_ID = "staffing-2026w22-basic"
spark.sql(f"USE {FQ}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Load requirements, workers, and certifications
# MAGIC
# MAGIC The solver is intentionally local after reading Spark tables. That works
# MAGIC here because the weekly planning problem is small enough for PuLP/CBC.
# MAGIC For larger sites, split by DC/date or move to a commercial solver.

# COMMAND ----------

requirements_pdf = spark.table(f"{FQ}.shift_labor_requirements").toPandas()
workers_pdf = spark.table(f"{FQ}.workers").toPandas()
certs_pdf = spark.table(f"{FQ}.worker_certifications").toPandas()

worker_certs = certs_pdf.groupby("worker_id")["certification"].apply(set).to_dict()
workers = workers_pdf.to_dict("records")
requirements = requirements_pdf.to_dict("records")

# COMMAND ----------

display(spark.table(f"{FQ}.shift_labor_requirements").orderBy("dc_id", "requirement_date", "shift_name", "role"))
display(
    spark.table(f"{FQ}.workers")
    .groupBy("dc_id", "role")
    .count()
    .orderBy("dc_id", "role")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create decision variables and eligibility
# MAGIC
# MAGIC A binary variable `x_worker_requirement` exists only when the worker can
# MAGIC legally cover the requirement. The synthetic unavailability pattern keeps
# MAGIC the example deterministic while showing where real absence calendars fit.

# COMMAND ----------

problem = pulp.LpProblem("eu_weekly_staffing", pulp.LpMinimize)
assign_vars: dict[tuple[str, int], pulp.LpVariable] = {}
shortage_vars: dict[int, pulp.LpVariable] = {}
eligible_by_requirement: dict[int, list[str]] = defaultdict(list)

for req_idx, req in enumerate(requirements):
    shortage_vars[req_idx] = pulp.LpVariable(f"shortage_{req_idx}", lowBound=0, cat="Integer")
    for worker in workers:
        has_role = worker["role"] == req["role"]
        same_dc = worker["dc_id"] == req["dc_id"]
        required_cert = req.get("required_certification")
        has_cert = required_cert is None or required_cert in worker_certs.get(worker["worker_id"], set())
        # Keep a small reproducible unavailability pattern while leaving enough capacity
        # for the precomputed optimized plan to fully cover the forecast.
        unavailable = (hash(f"{worker['worker_id']}-{req['requirement_date']}-{req['shift_name']}") % 23) == 0
        if same_dc and has_role and has_cert and not unavailable:
            var = pulp.LpVariable(f"x_{worker['worker_id']}_{req_idx}", lowBound=0, upBound=1, cat="Binary")
            assign_vars[(worker["worker_id"], req_idx)] = var
            eligible_by_requirement[req_idx].append(worker["worker_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Add coverage and work-rule constraints
# MAGIC
# MAGIC Coverage constraints enforce demand. Work-rule constraints cap worker load.
# MAGIC The `active_worker` variable adds a fixed activation cost, which encourages
# MAGIC the solver to reuse workers across multiple shifts instead of spreading
# MAGIC everyone thinly across one shift.

# COMMAND ----------

for req_idx, req in enumerate(requirements):
    problem += (
        pulp.lpSum(assign_vars[(worker_id, req_idx)] for worker_id in eligible_by_requirement[req_idx])
        + shortage_vars[req_idx]
        >= int(req["required_workers"]),
        f"coverage_{req_idx}",
    )

requirements_by_date = defaultdict(list)
for req_idx, req in enumerate(requirements):
    requirements_by_date[(req["requirement_date"], req["shift_name"])].append(req_idx)

# Activation indicator: 1 if a worker takes any shift this week. The objective
# pays a fixed activation cost so the solver prefers reusing the same worker
# across multiple shifts rather than spreading work across many workers with
# only one shift each.
ACTIVATION_COST_EUR = 60.0
worker_active: dict[str, pulp.LpVariable] = {}

for worker in workers:
    worker_id = worker["worker_id"]
    worker_req_indices = [req_idx for req_idx, _ in enumerate(requirements) if (worker_id, req_idx) in assign_vars]
    if not worker_req_indices:
        continue
    active_var = pulp.LpVariable(f"active_{worker_id}", cat="Binary")
    worker_active[worker_id] = active_var
    problem += (
        pulp.lpSum(assign_vars[(worker_id, req_idx)] for req_idx in worker_req_indices)
        <= int(worker["max_shifts_per_week"]) * active_var,
        f"link_active_{worker_id}",
    )
    by_day: dict[str, list[int]] = defaultdict(list)
    for req_idx in worker_req_indices:
        by_day[str(requirements[req_idx]["requirement_date"])].append(req_idx)
    for day, req_indices in by_day.items():
        problem += (
            pulp.lpSum(assign_vars[(worker_id, req_idx)] for req_idx in req_indices) <= 1,
            f"one_shift_per_day_{worker_id}_{day}",
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Minimize cost and solve
# MAGIC
# MAGIC The shortage penalty is intentionally much larger than wage cost, so the
# MAGIC optimizer covers requirements whenever feasible. If shortages appear,
# MAGIC they are a real signal that the roster/certification pool is insufficient.

# COMMAND ----------

cost_terms = []
worker_by_id = {worker["worker_id"]: worker for worker in workers}
for (worker_id, req_idx), var in assign_vars.items():
    req = requirements[req_idx]
    worker = worker_by_id[worker_id]
    shift_hours = 8
    premium = 1.08 if req["shift_name"] == "Night" else 1.0
    cost_terms.append(var * float(worker["base_rate_eur"]) * shift_hours * premium)
cost_terms.extend(active_var * ACTIVATION_COST_EUR for active_var in worker_active.values())
cost_terms.extend(shortage * 10_000 for shortage in shortage_vars.values())
problem += pulp.lpSum(cost_terms)

solver = pulp.PULP_CBC_CMD(msg=False, timeLimit=120)
status_code = problem.solve(solver)
status = pulp.LpStatus[status_code]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Materialize assignments and coverage diagnostics
# MAGIC
# MAGIC The app reads three tables: detailed assignments, detailed coverage, and
# MAGIC a DC-level summary. The diagnostic displays below are the first things to
# MAGIC inspect when changing constraints or costs.

# COMMAND ----------

assignment_rows = []
coverage_rows = []
created_at = datetime.now(timezone.utc)
for req_idx, req in enumerate(requirements):
    assigned = 0
    for worker_id in eligible_by_requirement[req_idx]:
        var = assign_vars[(worker_id, req_idx)]
        if (var.value() or 0) > 0.5:
            worker = worker_by_id[worker_id]
            assigned += 1
            cert_values = sorted(worker_certs.get(worker_id, set()))
            shift_hours = 8
            premium = 1.08 if req["shift_name"] == "Night" else 1.0
            assignment_rows.append(
                {
                    "run_id": RUN_ID,
                    "dc_id": req["dc_id"],
                    "requirement_date": req["requirement_date"],
                    "shift_name": req["shift_name"],
                    "role": req["role"],
                    "baseline_required_workers": int(req.get("baseline_required_workers") or 0),
                    "worker_id": worker_id,
                    "worker_name": worker["worker_name"],
                    "certifications": ",".join(cert_values),
                    "cost_eur": round(float(worker["base_rate_eur"]) * shift_hours * premium, 2),
                    "notebook_path": "notebooks/03_solve_staffing_plan.py",
                    "created_at": created_at,
                }
            )
    required = int(req["required_workers"])
    shortage = int(round(shortage_vars[req_idx].value() or 0))
    coverage_rows.append(
        {
            "run_id": RUN_ID,
            "dc_id": req["dc_id"],
            "requirement_date": req["requirement_date"],
            "shift_name": req["shift_name"],
            "role": req["role"],
            "baseline_required_workers": int(req.get("baseline_required_workers") or 0),
            "required_workers": required,
            "assigned_workers": assigned,
            "shortage_workers": shortage,
            "coverage_pct": float(assigned / required) if required else 1.0,
            "solver_status": status,
            "notebook_path": "notebooks/03_solve_staffing_plan.py",
            "created_at": created_at,
        }
    )

assignments_df = spark.createDataFrame(pd.DataFrame(assignment_rows))
coverage_df = spark.createDataFrame(pd.DataFrame(coverage_rows))

assignments_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.staffing_assignments")
coverage_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.staffing_coverage_detail")

summary = (
    coverage_df
    .groupBy("run_id", "dc_id")
    .agg(
        F.sum("required_workers").alias("required_workers"),
        F.sum("assigned_workers").alias("assigned_workers"),
        F.sum("shortage_workers").alias("shortage_workers"),
        F.avg("coverage_pct").alias("coverage_pct"),
        F.first("solver_status").alias("solver_status"),
        F.first("notebook_path").alias("notebook_path"),
        F.first("created_at").alias("created_at"),
    )
    .join(
        assignments_df.groupBy("run_id", "dc_id").agg(F.round(F.sum("cost_eur"), 2).alias("weekly_cost_eur")),
        ["run_id", "dc_id"],
        "left",
    )
)
summary.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.staffing_coverage_summary")
print(f"Solver status: {status}. Wrote staffing tables to {FQ}.")

# COMMAND ----------

display(spark.table(f"{FQ}.staffing_coverage_summary").orderBy("dc_id"))

display(
    spark.table(f"{FQ}.staffing_assignments")
    .groupBy("dc_id", "worker_id", "worker_name", "role")
    .agg(F.count("*").alias("assigned_shifts"), F.round(F.sum("cost_eur"), 2).alias("weekly_cost_eur"))
    .orderBy(F.desc("assigned_shifts"), "dc_id", "worker_name")
    .limit(30)
)

display(
    spark.table(f"{FQ}.staffing_coverage_detail")
    .where(F.col("shortage_workers") > 0)
    .orderBy("dc_id", "requirement_date", "shift_name", "role")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production path
# MAGIC
# MAGIC The same MILP skeleton can absorb more rules:
# MAGIC
# MAGIC - Overtime, agency labor, and premium pay.
# MAGIC - Fairness constraints across weekends, nights, and overtime.
# MAGIC - Rest-period and labor-law constraints.
# MAGIC - Skill matrices and expiring credentials.
# MAGIC - Stochastic absence buffers or robust optimization.
# MAGIC
# MAGIC Keep the output table contracts and the app will continue to show the
# MAGIC recommended plan and graph.
# MAGIC
# MAGIC For a deeper staffing optimization pattern that uses GPU acceleration,
# MAGIC see https://github.com/josh-melton-db/staffing-gpu-optimization.
