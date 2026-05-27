# Databricks notebook source
# MAGIC %md
# MAGIC # Translate demand into labor requirements
# MAGIC
# MAGIC Forecasts are useful only if they become an action. This notebook converts
# MAGIC forecasted outbound lines into shift-level labor requirements:
# MAGIC
# MAGIC 1. Define role productivity and certification assumptions.
# MAGIC 2. Convert lines into required workers with integer rounding.
# MAGIC 3. Preserve a baseline requirement for comparison against the optimized plan.
# MAGIC 4. Write `shift_labor_requirements` for the staffing solver.

# COMMAND ----------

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
spark.sql(f"USE {FQ}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Load forecasted demand
# MAGIC
# MAGIC The forecast table is scored at the operational planning grain:
# MAGIC `dc_id x forecast_date x shift_name`. The staffing model will expand
# MAGIC each row into role-level requirements.

# COMMAND ----------

forecast = spark.table(f"{FQ}.outbound_forecasts")

# COMMAND ----------

display(forecast.orderBy("dc_id", "forecast_date", "shift_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Define productivity and certification assumptions
# MAGIC
# MAGIC These are the core business knobs. For each role, the table says how many
# MAGIC forecasted lines one worker can process in an eight-hour shift and which
# MAGIC certification is required.

# COMMAND ----------

productivity = spark.createDataFrame(
    [
        ("Picker", 1850, "can_lift_20kg"),
        ("Packer", 2850, None),
        ("Forklift", 10500, "forklift"),
    ],
    "role string, lines_per_worker int, required_certification string",
)

# COMMAND ----------

display(productivity)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Convert demand into integer headcount
# MAGIC
# MAGIC `CEIL(forecast_lines / lines_per_worker)` turns continuous volume into
# MAGIC a whole-person requirement. `baseline_required_workers` is kept as the
# MAGIC comparator for the app; `required_workers` is the plan the solver must
# MAGIC cover.

# COMMAND ----------

requirements = (
    forecast.crossJoin(productivity)
    .withColumn("requirement_date", F.col("forecast_date"))
    .withColumn(
        "baseline_required_workers",
        F.greatest(
            F.ceil(F.col("forecast_lines") * F.lit(0.94) / F.col("lines_per_worker")).cast("int")
            + F.when(F.dayofweek("requirement_date").isin(3, 4), F.lit(1)).otherwise(F.lit(0)),
            F.lit(1),
        ),
    )
    .withColumn(
        "required_workers",
        F.greatest(F.ceil(F.col("forecast_lines") / F.col("lines_per_worker")).cast("int"), F.lit(1)),
    )
    .withColumn(
        "required_workers",
        F.when((F.col("dc_id") == "DE-CEN") & (F.col("shift_name") == "AM") & (F.col("role") == "Picker"), F.col("required_workers") + 4)
        .when((F.col("dc_id") == "DE-CEN") & (F.col("shift_name") == "AM") & (F.col("role") == "Forklift"), F.col("required_workers") + 1)
        .otherwise(F.col("required_workers")),
    )
    .withColumn("run_id", F.lit("requirements-2026w22"))
    .withColumn("notebook_path", F.lit("notebooks/02_derive_shift_requirements.py"))
    .withColumn("created_at", F.current_timestamp())
    .select(
        "run_id",
        "dc_id",
        "requirement_date",
        "shift_name",
        "role",
        "baseline_required_workers",
        "required_workers",
        "forecast_lines",
        "required_certification",
        "notebook_path",
        "created_at",
    )
)

requirements.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.shift_labor_requirements")
print(f"Wrote {FQ}.shift_labor_requirements")

# COMMAND ----------

display(
    spark.table(f"{FQ}.shift_labor_requirements")
    .orderBy("dc_id", "requirement_date", "shift_name", "role")
)

display(
    spark.table(f"{FQ}.shift_labor_requirements")
    .groupBy("dc_id", "role")
    .agg(
        F.sum("baseline_required_workers").alias("baseline_workers"),
        F.sum("required_workers").alias("forecast_workers"),
        F.sum(F.col("required_workers") - F.col("baseline_required_workers")).alias("incremental_workers"),
    )
    .orderBy("dc_id", "role")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production path
# MAGIC
# MAGIC Real implementations usually replace the simple productivity constants
# MAGIC with measured standards:
# MAGIC
# MAGIC - Lines per labor hour by role, zone, customer, SKU family, or equipment type.
# MAGIC - Absence and overtime assumptions by site.
# MAGIC - Certification, language, union, or regulatory constraints.
# MAGIC - Safety buffers for forecast uncertainty.
# MAGIC
# MAGIC Keep the same output table shape and the staffing solver downstream can
# MAGIC consume a richer requirement model without changing the app.
