# Databricks notebook source
# MAGIC %md
# MAGIC # Forecast outbound demand
# MAGIC
# MAGIC This notebook teaches the simplest useful "many model" forecasting pattern
# MAGIC on Databricks:
# MAGIC
# MAGIC 1. Read daily outbound history per `dc_id x shift_name`.
# MAGIC 2. Use `groupBy(...).applyInPandas(...)` to fit one small model per
# MAGIC    operational series in parallel.
# MAGIC 3. Keep a robust day-of-week seasonal baseline as a fallback and comparator.
# MAGIC 4. Apply known business-event overrides for planned promotions, backlog,
# MAGIC    maintenance windows, or customer waves.
# MAGIC 5. Write the next week's forecast to `outbound_forecasts`.
# MAGIC
# MAGIC The model is still compact enough to teach, but the execution pattern is
# MAGIC closer to production: one model per planning series, distributed by Spark,
# MAGIC with explicit fallbacks and uncertainty columns.

# COMMAND ----------

from datetime import timedelta

import numpy as np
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
HORIZON = int(widget("horizon_days", "7"))
FQ = f"{CATALOG}.{SCHEMA}"

spark.sql(f"USE {FQ}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Load and inspect the forecast series
# MAGIC
# MAGIC Each `dc_id x shift_name` pair is a separate operational planning series.
# MAGIC The `applyInPandas` step below will ship one series at a time to Python,
# MAGIC fit locally, and return the forecast rows to Spark.

# COMMAND ----------

history = spark.table(f"{FQ}.historical_outbound_volume")
last_day = history.agg(F.max("activity_date").alias("max_date")).first()["max_date"]
forecast_start = last_day + timedelta(days=1)

series_summary = (
    history
    .groupBy("dc_id", "shift_name")
    .agg(
        F.min("activity_date").alias("first_activity_date"),
        F.max("activity_date").alias("last_activity_date"),
        F.count("*").alias("observations"),
        F.round(F.avg("outbound_lines"), 0).alias("avg_lines"),
        F.round(F.stddev("outbound_lines"), 0).alias("stddev_lines"),
    )
)

# COMMAND ----------

display(series_summary.orderBy("dc_id", "shift_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Fit one forecast per DC and shift in parallel
# MAGIC
# MAGIC `applyInPandas` is the key pattern. Spark groups the data by `dc_id` and
# MAGIC `shift_name`, then runs `fit_and_forecast` independently for each group.
# MAGIC That gives you a scalable path from a handful of DCs to thousands of
# MAGIC customer, route, SKU-family, or shift-level series.
# MAGIC
# MAGIC Inside each group we:
# MAGIC
# MAGIC - Clip extreme historical values using an IQR fence so one weird day does
# MAGIC   not dominate the model.
# MAGIC - Build a robust same-day-of-week baseline and recent trend multiplier.
# MAGIC - Try a small `StatsForecast` AutoARIMA model.
# MAGIC - Fall back to the seasonal-trend baseline if AutoARIMA cannot fit.

# COMMAND ----------

OUTPUT_SCHEMA = """
dc_id string,
shift_name string,
forecast_date date,
baseline_lines int,
stat_forecast_lines int,
forecast_low_lines int,
forecast_high_lines int,
cartons int,
trend_multiplier double,
seasonal_error double,
model_name string
"""


def _clip_outliers(values: pd.Series) -> pd.Series:
    q1 = values.quantile(0.25)
    q3 = values.quantile(0.75)
    iqr = q3 - q1
    if pd.isna(iqr) or iqr <= 0:
        return values.clip(lower=0)
    return values.clip(lower=max(q1 - 1.5 * iqr, 0), upper=q3 + 1.5 * iqr)


def _seasonal_trend_forecast(pdf: pd.DataFrame, horizon: int) -> pd.DataFrame:
    pdf = pdf.sort_values("ds").copy()
    pdf["dow"] = pdf["ds"].dt.dayofweek
    pdf["y_clipped"] = _clip_outliers(pdf["y"].astype(float))
    global_median = float(pdf["y_clipped"].median())
    global_median = max(global_median, 1.0)

    recent = pdf.tail(21)["y_clipped"].median()
    prior = pdf.iloc[:-21]["y_clipped"].tail(56).median()
    if pd.isna(recent) or recent <= 0:
        recent = global_median
    if pd.isna(prior) or prior <= 0:
        prior = global_median
    trend_multiplier = float(np.clip(recent / prior, 0.82, 1.28))

    future_dates = pd.date_range(pdf["ds"].max() + pd.Timedelta(days=1), periods=horizon, freq="D")
    rows = []
    errors = []
    for forecast_date in future_dates:
        dow_history = pdf[pdf["dow"] == forecast_date.dayofweek].tail(8)
        baseline = float(dow_history["y_clipped"].median()) if len(dow_history) else global_median
        error = float((dow_history["y_clipped"] - baseline).abs().median()) if len(dow_history) > 1 else baseline * 0.12
        errors.append(error)
        y_hat = baseline * trend_multiplier
        rows.append(
            {
                "forecast_date": forecast_date.date(),
                "baseline_lines": int(round(max(baseline, 1.0))),
                "stat_forecast_lines": int(round(max(y_hat, 1.0))),
                "forecast_low_lines": int(round(max(y_hat - 1.28 * error, 1.0))),
                "forecast_high_lines": int(round(max(y_hat + 1.28 * error, 1.0))),
            }
        )
    out = pd.DataFrame(rows)
    out["trend_multiplier"] = trend_multiplier
    out["seasonal_error"] = float(np.median(errors)) if errors else 0.0
    out["model_name"] = "seasonal-trend"
    return out


def fit_and_forecast(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.sort_values("activity_date").copy()
    pdf["ds"] = pd.to_datetime(pdf["activity_date"])
    pdf["y"] = pdf["outbound_lines"].astype(float)
    pdf["cartons_per_line"] = (pdf["cartons"].astype(float) / pdf["y"].clip(lower=1.0)).replace([np.inf, -np.inf], np.nan)

    seasonal = _seasonal_trend_forecast(pdf, HORIZON)
    forecast = seasonal.copy()
    forecast["model_name"] = "seasonal-trend"

    try:
        from statsforecast import StatsForecast
        from statsforecast.models import AutoARIMA

        model_input = pdf[["ds", "y"]].copy()
        model_input["unique_id"] = f"{pdf['dc_id'].iloc[0]}|{pdf['shift_name'].iloc[0]}"
        model_input["y"] = _clip_outliers(model_input["y"])

        sf = StatsForecast(models=[AutoARIMA(season_length=7)], freq="D", n_jobs=1)
        model_forecast = sf.forecast(df=model_input[["unique_id", "ds", "y"]], h=HORIZON, level=[80])
        model_forecast = model_forecast.rename(
            columns={
                "ds": "forecast_date",
                "AutoARIMA": "stat_forecast_lines",
                "AutoARIMA-lo-80": "forecast_low_lines",
                "AutoARIMA-hi-80": "forecast_high_lines",
            }
        )
        if len(model_forecast) == HORIZON and model_forecast["stat_forecast_lines"].notna().all():
            forecast["stat_forecast_lines"] = model_forecast["stat_forecast_lines"].clip(lower=1.0).round().astype(int).to_numpy()
            forecast["forecast_low_lines"] = model_forecast["forecast_low_lines"].clip(lower=1.0).round().astype(int).to_numpy()
            forecast["forecast_high_lines"] = model_forecast["forecast_high_lines"].clip(lower=1.0).round().astype(int).to_numpy()
            forecast["model_name"] = "autoarima"
    except Exception:
        # Keep the robust seasonal-trend forecast. In production, log the error
        # as a model-quality metric rather than failing the whole batch.
        pass

    cartons_per_line = pdf["cartons_per_line"].dropna().median()
    if pd.isna(cartons_per_line) or cartons_per_line <= 0:
        cartons_per_line = 1 / 7.2
    forecast["cartons"] = (forecast["stat_forecast_lines"] * cartons_per_line).round().clip(lower=1).astype(int)
    forecast["dc_id"] = pdf["dc_id"].iloc[0]
    forecast["shift_name"] = pdf["shift_name"].iloc[0]
    return forecast[
        [
            "dc_id",
            "shift_name",
            "forecast_date",
            "baseline_lines",
            "stat_forecast_lines",
            "forecast_low_lines",
            "forecast_high_lines",
            "cartons",
            "trend_multiplier",
            "seasonal_error",
            "model_name",
        ]
    ]


n_series = history.select("dc_id", "shift_name").distinct().count()
spark.conf.set("spark.sql.shuffle.partitions", str(max(n_series, 8)))

series_forecasts = (
    history
    .select("activity_date", "dc_id", "shift_name", "outbound_lines", "cartons")
    .groupBy("dc_id", "shift_name")
    .applyInPandas(fit_and_forecast, schema=OUTPUT_SCHEMA)
)

# COMMAND ----------

display(series_forecasts.orderBy("dc_id", "shift_name", "forecast_date"))

display(
    series_forecasts
    .groupBy("dc_id", "shift_name", "model_name")
    .agg(
        F.round(F.avg("trend_multiplier"), 3).alias("avg_trend_multiplier"),
        F.round(F.avg("seasonal_error"), 0).alias("avg_seasonal_error"),
        F.round(F.avg("stat_forecast_lines"), 0).alias("avg_stat_forecast_lines"),
    )
    .orderBy("dc_id", "shift_name")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Layer in known business events
# MAGIC
# MAGIC A statistical model should not be the only source of truth. Planners often
# MAGIC already know about flash sales, carrier cutoffs, maintenance windows,
# MAGIC labor actions, or customer launch waves. `story_spike` is a stand-in for
# MAGIC those overrides. Values above 1.0 create demand spikes; values below 1.0
# MAGIC create planned softness.

# COMMAND ----------

# Forward-looking demand stories per DC. Each row multiplies the seasonal
# baseline by `story_spike` for the matching (dc_id, dow, shift_name) cell so
# the forecast curve clearly diverges from baseline at every DC.
# dayofweek: 1=Sun, 2=Mon, 3=Tue, 4=Wed, 5=Thu, 6=Fri, 7=Sat.
story_rows = [
    # Rhine Valley: long-running automotive JIT spike on Thursday AM plus a Wednesday Night softening.
    ("DE-CEN", 5, "AM", 1.42, "Automotive JIT volume surge"),
    ("DE-CEN", 4, "Night", 0.88, "Quiet pre-spike night"),
    # Tilburg: e-commerce flash sale midweek, pack-station heavy.
    ("NL-TIL", 3, "AM", 1.25, "Flash sale ramp"),
    ("NL-TIL", 3, "PM", 1.30, "Flash sale peak"),
    ("NL-TIL", 4, "AM", 1.18, "Backorder catch-up"),
    ("NL-TIL", 7, "Night", 0.82, "Saturday wind-down"),
    # Prague: weekend industrial replenishment carries into Monday AM.
    ("CZ-PRG", 7, "Night", 1.32, "Weekend industrial replenishment"),
    ("CZ-PRG", 1, "Night", 1.28, "Sunday night staging"),
    ("CZ-PRG", 2, "AM", 1.18, "Monday backlog"),
    ("CZ-PRG", 5, "PM", 0.86, "Mid-week trough"),
    # Vienna: regulated meds push Monday/Wednesday AM, early Friday PM shutdown.
    ("AT-VIE", 2, "AM", 1.22, "Regulated meds wave"),
    ("AT-VIE", 4, "AM", 1.16, "Top-up wave"),
    ("AT-VIE", 6, "PM", 0.78, "Friday early shutdown"),
    # Midlands: returns flood Monday, cross-border Friday PM, Saturday closure.
    ("UK-MID", 2, "AM", 1.24, "Returns flood"),
    ("UK-MID", 2, "PM", 1.18, "Returns inspection"),
    ("UK-MID", 6, "PM", 1.28, "Cross-border Friday"),
    ("UK-MID", 7, "AM", 0.74, "Saturday closure"),
]
story = spark.createDataFrame(
    story_rows,
    "dc_id string, dow int, shift_name string, story_spike double, story_label string",
)

display(story.orderBy("dc_id", "dow", "shift_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Score the weekly forecast
# MAGIC
# MAGIC `baseline_lines` is the robust same-day-of-week comparator.
# MAGIC `stat_forecast_lines` is the per-series model forecast before business
# MAGIC overrides. `forecast_lines` is the operational plan after applying the
# MAGIC planner-known story adjustments. The app uses the gap between
# MAGIC `baseline_lines` and `forecast_lines` to show where staffing action is
# MAGIC required.

# COMMAND ----------

forecast = (
    series_forecasts
    .withColumn("dow", F.dayofweek("forecast_date"))
    .join(story, ["dc_id", "dow", "shift_name"], "left")
    .withColumn("story_spike", F.coalesce(F.col("story_spike"), F.lit(1.0)))
    .withColumn("forecast_lines", F.round(F.col("stat_forecast_lines") * F.col("story_spike")).cast("int"))
    .withColumn("forecast_low_lines", F.round(F.col("forecast_low_lines") * F.col("story_spike")).cast("int"))
    .withColumn("forecast_high_lines", F.round(F.col("forecast_high_lines") * F.col("story_spike")).cast("int"))
    .withColumn("cartons", F.round(F.col("cartons") * F.col("story_spike")).cast("int"))
    .withColumn("sla_risk_lines", F.greatest(F.col("forecast_lines") - F.col("baseline_lines") - F.lit(1800), F.lit(0)).cast("int"))
    .withColumn("run_id", F.lit("forecast-2026w22"))
    .withColumn("notebook_path", F.lit("notebooks/01_forecast_outbound_demand.py"))
    .withColumn("created_at", F.current_timestamp())
    .select(
        "run_id",
        "dc_id",
        "forecast_date",
        "shift_name",
        "forecast_lines",
        "baseline_lines",
        "cartons",
        "sla_risk_lines",
        "forecast_low_lines",
        "forecast_high_lines",
        "stat_forecast_lines",
        "trend_multiplier",
        "seasonal_error",
        "model_name",
        "story_spike",
        "story_label",
        "notebook_path",
        "created_at",
    )
)

forecast.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.outbound_forecasts")
print(f"Wrote {FQ}.outbound_forecasts")

# COMMAND ----------

display(
    spark.table(f"{FQ}.outbound_forecasts")
    .withColumn("delta_lines", F.col("forecast_lines") - F.col("baseline_lines"))
    .select("dc_id", "forecast_date", "shift_name", "model_name", "baseline_lines", "stat_forecast_lines", "forecast_lines", "forecast_low_lines", "forecast_high_lines", "story_label", "delta_lines")
    .orderBy("dc_id", "forecast_date", "shift_name")
)

display(
    spark.table(f"{FQ}.outbound_forecasts")
    .groupBy("dc_id")
    .agg(
        F.countDistinct("model_name").alias("model_types"),
        F.round(F.avg("forecast_lines"), 0).alias("avg_forecast_lines"),
        F.round(F.avg("baseline_lines"), 0).alias("avg_baseline_lines"),
        F.max(F.col("forecast_lines") - F.col("baseline_lines")).alias("max_positive_delta"),
        F.min(F.col("forecast_lines") - F.col("baseline_lines")).alias("max_negative_delta"),
    )
    .orderBy("dc_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production path
# MAGIC
# MAGIC This notebook is the first rung of the many-model ladder: one model per
# MAGIC operational series, distributed by Spark with `applyInPandas`. To scale it
# MAGIC up, keep the same input/output contract and swap the local model function
# MAGIC for a richer forecasting framework:
# MAGIC
# MAGIC - Train one model per `dc_id x shift_name` or per finer operational grain
# MAGIC   such as customer, SKU family, route, and shift.
# MAGIC - Backtest candidate models and select by error metric.
# MAGIC - Track forecasts and metrics with MLflow.
# MAGIC - Write the winning scored horizon back to `outbound_forecasts`.
# MAGIC
# MAGIC The companion accelerator is
# MAGIC [databricks-industry-solutions/many-model-forecasting](https://github.com/databricks-industry-solutions/many-model-forecasting).
