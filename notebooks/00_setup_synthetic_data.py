# Databricks notebook source
# MAGIC %md
# MAGIC # Build the operational source tables
# MAGIC
# MAGIC This notebook creates the minimal source-table contract used by the rest
# MAGIC of the logistics planning workflow:
# MAGIC
# MAGIC 1. Distribution centers, shifts, workers, certifications, and product-zone mappings.
# MAGIC 2. Historical outbound volume by DC, day, and shift for demand forecasting.
# MAGIC 3. Orders and order lines for warehouse pick-route optimization.
# MAGIC 4. Warehouse layout JSON files in a Unity Catalog volume.
# MAGIC
# MAGIC In a real deployment, replace this notebook with ingestion from WMS,
# MAGIC labor-management, order-management, and slot-master systems. The downstream
# MAGIC notebooks can stay the same if those systems land the same table shapes.

# COMMAND ----------

import json
from datetime import date, timedelta

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BooleanType, DoubleType, IntegerType, StringType, StructField, StructType


def widget(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
    except Exception:
        return default


CATALOG = widget("catalog", "main")
SCHEMA = widget("schema", "logistics_staffing_orderpicking")
FQ = f"{CATALOG}.{SCHEMA}"
VOLUME = "layouts"
LAYOUT_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
SEED = 42

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.{VOLUME}")
spark.sql(f"USE {FQ}")


def save_table(df, table_name: str) -> None:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.{table_name}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Define the network, shifts, and worker pool
# MAGIC
# MAGIC These tables are small dimensions that most workforce and fulfillment
# MAGIC pipelines already have somewhere: sites, shifts, roles, pay rates, and
# MAGIC certifications. The synthetic values are tuned to create a realistic
# MAGIC multi-site EU logistics story, but the contract is generic.

# COMMAND ----------

dcs = [
    ("DE-CEN", "Rhine Valley DC", "Rhine Valley", "Germany", "layout-central-eu", 482000, 18, 0.17, "Automotive JIT and high-tech fulfillment spike on Thursday AM."),
    ("NL-TIL", "Tilburg DC", "Tilburg", "Netherlands", "layout-tilburg", 336000, 7, 0.08, "Fashion and e-commerce cross-border wave remains stable."),
    ("CZ-PRG", "Prague DC", "Prague", "Czech Republic", "layout-prague", 291000, 11, 0.12, "Eastern EU industrial replenishment creates weekend backlog risk."),
    ("AT-VIE", "Vienna DC", "Vienna", "Austria", "layout-vienna", 184000, 4, 0.05, "Healthcare and regulated goods run close to plan."),
    ("UK-MID", "Midlands DC", "Leicester", "United Kingdom", "layout-midlands", 248000, 9, 0.10, "UK e-commerce returns wave increases pack-station load."),
]
dc_schema = "dc_id string, name string, city string, country string, layout_id string, weekly_lines int, labor_gap int, sla_risk double, story string"
save_table(spark.createDataFrame(dcs, dc_schema), "distribution_centers")
save_table(spark.createDataFrame(dcs, dc_schema), "network_overview")

shifts = [
    ("AM", 6, 14),
    ("PM", 14, 22),
    ("Night", 22, 6),
]
save_table(spark.createDataFrame(shifts, "shift_name string, start_hour int, end_hour int"), "shifts")

certifications = [
    ("forklift", "Forklift certified"),
    ("can_lift_20kg", "Can lift 20kg repeatedly"),
    ("cold_chain", "Cold-chain handling"),
    ("hazmat", "Hazmat handling"),
    ("high_value_electronics", "High-value electronics handling"),
]
save_table(spark.createDataFrame(certifications, "certification string, description string"), "certifications")

worker_count = 1500
roles = F.array(F.lit("Picker"), F.lit("Packer"), F.lit("Forklift"))


@F.pandas_udf(StringType())
def fake_worker_name(ids: pd.Series) -> pd.Series:
    from faker import Faker

    locales = ["de_DE", "nl_NL", "cs_CZ", "en_GB"]
    names = []
    for value in ids.astype(int):
        fake = Faker(locales[value % len(locales)])
        fake.seed_instance(SEED + int(value))
        names.append(fake.name())
    return pd.Series(names)


worker_df = (
    spark.range(worker_count)
    .withColumn("worker_id", F.format_string("W-%03d", F.col("id") + 1))
    .withColumn("dc_idx", (F.col("id") % F.lit(len(dcs))).cast("int"))
    .withColumn("dc_id", F.array(*[F.lit(row[0]) for row in dcs])[F.col("dc_idx")])
    .withColumn("role", roles[(F.col("id") % 3).cast("int")])
    .withColumn("worker_name", fake_worker_name(F.col("id")))
    .withColumn("base_rate_eur", F.round(F.lit(17.5) + (F.col("id") % 11) * F.lit(0.8), 2))
    .withColumn("max_shifts_per_week", F.when(F.col("id") % 9 == 0, F.lit(4)).otherwise(F.lit(5)))
    .select("worker_id", "worker_name", "dc_id", "role", "base_rate_eur", "max_shifts_per_week")
)
save_table(worker_df, "workers")

worker_certs = (
    worker_df
    .select("worker_id", "role")
    .withColumn(
        "certifications",
        F.expr(
            """
            filter(
              array(
                CASE WHEN role = 'Forklift' THEN 'forklift' END,
                CASE WHEN role IN ('Picker', 'Forklift') THEN 'can_lift_20kg' END,
                CASE WHEN pmod(xxhash64(worker_id, 'cold_chain'), 100) >= 72 THEN 'cold_chain' END,
                CASE WHEN pmod(xxhash64(worker_id, 'hazmat'), 100) >= 84 THEN 'hazmat' END,
                CASE WHEN pmod(xxhash64(worker_id, 'high_value_electronics'), 100) >= 62 THEN 'high_value_electronics' END
              ),
              cert -> cert IS NOT NULL
            )
            """
        ),
    )
    .select("worker_id", F.explode("certifications").alias("certification"))
)
save_table(worker_certs, "worker_certifications")

# COMMAND ----------

display(spark.table(f"{FQ}.distribution_centers"))
display(
    spark.table(f"{FQ}.workers")
    .groupBy("dc_id", "role")
    .count()
    .orderBy("dc_id", "role")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create product and zone-master data
# MAGIC
# MAGIC Pick-route optimization needs to know which warehouse zone each SKU lives
# MAGIC in. The route notebook later joins `order_lines` to this product-zone
# MAGIC mapping before solving an open route through the warehouse.

# COMMAND ----------

product_families = [
    ("AUTO-JIT", "Automotive JIT components", "automotive", "can_lift_20kg"),
    ("ELEC-HV", "High-value electronics", "electronics", "high_value_electronics"),
    ("MED-CC", "Healthcare cold chain", "healthcare", "cold_chain"),
    ("HAZ-REG", "Regulated hazmat goods", "industrial", "hazmat"),
    ("ECOM-LITE", "E-commerce light goods", "ecommerce", None),
]
save_table(spark.createDataFrame(product_families, "product_family string, description string, vertical string, required_certification string"), "product_families")

products = (
    spark.range(700)
    .withColumn("product_id", F.format_string("SKU-%04d", F.col("id") + 1))
    .withColumn("family_idx", (F.col("id") % len(product_families)).cast("int"))
    .withColumn("product_family", F.array(*[F.lit(row[0]) for row in product_families])[F.col("family_idx")])
    .withColumn("zone_id", (F.col("id") % 35 + 1).cast("int"))
    .withColumn("lines_per_case", (F.col("id") % 8 + 2).cast("int"))
    .select("product_id", "product_family", "zone_id", "lines_per_case")
)
save_table(products, "products")
save_table(products.select("product_id", "zone_id"), "product_zone_assignments")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Generate demand history for forecasting
# MAGIC
# MAGIC The forecast notebook needs historical volume at the same grain it will
# MAGIC score: `dc_id`, `shift_name`, and date. The knobs below create weekday,
# MAGIC shift, DC, trend, and event effects. On real data, this table usually
# MAGIC comes from shipment confirmations or WMS outbound lines.

# COMMAND ----------

start_date = date(2026, 1, 1)
hist_days = 145
historical = (
    spark.range(hist_days * len(dcs) * len(shifts))
    .withColumn("day_idx", (F.col("id") / (len(dcs) * len(shifts))).cast("int"))
    .withColumn("dc_idx", ((F.col("id") / len(shifts)) % len(dcs)).cast("int"))
    .withColumn("shift_idx", (F.col("id") % len(shifts)).cast("int"))
    .withColumn("dc_id", F.array(*[F.lit(row[0]) for row in dcs])[F.col("dc_idx")])
    .withColumn("shift_name", F.array(*[F.lit(row[0]) for row in shifts])[F.col("shift_idx")])
    .withColumn("activity_date", F.date_add(F.lit(start_date.isoformat()), F.col("day_idx")))
    .withColumn("weekday_multiplier", F.when(F.dayofweek("activity_date").isin(2, 3, 4, 5), F.lit(1.12)).otherwise(F.lit(0.86)))
    .withColumn("shift_multiplier", F.when(F.col("shift_name") == "PM", F.lit(1.08)).when(F.col("shift_name") == "Night", F.lit(0.72)).otherwise(F.lit(1.0)))
    .withColumn("dc_multiplier", F.array(*[F.lit(v) for v in [1.35, 1.00, 0.92, 0.72, 0.84]])[F.col("dc_idx")])
    .withColumn("trend", F.lit(1.0) + F.col("day_idx") * F.lit(0.0018))
    .withColumn("event_spike", F.when((F.col("dc_id") == "DE-CEN") & (F.col("day_idx") > 110) & (F.dayofweek("activity_date") == 5) & (F.col("shift_name") == "AM"), F.lit(1.42)).otherwise(F.lit(1.0)))
    .withColumn("outbound_lines", F.round(F.lit(11500) * F.col("weekday_multiplier") * F.col("shift_multiplier") * F.col("dc_multiplier") * F.col("trend") * F.col("event_spike") + F.rand(SEED) * 1200).cast("int"))
    .withColumn("cartons", F.round(F.col("outbound_lines") / F.lit(7.2)).cast("int"))
    .select("activity_date", "dc_id", "shift_name", "outbound_lines", "cartons")
)
save_table(historical, "historical_outbound_volume")

# COMMAND ----------

display(
    spark.table(f"{FQ}.historical_outbound_volume")
    .groupBy("dc_id", "shift_name")
    .agg(
        F.round(F.avg("outbound_lines"), 0).alias("avg_lines"),
        F.round(F.max("outbound_lines"), 0).alias("max_lines"),
        F.count("*").alias("days"),
    )
    .orderBy("dc_id", "shift_name")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create orders and order lines for warehouse routing
# MAGIC
# MAGIC The route-optimization notebook reads `orders` and `order_lines`, groups
# MAGIC each order into the set of zones it must visit, then compares a baseline
# MAGIC pick sequence with an optimized sequence.

# COMMAND ----------

orders = (
    spark.range(3000)
    .withColumn("order_id", F.format_string("ORD-%06d", F.col("id") + 1))
    .withColumn("dc_id", F.array(*[F.lit(row[0]) for row in dcs])[(F.col("id") % len(dcs)).cast("int")])
    .withColumn("shift_name", F.array(*[F.lit(row[0]) for row in shifts])[(F.col("id") % len(shifts)).cast("int")])
    .withColumn("wave_id", F.when(F.col("dc_id") == "DE-CEN", F.lit("wave-de-cen-thu-am")).otherwise(F.concat(F.lit("wave-"), F.lower(F.col("dc_id")))))
    .withColumn("priority", F.when((F.col("dc_id") == "DE-CEN") & (F.col("id") % 13 == 0), F.lit("rush")).otherwise(F.lit("standard")))
    .select("order_id", "dc_id", "shift_name", "wave_id", "priority")
)
save_table(orders, "orders")

order_lines = (
    spark.range(36000)
    .withColumn("order_id", F.format_string("ORD-%06d", (F.col("id") % 3000) + 1))
    .withColumn("line_seq", ((F.col("id") / 3000).cast("int") + 1).cast("int"))
    .withColumn(
        "product_num",
        (
            (
                F.col("id") * F.lit(37)
                + (F.col("id") / 3000).cast("int") * F.lit(53)
                + (F.col("id") % 17) * F.lit(11)
            )
            % F.lit(700)
        )
        + F.lit(1),
    )
    .withColumn("product_id", F.format_string("SKU-%04d", F.col("product_num")))
    .withColumn("quantity", (F.col("id") % 4 + 1).cast("int"))
    .join(products.select("product_id", "zone_id", "product_family"), "product_id", "left")
    .select("order_id", "line_seq", "product_id", "product_family", "zone_id", "quantity")
)
save_table(order_lines, "order_lines")

# COMMAND ----------

display(
    spark.table(f"{FQ}.order_lines")
    .join(spark.table(f"{FQ}.orders"), "order_id")
    .groupBy("wave_id")
    .agg(F.countDistinct("order_id").alias("orders"), F.count("*").alias("pick_lines"))
    .orderBy("wave_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Write warehouse layouts to a Unity Catalog volume
# MAGIC
# MAGIC Layout JSON is intentionally outside the Delta tables because it is an app
# MAGIC asset as much as a planning input. The route tables keep the `layout_id`
# MAGIC foreign key and the app fetches the SVG geometry from this volume path.

# COMMAND ----------


def build_layout(layout_id: str, name: str, jitter: int = 0) -> dict:
    aisle_names = ["A", "B", "C", "D", "E"]
    labels = [f"{aisle}-{slot:02d}" for aisle in aisle_names for slot in range(1, 8)] + ["Pack"]
    coords = [(135 + slot * 92, 80 + aisle_idx * 96) for aisle_idx in range(5) for slot in range(7)] + [(820, 272)]
    zones = [
        {"id": idx + 1, "label": label, "x": x + jitter * ((idx % 3) - 1), "y": y + jitter * ((idx % 2) - 1), "w": 68 if idx < 35 else 96, "h": 38 if idx < 35 else 58}
        for idx, (label, (x, y)) in enumerate(zip(labels, coords))
    ]
    shelf_rows = [
        {"x": 105, "y": 52 + idx * 96, "w": 695, "h": 18, "label": f"Aisle {aisle}"}
        for idx, aisle in enumerate(aisle_names)
    ]
    horizontal_edges = [
        [aisle_idx * 7 + slot, aisle_idx * 7 + slot + 1]
        for aisle_idx in range(5)
        for slot in range(1, 7)
    ]
    vertical_edges = [
        [aisle_idx * 7 + slot, (aisle_idx + 1) * 7 + slot]
        for aisle_idx in range(4)
        for slot in range(1, 8)
        if slot in {1, 4, 7}
    ]
    return {
        "layout_id": layout_id,
        "name": name,
        "viewBox": [0, 0, 980, 610],
        "staging": {"id": 0, "label": "Staging", "x": 35, "y": 272, "w": 82, "h": 58},
        "pack": {"id": 36, "label": "Pack", "x": 820, "y": 272, "w": 96, "h": 58},
        "shelves": shelf_rows,
        "zones": zones,
        "edges": [[0, 15], [0, 22], *horizontal_edges, *vertical_edges, [7, 36], [14, 36], [21, 36], [28, 36], [35, 36]],
    }


layouts = [
    build_layout("layout-central-eu", "Rhine Valley warehouse", 0),
    build_layout("layout-tilburg", "Tilburg e-commerce crossdock", 8),
    build_layout("layout-prague", "Prague industrial fulfillment", -6),
    build_layout("layout-vienna", "Vienna regulated goods", 5),
    build_layout("layout-midlands", "Midlands returns and fulfillment", -4),
]

for item in layouts:
    with open(f"{LAYOUT_PATH}/{item['layout_id']}.json", "w", encoding="utf-8") as handle:
        json.dump(item, handle, indent=2)

layout_rows = [(item["layout_id"], item["name"], f"{LAYOUT_PATH}/{item['layout_id']}.json") for item in layouts]
save_table(spark.createDataFrame(layout_rows, "layout_id string, name string, volume_path string"), "warehouse_layouts")

print(f"Seeded EU logistics demo data in {FQ}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production path
# MAGIC
# MAGIC Replace the synthetic generation above with Bronze/Silver/Gold ingestion:
# MAGIC
# MAGIC - **Bronze**: raw WMS orders, order lines, worker roster exports, and slot-master files.
# MAGIC - **Silver**: conformed order lines, active worker certifications, site calendars, and zone assignments.
# MAGIC - **Gold**: the exact planning tables used here (`historical_outbound_volume`,
# MAGIC   `workers`, `orders`, `order_lines`, `warehouse_layouts`).
# MAGIC
# MAGIC Once those tables exist, run notebooks 01-05 unchanged.
