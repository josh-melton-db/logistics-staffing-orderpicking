# Databricks notebook source
# MAGIC %md
# MAGIC # Materialize the operational read model in Lakebase
# MAGIC
# MAGIC The planning notebooks write Delta tables in Unity Catalog. The live app
# MAGIC also needs low-latency mutable operational state: sessions, approvals,
# MAGIC picker positions, queue state, and route snapshots. This notebook seeds
# MAGIC the Lakebase `production` branch from the Delta planning outputs.
# MAGIC
# MAGIC Live sessions create copy-on-write branches from this production baseline,
# MAGIC mutate only their branch, and expire after the demo TTL.

# COMMAND ----------

import json

import psycopg
from psycopg import sql
from databricks.sdk import WorkspaceClient


def widget(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)
    except Exception:
        return default


CATALOG = widget("catalog", "main")
SCHEMA = widget("schema", "logistics_staffing_orderpicking")
PROJECT_ID = widget("lakebase_project_id", "logistics-picking-demo-db-dev")
APP_NAME = widget("app_name", "logistics-picking-demo-dev")
BRANCH_ID = widget("lakebase_branch_id", "production")
DATABASE = widget("lakebase_database", "databricks_postgres")
APP_DATABASE_ROLE = widget("app_database_role", "")
FQ = f"{CATALOG}.{SCHEMA}"
PROJECT_PATH = PROJECT_ID if PROJECT_ID.startswith("projects/") else f"projects/{PROJECT_ID}"
ENDPOINT = f"{PROJECT_PATH}/branches/{BRANCH_ID}/endpoints/primary"

w = WorkspaceClient()


def app_service_principal_client_id(app_name: str) -> str | None:
    if not app_name:
        return None
    app = w.apps.get(app_name)
    payload = app.as_dict() if hasattr(app, "as_dict") else vars(app)
    return (
        payload.get("service_principal_client_id")
        or payload.get("oauth2_app_client_id")
        or payload.get("id")
    )


if not APP_DATABASE_ROLE:
    APP_DATABASE_ROLE = app_service_principal_client_id(APP_NAME) or ""
if not APP_DATABASE_ROLE:
    raise ValueError(
        "Unable to discover the app service principal. Ensure the Databricks App exists, "
        "or pass app_database_role/app_service_principal_client_id explicitly."
    )

headers = {"Accept": "application/json"}
workspace_id = getattr(w.api_client._cfg, "workspace_id", None)
if workspace_id:
    headers["X-Databricks-Org-Id"] = workspace_id

endpoint = w.api_client.do("GET", f"/api/2.0/postgres/{ENDPOINT}", headers=headers)
host = endpoint["status"]["hosts"]["host"]
cred = w.api_client.do(
    "POST",
    "/api/2.0/postgres/credentials",
    body={"endpoint": ENDPOINT},
    headers={**headers, "Content-Type": "application/json"},
)
user = w.current_user.me().user_name

conn_info = f"host={host} dbname={DATABASE} user={user} password={cred['token']} sslmode=require"


def rows(table: str):
    return [row.asDict(recursive=True) for row in spark.table(f"{FQ}.{table}").collect()]


def grant_app_uc_access() -> None:
    principal = APP_DATABASE_ROLE.replace("`", "``")
    spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{principal}`")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {FQ} TO `{principal}`")
    spark.sql(f"GRANT SELECT ON SCHEMA {FQ} TO `{principal}`")
    spark.sql(f"GRANT READ VOLUME ON VOLUME {FQ}.layouts TO `{principal}`")


def grant_app_schema_access(cur) -> None:
    role = sql.Identifier(APP_DATABASE_ROLE)
    cur.execute(sql.SQL("GRANT USAGE ON SCHEMA app TO {}").format(role))
    cur.execute(sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app TO {}").format(role))
    cur.execute(
        sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {}").format(role)
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create the Lakebase app schema
# MAGIC
# MAGIC These tables form the operational read model. Dimensions and planned routes
# MAGIC come from Unity Catalog. Session, approval, and live-state tables are
# MAGIC mutated by the FastAPI backend in each session branch.

# COMMAND ----------

with psycopg.connect(conn_info) as conn:
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS app")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.demo_sessions (
              session_id text PRIMARY KEY,
              user_email text,
              branch_id text,
              branch_endpoint text,
              status text NOT NULL,
              created_at timestamptz NOT NULL,
              last_heartbeat timestamptz,
              ended_at timestamptz,
              ttl_expires_at timestamptz,
              wave_id text,
              dc_id text
            )
            """
        )
        cur.execute("ALTER TABLE app.demo_sessions ADD COLUMN IF NOT EXISTS wave_id text")
        cur.execute("ALTER TABLE app.demo_sessions ADD COLUMN IF NOT EXISTS dc_id text")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.dim_dcs (
              dc_id text PRIMARY KEY,
              name text,
              city text,
              country text,
              layout_id text,
              weekly_lines integer,
              labor_gap integer,
              sla_risk double precision,
              story text
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.dim_workers (
              worker_id text PRIMARY KEY,
              worker_name text,
              dc_id text,
              role text,
              base_rate_eur double precision,
              max_shifts_per_week integer
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.dim_layouts (
              layout_id text PRIMARY KEY,
              name text,
              volume_path text
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.plan_waves (
              wave_id text PRIMARY KEY,
              dc_id text,
              label text,
              status text
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.plan_routes (
              route_id text PRIMARY KEY,
              wave_id text,
              dc_id text,
              order_id text,
              layout_id text,
              baseline_seconds integer,
              optimized_seconds integer,
              savings_seconds integer,
              savings_pct double precision,
              pick_lines integer,
              picker_id text,
              picker_name text,
              picker_color text
            )
            """
        )
        cur.execute("ALTER TABLE app.plan_routes ADD COLUMN IF NOT EXISTS picker_id text")
        cur.execute("ALTER TABLE app.plan_routes ADD COLUMN IF NOT EXISTS picker_name text")
        cur.execute("ALTER TABLE app.plan_routes ADD COLUMN IF NOT EXISTS picker_color text")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.plan_route_stops (
              route_id text,
              strategy text,
              stop_seq integer,
              zone_id integer,
              label text,
              x double precision,
              y double precision,
              travel_sec_cumulative integer,
              PRIMARY KEY(route_id, strategy, stop_seq)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.shift_approvals (
              session_id text,
              dc_id text,
              shift_date date,
              shift_name text,
              approved_by text,
              approved_at timestamptz DEFAULT now(),
              PRIMARY KEY(session_id, dc_id, shift_date, shift_name)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.live_pick_queue (
              order_id text PRIMARY KEY,
              session_id text,
              route_id text,
              priority text,
              status text,
              assigned_picker text,
              picker_name text,
              picker_color text,
              lines integer,
              current_stop_seq integer DEFAULT 0,
              created_at timestamptz DEFAULT now()
            )
            """
        )
        cur.execute("ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS route_id text")
        cur.execute("ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS picker_name text")
        cur.execute("ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS picker_color text")
        cur.execute("ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS current_stop_seq integer DEFAULT 0")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.live_picker_state (
              session_id text,
              picker_id text,
              picker_name text,
              picker_color text,
              x double precision,
              y double precision,
              current_zone text,
              status text,
              current_route_id text,
              current_order_id text,
              current_stop_seq integer,
              last_event_ts timestamptz DEFAULT now(),
              PRIMARY KEY(session_id, picker_id)
            )
            """
        )
        cur.execute("ALTER TABLE app.live_picker_state ADD COLUMN IF NOT EXISTS picker_name text")
        cur.execute("ALTER TABLE app.live_picker_state ADD COLUMN IF NOT EXISTS picker_color text")
        cur.execute("ALTER TABLE app.live_picker_state ADD COLUMN IF NOT EXISTS current_order_id text")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.live_assignment_events (
              event_id text PRIMARY KEY,
              session_id text,
              event_type text,
              payload jsonb,
              created_at timestamptz DEFAULT now()
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.live_wave_snapshots (
              session_id text PRIMARY KEY,
              payload jsonb NOT NULL,
              updated_at timestamptz DEFAULT now()
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.live_wave_status (
              session_id text PRIMARY KEY,
              queue_depth integer,
              completed_lines integer,
              walk_time_saved_sec integer,
              on_time_pct double precision,
              updated_at timestamptz DEFAULT now()
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.reroute_events (
              event_id text PRIMARY KEY,
              session_id text,
              route_id text,
              order_id text,
              picker_id text,
              reason text,
              solver_name text,
              model_version text,
              status text,
              solve_ms integer,
              before_seconds integer,
              after_seconds integer,
              candidate_count integer,
              request_summary jsonb,
              response_summary jsonb,
              created_at timestamptz DEFAULT now()
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app.reroute_candidates (
              event_id text,
              session_id text,
              zone_id integer,
              label text,
              x double precision,
              y double precision,
              reason text,
              created_at timestamptz DEFAULT now(),
              PRIMARY KEY(event_id, zone_id)
            )
            """
        )
        cur.execute("CREATE INDEX IF NOT EXISTS idx_plan_routes_wave ON app.plan_routes (wave_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_plan_routes_dc_wave ON app.plan_routes (dc_id, wave_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_plan_route_stops_route_strategy ON app.plan_route_stops (route_id, strategy)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_plan_route_stops_zone ON app.plan_route_stops (zone_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_live_pick_queue_session ON app.live_pick_queue (session_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_live_pick_queue_session_status ON app.live_pick_queue (session_id, status)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_live_picker_state_session_status ON app.live_picker_state (session_id, status)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_live_assignment_events_session_ts ON app.live_assignment_events (session_id, created_at DESC)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_reroute_events_session_created ON app.reroute_events (session_id, created_at DESC)")

        # Refresh baseline dimensions and planned route tables. The production
        # branch stores the immutable plan; live branches inherit these rows and
        # then write session-specific queue, picker, approval, and snapshot state.

        for table in ["dim_dcs", "dim_workers", "dim_layouts", "plan_waves", "plan_routes", "plan_route_stops"]:
            cur.execute(f"TRUNCATE TABLE app.{table}")

        for row in rows("distribution_centers"):
            cur.execute(
                "INSERT INTO app.dim_dcs VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (row["dc_id"], row["name"], row["city"], row["country"], row["layout_id"], row["weekly_lines"], row["labor_gap"], row["sla_risk"], row["story"]),
            )
        for row in rows("workers"):
            cur.execute(
                "INSERT INTO app.dim_workers VALUES (%s,%s,%s,%s,%s,%s)",
                (row["worker_id"], row["worker_name"], row["dc_id"], row["role"], row["base_rate_eur"], row["max_shifts_per_week"]),
            )
        for row in rows("warehouse_layouts"):
            cur.execute("INSERT INTO app.dim_layouts VALUES (%s,%s,%s)", (row["layout_id"], row["name"], row["volume_path"]))

        cur.execute(
            "INSERT INTO app.plan_waves VALUES (%s,%s,%s,%s)",
            ("wave-de-cen-thu-am", "DE-CEN", "Thu AM automotive JIT wave", "planned"),
        )
        for row in rows("planned_pick_routes"):
            cur.execute(
                "INSERT INTO app.plan_routes VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    row["route_id"],
                    row["wave_id"],
                    row["dc_id"],
                    row["order_id"],
                    row["layout_id"],
                    row["baseline_seconds"],
                    row["optimized_seconds"],
                    row["savings_seconds"],
                    row["savings_pct"],
                    row["pick_lines"],
                    row.get("picker_id"),
                    row.get("picker_name"),
                    row.get("picker_color"),
                ),
            )
        for row in rows("planned_pick_route_stops"):
            cur.execute(
                "INSERT INTO app.plan_route_stops VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    row["route_id"],
                    row["strategy"],
                    row["stop_seq"],
                    row["zone_id"],
                    row["label"],
                    row["x"],
                    row["y"],
                    row["travel_sec_cumulative"],
                ),
            )
        grant_app_schema_access(cur)
    conn.commit()

grant_app_uc_access()

print(json.dumps({"status": "seeded", "endpoint": ENDPOINT, "schema": "app", "app_role": APP_DATABASE_ROLE}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production path
# MAGIC
# MAGIC This notebook is a bootstrap bridge for a demo. In production, replace the
# MAGIC one-time copy with synced tables or an operational integration pattern:
# MAGIC
# MAGIC - Delta-to-Lakebase synced tables for dimensions and planned routes.
# MAGIC - WMS or event-stream writers for live queue and picker state.
# MAGIC - Session branches for demos, sandboxes, what-if approvals, or operator
# MAGIC   simulations.
# MAGIC - A small immutable Delta audit stream for approvals and live assignment
# MAGIC   events.
