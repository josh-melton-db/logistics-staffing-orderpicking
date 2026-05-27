# EU Logistics Staffing & Picking — Technical Design

End-to-end demo of **forecast → labor plan → solve → operate** on Databricks for warehouse fulfillment networks. The stack is intentionally compact: transparent forecasting, integer labor requirements, a PuLP staffing MILP, an OR-Tools route optimizer, a Lakebase operational read model, and a React + FastAPI Databricks App.

---

## System context

```mermaid
flowchart TB
  subgraph sources["Operational sources (synthetic in demo)"]
    WMS[WMS / orders & lines]
    LMS[LMS / workers & certs]
    OMS[OMS / waves & priority]
    SLOT[Slot master / layouts]
    HIST[Historical outbound volume]
  end

  subgraph uc["Unity Catalog — analytics & planning"]
    RAW[Source tables<br/>DCs, workers, orders, layouts, history]
    FCST[outbound_forecasts]
    LABOR[shift_labor_requirements]
    STAFF[staffing_assignments<br/>coverage detail/summary]
    ROUTES[planned_pick_routes<br/>stops, payloads, comparison]
    NET[network_overview]
  end

  subgraph jobs["Lakeflow Jobs (serverless)"]
    J0[00 setup synthetic]
    J1[01 forecast demand]
    J2[02 derive labor]
    J3[03 solve staffing MILP]
    J4[04 optimize routes]
    J5[05 seed Lakebase]
    J6[06 log route model]
  end

  subgraph lakebase["Lakebase Postgres"]
    PROD[(production branch<br/>app schema)]
    LIVE[(demo-live-* branches<br/>12h TTL)]
  end

  subgraph serve["Model Serving"]
    EP[route_optimizer endpoint<br/>OR-Tools pyfunc]
  end

  subgraph app["Databricks App"]
    API[FastAPI backend]
    UI[React SPA /dist]
    SIM[Live wave simulator]
  end

  sources --> RAW
  RAW --> J0 --> J1 --> J2 --> J3 --> J4 --> J5
  J1 --> FCST
  J2 --> LABOR
  J3 --> STAFF
  J4 --> ROUTES
  J5 --> PROD
  J6 --> EP
  J4 -.-> EP

  FCST & LABOR & STAFF & ROUTES & NET --> API
  PROD --> LIVE
  LIVE --> SIM
  SIM --> LIVE
  API --> UI
  API --> SIM
  SIM -.->|what-if| EP
```

---

## Planning pipeline (batch)

Sequential serverless job `logistics_demo_setup` (DAB: `databricks.yml`).

| Step | Notebook | Input grain | Algorithm / logic | Primary outputs |
|------|----------|-------------|-------------------|-----------------|
| 0 | `00_setup_synthetic_data` | — | Faker + business rules | Source contract tables (DCs, workers, orders, layouts, history, …) |
| 1 | `01_forecast_outbound_demand` | `dc_id × shift_name` | `groupBy.applyInPandas`: one AutoARIMA-capable model per series with robust seasonal fallback; event overrides | `outbound_forecasts` |
| 2 | `02_derive_shift_requirements` | `dc_id × date × shift × role` | Lines → headcount via role productivity & certs | `shift_labor_requirements` |
| 3 | `03_solve_staffing_plan` | requirement × worker | PuLP MILP: coverage, eligibility, max shifts/week; minimize cost + shortage | `staffing_assignments`, `staffing_coverage_*` |
| 4 | `04_optimize_pick_routes` | order / wave | Open TSP (OR-Tools) vs baseline zone sequence; layout geometry from volume | `planned_pick_routes`, `planned_pick_route_stops`, `pick_route_comparison` |
| 5 | `05_seed_lakebase_production` | — | One-time reverse-ETL style seed into `app.*` on **production** branch | Lakebase dimensions, plan tables, session registry |
| 6 | `06_log_route_optimizer_model` | — | MLflow pyfunc wrapping same OR-Tools open-route logic | UC model `route_optimizer` → serving endpoint |

**Design intent:** UC Delta holds **analytical truth** (forecasts, plans, comparisons). Lakebase holds **operational read model + live session state** the app mutates during demos.

---

## Application architecture

```mermaid
flowchart LR
  subgraph browser["Browser"]
    FP[ForecastPage]
    SP[StaffingPage]
    PP[PickingPage]
    SSE[EventSource<br/>/api/stream/.../wave]
  end

  subgraph fastapi["FastAPI — backend/main.py"]
    APIR[api.py<br/>read UC via SQL warehouse]
    SESS[sessions.py<br/>branch lifecycle]
    STR[stream.py<br/>SSE fan-out]
    SVC[SessionService]
    BM[BranchManager]
    SIMR[SimulatorRegistry]
    SQL[DatabricksSqlService]
    LB[LakebasePoolManager]
  end

  subgraph data["Data plane"]
    WH[(Serverless SQL Warehouse)]
    UC2[(UC tables)]
    LBPROD[(Lakebase production)]
    LBLIVE[(Lakebase demo branch)]
    MS[Model Serving<br/>route optimizer]
  end

  FP & SP --> APIR
  PP --> APIR & SESS & SSE
  APIR --> SQL --> WH --> UC2
  SESS --> SVC --> BM --> LBPROD
  SVC --> SIMR
  SIMR --> LB --> LBLIVE
  SIMR -.-> MS
  SSE --> STR --> SIMR
```

### Frontend (React + Vite)

| Route | Page | Data sources |
|-------|------|--------------|
| `/forecast` | `ForecastPage` | `GET /api/forecast/overview`, per-DC forecast |
| `/staffing` | `StaffingPage` | Staffing graph from `staffing_*` + shift approvals on session branch |
| `/picking` | `PickingPage` | Planned routes from UC; live state via session + SSE |

Shared context: `DemoDataProvider` (selected DC, bootstrap). Operational sessions persisted in `sessionStorage` via `operational-session.ts`.

### Backend services

| Module | Responsibility |
|--------|----------------|
| `config.Settings` | Catalog/schema, warehouse ID, Lakebase project, TTL/soft cap, `DEMO_MODE` |
| `DatabricksSqlService` | Parameterized reads against UC via SQL Statement API |
| `BranchManager` | Create/delete `demo-live-{user}-{ts}` branches from `production` (12h TTL, soft cap 6) |
| `LakebasePoolManager` | Async connection pools per branch endpoint |
| `SessionService` | Session registry in `app.demo_sessions`, schema clone on branch, simulator start/stop |
| `SimulatorRegistry` | Deterministic pick progression; writes `app.live_*` + `live_wave_snapshots`; optional online re-route via serving |
| `route_optimizer` | Shared OR-Tools open-route helper (notebook, app simulator, MLflow model) |

### API surface (representative)

**Analytics (UC / SQL warehouse)**

- `GET /api/network/overview`
- `GET /api/forecast/overview`, `GET /api/dcs/{dc_id}/forecast`
- `GET /api/dcs/{dc_id}/staffing/latest`
- `GET /api/bootstrap`, `GET /api/dcs/{dc_id}/waves`, `GET /api/waves/{wave_id}/routes`
- `GET /api/layouts/{layout_id}` (+ layouts volume for floorplan assets)

**Operational (Lakebase branches)**

- `POST /api/sessions` — create branch + optional simulator
- `GET|DELETE /api/sessions/{id}`
- `POST /api/sessions/{id}/shift-approvals`
- `GET /api/stream/{id}/wave` — SSE: `snapshot`, route/picker events, `heartbeat`

**Local dev:** `DEMO_MODE=true` serves in-memory fixtures from `demo_data.py` (no warehouse/Lakebase).

---

## Lakebase operational model

**Branches**

- `production` — protected baseline; seeded by notebook 05.
- `demo-live-*` — per-user live demo; inherits `app` schema; TTL 12h; deleted on “End Demo” or TTL.

**`app` schema (production seed)**

| Table | Role |
|-------|------|
| `dim_dcs`, `dim_workers`, `dim_layouts` | Reference data for UI |
| `plan_waves`, `plan_routes`, `plan_route_stops` | Pre-computed pick plans from notebook 04 |
| `demo_sessions` | Session registry (rehydration after app restart) |
| `shift_approvals` | Staffing approvals written during demo |
| `live_pick_queue`, `live_picker_state`, `live_assignment_events` | Mutable execution state |
| `live_wave_snapshots`, `live_wave_status` | Atomic JSON snapshots for picking UI + SSE reconnect |

**Live picking flow**

```mermaid
sequenceDiagram
  participant U as User
  participant UI as PickingPage
  participant API as FastAPI
  participant BM as BranchManager
  participant SIM as Simulator
  participant LB as Lakebase branch
  participant SSE as SSE stream

  U->>UI: Start live demo
  UI->>API: POST /api/sessions
  API->>BM: branch from production
  BM-->>API: demo-live-*
  API->>SIM: start(wave, dc)
  SIM->>LB: seed live_* from plan_*
  UI->>SSE: GET /api/stream/{id}/wave
  loop every tick
    SIM->>LB: update queue / picker / snapshot
    SIM->>SSE: route_progress, assignment, ...
  end
  U->>UI: End demo
  UI->>API: DELETE /api/sessions/{id}
  API->>BM: delete branch
```

---

## Deployment topology and bootstrap (DAB)

The deployment is structured for a fresh customer workspace. Lakebase is
created and verified before the bundle deploy so the app can bind to an
existing production branch; the route optimizer endpoint is created after
notebook 06 registers the Unity Catalog model.

| Resource | Purpose |
|----------|---------|
| **SQL warehouse** | Target-suffixed serverless-enabled Pro 2X-Small warehouse |
| **Lakebase project** | Target-suffixed Postgres 17 project, autoscale 0.5–1 CU, created by the easy-button script before bundle deploy |
| **Databricks App** | Uvicorn serves API + prebuilt static `dist/`; OAuth to warehouse, Lakebase, UC tables, volume |
| **Jobs** | `logistics_demo_setup` (pipeline), `logistics_route_optimizer_model` (MLflow) |
| **Model serving endpoint** | Created by `scripts/bootstrap_databricks_app.py` after model registration, then granted to the app SP |

App env (from `app.yaml` / bundle): `DEMO_CATALOG`, `DEMO_SCHEMA`, `DATABRICKS_SQL_WAREHOUSE_ID`, `LAKEBASE_PROJECT_ID`, `ROUTE_OPTIMIZER_ENDPOINT`, branch TTL/cap.

Fresh workspace easy-button path:

```bash
python scripts/deploy_easy_button.py --profile <profile> --catalog <catalog> --approve-lakebase-can-manage
```

The script runs the full sequence: install/build frontend assets if needed,
create or verify the Lakebase project, validate/deploy the bundle, start the
app, discover its service principal, apply the approved Lakebase project
permission, run `logistics_demo_setup`, grant UC read access from notebook 05,
run `logistics_route_optimizer_model`, create/update the serving endpoint,
restart the app, and run `scripts/smoke_databricks_app.py`.

The Lakebase `CAN_MANAGE` permission is deliberate and demo-specific: it lets
the app create/delete short-lived resettable branches. A production-grade demo
can pre-provision branches or move branch lifecycle to an admin job so the app
only keeps connect/create database permissions.

---

## Data contracts

### Source tables (replace synthetic setup in production)

`distribution_centers`, `shifts`, `workers`, `worker_certifications`, `products`, `product_zone_assignments`, `historical_outbound_volume`, `orders`, `order_lines`, `warehouse_layouts` — see README table contract.

### Downstream analytics tables

Written by notebooks 01–04; app reads via SQL warehouse with `SELECT` grants on each table in `databricks.yml`.

---

## Cross-cutting concerns

| Concern | Approach |
|---------|----------|
| **Auth** | Databricks App OAuth; user email from `x-forwarded-email` / `x-databricks-user-name` for branch naming |
| **Isolation** | One Lakebase branch per live session; soft cap prevents branch limit exhaustion |
| **Simulator lifecycle** | Live simulator ticks are gated by recent browser/SSE activity so route-optimizer serving calls stop when the app is not actively open |
| **Approvals** | Staffing approvals are audit state; they do not re-solve or change static coverage/gap/cost KPIs |
| **Fallbacks** | Local `DEMO_MODE=true` uses fixtures; deployed mode fails with actionable dependency errors unless `ALLOW_DEMO_FALLBACK=true` |
| **Observability** | `GET /api/health`; MLflow for route model (notebook 06); deployed API smoke test script |
| **Scale path** | Many-model forecasting, Lakeflow ingest, Delta→Lakebase sync, WMS event streams instead of simulator |

---

## Production evolution (from README)

1. Replace synthetic setup with Lakeflow pipelines into the source contract.
2. Sync planning outputs Delta → Lakebase continuously.
3. Replace simulator with WMS/task-completion streams writing `live_wave_snapshots`.
4. Extend MILP (overtime, agency, labor law) and routing (directed graphs, equipment, batching).
