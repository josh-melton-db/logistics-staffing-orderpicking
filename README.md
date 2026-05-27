# EU Logistics Staffing And Picking

A small, end-to-end worked example of the **forecast → labor plan → solve → operate** pattern on Databricks for teams running warehouse fulfillment networks.

The example is deliberately compact: transparent demand forecasting, integer labor requirements, a PuLP staffing MILP, an OR-Tools warehouse route optimizer, a Lakebase operational read model, and a React/FastAPI app. Read the notebooks top to bottom, then replace the synthetic source tables with your own WMS, LMS, OMS, and slot-master feeds.

It is a boiled-down companion to deeper production patterns:

- Forecasting at scale: [`databricks-industry-solutions/many-model-forecasting`](https://github.com/databricks-industry-solutions/many-model-forecasting)
- Route optimization at scale: [`databricks-industry-solutions/optimized-picking`](https://github.com/databricks-industry-solutions/optimized-picking)
- MLflow for operations research: [`mlflow-or-crash-course`](https://github.com/josh-melton-db/mlflow-or-crash-course)
- Operational app state: Lakebase branches and synced-table style read models

## How It Works

1. **Build source tables**: `00_setup_synthetic_data.ipynb` creates the operational tables that real systems would provide: DCs, workers, certifications, historical volume, orders, order lines, product zones, and warehouse layouts.
2. **Forecast outbound demand**: `01_forecast_outbound_demand.ipynb` scores one week of volume with `groupBy(...).applyInPandas(...)`, fitting one AutoARIMA-capable forecast per `dc_id x shift_name` and falling back to a robust same-day-of-week seasonal baseline when needed.
3. **Translate demand into labor**: `02_derive_shift_requirements.ipynb` converts forecasted lines into integer headcount by role and certification.
4. **Solve staffing assignments**: `03_solve_staffing_plan.ipynb` runs a MILP that assigns named workers while respecting role, site, certification, daily, and weekly constraints.
5. **Optimize pick routes**: `04_optimize_pick_routes.ipynb` compares baseline and optimized open routes through warehouse zones for a live picking wave.
6. **Seed Lakebase**: `05_seed_lakebase_production.ipynb` materializes the operational read model that live demo branches inherit.
7. **Package the optimizer**: `06_log_route_optimizer_model.ipynb` logs the open-route optimizer as an MLflow pyfunc model for serving-backed what-if calls.

The app sits on top of those outputs:

- Forecast cards and line charts read `outbound_forecasts`.
- Staffing graph and approvals read staffing tables plus Lakebase session state.
- Live picking reads Lakebase branch snapshots created by the simulator.

## Source Table Contract

If you can land these tables from your operational systems, you can skip the synthetic setup notebook and run the planning notebooks unchanged:

- `distribution_centers(dc_id, name, city, country, layout_id, weekly_lines, labor_gap, sla_risk, story)`
- `shifts(shift_name, start_hour, end_hour)`
- `workers(worker_id, worker_name, dc_id, role, base_rate_eur, max_shifts_per_week)`
- `worker_certifications(worker_id, certification)`
- `products(product_id, product_family, zone_id, lines_per_case)`
- `product_zone_assignments(product_id, zone_id)`
- `historical_outbound_volume(activity_date, dc_id, shift_name, outbound_lines, cartons)`
- `orders(order_id, dc_id, shift_name, wave_id, priority)`
- `order_lines(order_id, line_seq, product_id, product_family, zone_id, quantity)`
- `warehouse_layouts(layout_id, name, volume_path)`

The planning pipeline writes these downstream contracts:

| Notebook | Main tables written |
|---|---|
| `01_forecast_outbound_demand.ipynb` | `outbound_forecasts` |
| `02_derive_shift_requirements.ipynb` | `shift_labor_requirements` |
| `03_solve_staffing_plan.ipynb` | `staffing_assignments`, `staffing_coverage_detail`, `staffing_coverage_summary` |
| `04_optimize_pick_routes.ipynb` | `planned_pick_routes`, `planned_pick_route_stops`, `planned_pick_route_payloads`, `pick_route_comparison` |
| `05_seed_lakebase_production.ipynb` | Lakebase `app.*` read-model tables |

## Local Development

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
npm install

DEMO_MODE=true uvicorn backend.main:app --host 127.0.0.1 --port 8000
npm run dev
```

Open `http://127.0.0.1:5173`.

## Databricks Setup

The bundle expects a Unity Catalog catalog at deploy time. The easy-button path
builds the frontend, creates or verifies the Lakebase project, deploys bundle
resources, starts the app, discovers the app service principal, applies the
approved Lakebase permission, runs setup, registers the MLflow model,
creates/updates the serving endpoint, restarts the app, and runs the deployed
API smoke test.

```bash
python scripts/deploy_easy_button.py \
  --profile <profile> \
  --catalog <catalog> \
  --approve-lakebase-can-manage
```

The `--approve-lakebase-can-manage` flag is intentionally explicit. The live
demo creates and deletes resettable Lakebase branches, so the app service
principal needs `CAN_MANAGE` on the Lakebase project. Get customer/workspace
owner approval before using that flag.

For customer or shared workspaces, pass a short suffix through the resource
names to avoid collisions:

```bash
python scripts/deploy_easy_button.py \
  --profile <profile> \
  --catalog <catalog> \
  --lakebase-project-id logistics-picking-demo-db-<suffix> \
  --warehouse-name logistics-picking-demo-wh-<suffix> \
  --app-name logistics-picking-demo-<suffix> \
  --setup-job-name logistics-picking-demo-setup-<suffix> \
  --route-optimizer-model-job-name logistics-route-optimizer-model-<suffix> \
  --endpoint-name logistics-route-optimizer-<suffix> \
  --approve-lakebase-can-manage
```

The app package intentionally includes prebuilt `dist/**` and excludes frontend
source and package files from bundle sync. The easy-button script runs
`npm install` if needed and `npm run build` before deploying so Databricks Apps
does not run `npm install` during startup.

Manual fallback, if you need to step through the workflow:

```bash
databricks postgres create-project logistics-picking-demo-db-dev --json '{"spec":{"display_name":"Logistics Picking Demo Lakebase","pg_version":17,"history_retention_duration":"172800s","default_endpoint_settings":{"autoscaling_limit_min_cu":0.5,"autoscaling_limit_max_cu":1.0,"suspend_timeout_duration":"300s"}}}' --timeout 20m --profile <profile>
databricks bundle validate --strict --var catalog=<catalog>
databricks bundle deploy --var catalog=<catalog>
databricks bundle run logistics_picking_demo --var catalog=<catalog>
python scripts/bootstrap_databricks_app.py --profile <profile> --app-name logistics-picking-demo-dev --catalog <catalog> --lakebase-project-id logistics-picking-demo-db-dev --endpoint-name logistics-route-optimizer-dev --apply-lakebase-can-manage
databricks bundle run logistics_demo_setup --var catalog=<catalog>
databricks bundle run logistics_route_optimizer_model --var catalog=<catalog>
python scripts/bootstrap_databricks_app.py --profile <profile> --app-name logistics-picking-demo-dev --catalog <catalog> --lakebase-project-id logistics-picking-demo-db-dev --endpoint-name logistics-route-optimizer-dev --create-serving-endpoint
databricks bundle run logistics_picking_demo --var catalog=<catalog>
python scripts/smoke_databricks_app.py --profile <profile> --app-name logistics-picking-demo-dev
```

The route optimizer endpoint is configured for scale-to-zero when created, but
the Databricks App has its own runtime lifecycle. Stop the app and delete or
scale down the serving endpoint when the demo is no longer needed.

The setup job runs:

1. `notebooks/00_setup_synthetic_data.ipynb`
2. `notebooks/01_forecast_outbound_demand.ipynb`
3. `notebooks/02_derive_shift_requirements.ipynb`
4. `notebooks/03_solve_staffing_plan.ipynb`
5. `notebooks/04_optimize_pick_routes.ipynb`
6. `notebooks/05_seed_lakebase_production.ipynb`

The route-optimizer model job runs:

1. `notebooks/06_log_route_optimizer_model.ipynb`

### Lakebase Approval Model

The app needs `CAN_MANAGE` on the Lakebase project for the demo branch lifecycle:
it creates a resettable `demo-live-*` branch for each live session, writes queue
and approval state there, and deletes the branch on cleanup. That is powerful,
so it is intentionally outside the first deploy and should be approved by the
customer workspace owner.

A more production-grade demo can remove this permission by pre-provisioning
branches or replacing app-managed branch lifecycle with fixed operational tables.
In that mode, the app should keep only database connect/create permissions and
the branch lifecycle should move to an admin job.

## Lakebase Branching

- `production`: protected baseline branch with the `app` schema, seeded planned routes, and the session registry.
- `demo-live-{user}-{timestamp}`: 12-hour TTL branch created for live sessions and staffing approvals.
- `app.live_wave_snapshots`: atomic JSON snapshots used by the live picking page as its Lakebase-backed source of truth.
- The live simulator advances only while the picking page has an active browser
  session. Browser/SSE activity refreshes a short heartbeat; when it expires,
  the simulator pauses and stops issuing route-optimizer serving calls.
- Staffing approvals are audit state for the recommendation. They do not re-run
  the solver or change the optimized coverage, open gap, or weekly cost KPIs.
- Session cleanup paths:
  - End Demo button deletes the branch.
  - Lakebase TTL deletes abandoned branches.
  - The backend soft cap defaults to 6 concurrent demo branches to avoid the 10 unarchived branch limit.

## Validation

```bash
npm run typecheck
npm run build
DEMO_MODE=true uvicorn backend.main:app --host 127.0.0.1 --port 8000
npm run test:smoke
databricks bundle validate --strict --var catalog=<catalog>
python scripts/smoke_databricks_app.py --profile <profile> --app-name logistics-picking-demo-dev
```

The deployed app defaults to strict data mode. If a SQL warehouse, Lakebase, or
serving dependency is missing, the API returns an actionable error instead of
silently substituting fixture data. Set `ALLOW_DEMO_FALLBACK=true` only for a
deliberate local or workshop fallback.

## Next Steps For Production

- **Scale forecasting** with model-per-series training, backtesting, and model selection through many-model forecasting.
- **Replace setup data** with Lakeflow pipelines that ingest WMS, LMS, OMS, and slot-master feeds into the source table contract above.
- **Sync operational tables** from Delta to Lakebase instead of using the one-time production seed.
- **Replace the simulator** with WMS events, task-completion streams, or a driver/wearable telemetry feed writing Lakebase snapshots.
- **Extend the MILP** with overtime, agency labor, fairness, rest-period, labor-law, and absence constraints.
- **Improve routing** with directed warehouse graphs, SOP/fragility constraints, batching, equipment limits, and served optimizer endpoints.
