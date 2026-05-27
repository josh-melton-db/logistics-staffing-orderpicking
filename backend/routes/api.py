from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient
from fastapi import APIRouter, HTTPException, Request

from backend import demo_data
from backend.config import Settings
from backend.errors import AppDependencyError, databricks_resource_error, dependency_http_exception
from backend.services.sql import DatabricksSqlService


router = APIRouter(prefix="/api", tags=["demo"])

ROLE_LINES_PER_WORKER = {"Picker": 1650, "Packer": 2450, "Forklift": 8500}
PICKERS = [
    {"picker_id": "P-101", "name": "Anna Keller", "color": "#2563eb"},
    {"picker_id": "P-104", "name": "Milan Horak", "color": "#16a34a"},
    {"picker_id": "P-108", "name": "Emilia Fischer", "color": "#d97706"},
]


def _settings(request: Request) -> Settings:
    return request.app.state.settings


def _sql(request: Request) -> DatabricksSqlService:
    return request.app.state.sql


def _raise_dependency(dependency: str, action: str, exc: Exception) -> None:
    if isinstance(exc, AppDependencyError):
        raise dependency_http_exception(exc) from exc
    raise dependency_http_exception(databricks_resource_error(dependency, action, exc)) from exc


def _fallback_or_raise(settings: Settings, dependency: str, action: str, exc: Exception, fallback: dict[str, Any]) -> dict[str, Any]:
    if settings.allow_demo_fallback:
        return fallback
    _raise_dependency(dependency, action, exc)
    return fallback


def _req_id(row: dict[str, Any]) -> str:
    return f"{row.get('date') or row.get('requirement_date')}|{row.get('shift') or row.get('shift_name')}|{row.get('role')}"


def _capacity_lines(rows: list[dict[str, Any]], worker_key: str = "assigned_workers") -> int:
    return int(
        sum(
            int(row.get(worker_key) or 0) * ROLE_LINES_PER_WORKER.get(str(row.get("role")), 0)
            for row in rows
        )
    )


def _route_picker(index: int) -> dict[str, str]:
    return PICKERS[index % len(PICKERS)]


def _route_payload(route: dict[str, Any], stops: list[dict[str, Any]], index: int) -> dict[str, Any]:
    picker = _route_picker(index)
    points = [
        {
            "zone_id": int(stop["zone_id"]),
            "label": stop["label"],
            "x": float(stop["x"]),
            "y": float(stop["y"]),
            "stop_seq": int(stop["stop_seq"]),
            "travel_sec_cumulative": int(stop["travel_sec_cumulative"] or 0),
        }
        for stop in stops
    ]
    return {
        "route_id": route["route_id"],
        "order_id": route["order_id"],
        "picker_id": route.get("picker_id") or picker["picker_id"],
        "picker_name": route.get("picker_name") or picker["name"],
        "color": route.get("picker_color") or picker["color"],
        "pick_lines": int(route.get("pick_lines") or 0),
        "optimized_seconds": int(route.get("optimized_seconds") or 0),
        "points": points,
    }


@router.get("/network/overview")
async def network_overview(request: Request) -> dict[str, Any]:
    settings = _settings(request)
    if settings.demo_mode:
        return demo_data.network_overview()
    try:
        rows = await _sql(request).query(
            f"""
            SELECT dc_id, name, city, country, layout_id, weekly_lines, labor_gap, sla_risk, story
            FROM {settings.table("network_overview")}
            ORDER BY sla_risk DESC
            """
        )
        return {
            "generated_at": rows[0].get("generated_at") if rows else None,
            "primary_dc_id": "DE-CEN",
            "dcs": rows,
            "summary": {
                "weekly_lines": sum(int(row.get("weekly_lines") or 0) for row in rows),
                "labor_gap": sum(int(row.get("labor_gap") or 0) for row in rows),
                "high_risk_sites": sum(1 for row in rows if float(row.get("sla_risk") or 0) >= 0.1),
            },
        }
    except Exception as exc:
        return _fallback_or_raise(settings, "sql_warehouse", "read network overview", exc, demo_data.network_overview())


@router.get("/forecast/overview")
async def forecast_overview(request: Request) -> dict[str, Any]:
    settings = _settings(request)
    if settings.demo_mode:
        return demo_data.forecast_overview()
    try:
        dcs = await _sql(request).query(
            f"""
            SELECT dc_id, name, city, country, layout_id, weekly_lines, labor_gap, sla_risk
            FROM {settings.table("network_overview")}
            ORDER BY sla_risk DESC
            """
        )
        points = await _sql(request).query(
            f"""
            SELECT dc_id, forecast_date AS date, shift_name AS shift, forecast_lines, baseline_lines, sla_risk_lines
            FROM {settings.table("outbound_forecasts")}
            ORDER BY dc_id, forecast_date, shift_name
            """
        )
        requirements = await _sql(request).query(
            f"""
            SELECT dc_id, requirement_date AS date, shift_name AS shift, role, baseline_required_workers, required_workers
            FROM {settings.table("shift_labor_requirements")}
            ORDER BY dc_id, requirement_date, shift_name, role
            """
        )
        coverage = await _sql(request).query(
            f"""
            SELECT dc_id, requirement_date AS date, shift_name AS shift, role, assigned_workers
            FROM {settings.table("staffing_coverage_detail")}
            ORDER BY dc_id, requirement_date, shift_name, role
            """
        )
        summary_rows = await _sql(request).query(
            f"""
            SELECT dc_id, required_workers, assigned_workers, shortage_workers, coverage_pct, weekly_cost_eur
            FROM {settings.table("staffing_coverage_summary")}
            """
        )
        req_by_shift: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        coverage_by_shift: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for row in requirements:
            req_by_shift.setdefault((row["dc_id"], row["date"], row["shift"]), []).append(row)
        for row in coverage:
            coverage_by_shift.setdefault((row["dc_id"], row["date"], row["shift"]), []).append(row)
        points_by_dc: dict[str, list[dict[str, Any]]] = {}
        for point in points:
            key = (point["dc_id"], point["date"], point["shift"])
            coverage_rows = coverage_by_shift.get(key, [])
            requirement_rows = req_by_shift.get(key, [])
            role_count = max(len(requirement_rows), 1)
            raw_capacity = _capacity_lines(coverage_rows) or _capacity_lines(requirement_rows, "required_workers")
            capacity = round(raw_capacity / role_count) if raw_capacity else 0
            baseline_capacity = round(_capacity_lines(requirement_rows, "baseline_required_workers") / role_count) if requirement_rows else 0
            points_by_dc.setdefault(point["dc_id"], []).append(
                {**point, "baseline_capacity_lines": baseline_capacity, "capacity_lines": capacity}
            )
        summary_by_dc = {row["dc_id"]: row for row in summary_rows}
        cards = []
        for dc in dcs:
            dc_points = points_by_dc.get(dc["dc_id"], [])
            peak = max(dc_points, key=lambda item: int(item.get("forecast_lines") or 0), default={})
            cards.append(
                {
                    **dc,
                    "forecast": dc_points,
                    "peak_shift": peak,
                    "staffing": summary_by_dc.get(dc["dc_id"], {}),
                }
            )
        return {
            "generated_at": points[0].get("date") if points else None,
            "primary_dc_id": "DE-CEN",
            "dcs": cards,
            "summary": {
                "weekly_lines": sum(int(row.get("weekly_lines") or 0) for row in dcs),
                "labor_gap": sum(int(row.get("labor_gap") or 0) for row in dcs),
                "high_risk_sites": sum(1 for row in dcs if float(row.get("sla_risk") or 0) >= 0.1),
            },
        }
    except Exception as exc:
        return _fallback_or_raise(settings, "sql_warehouse", "read forecast overview", exc, demo_data.forecast_overview())


@router.get("/dcs/{dc_id}/forecast")
async def dc_forecast(dc_id: str, request: Request) -> dict[str, Any]:
    settings = _settings(request)
    if settings.demo_mode:
        return demo_data.forecast(dc_id)
    try:
        points = await _sql(request).query(
            f"""
            SELECT forecast_date AS date, shift_name AS shift, forecast_lines, baseline_lines, sla_risk_lines
            FROM {settings.table("outbound_forecasts")}
            WHERE dc_id = :dc_id
            ORDER BY forecast_date, shift_name
            """,
            {"dc_id": dc_id},
        )
        requirements = await _sql(request).query(
            f"""
            SELECT requirement_date AS date, shift_name AS shift, role, required_workers
            FROM {settings.table("shift_labor_requirements")}
            WHERE dc_id = :dc_id
            ORDER BY requirement_date, shift_name, role
            """,
            {"dc_id": dc_id},
        )
        return {
            "dc_id": dc_id,
            "run_id": "latest",
            "notebook_path": "notebooks/01_forecast_outbound_demand.py",
            "last_run_at": None,
            "breadcrumb": "Scale this to DC x customer x SKU family x shift with databricks-industry-solutions/many-model-forecasting.",
            "points": points,
            "requirements": requirements,
        }
    except Exception as exc:
        return _fallback_or_raise(settings, "sql_warehouse", "read DC forecast", exc, demo_data.forecast(dc_id))


@router.get("/dcs/{dc_id}/staffing/latest")
async def dc_staffing(dc_id: str, request: Request) -> dict[str, Any]:
    settings = _settings(request)
    if settings.demo_mode:
        return demo_data.staffing(dc_id)
    try:
        summary_rows = await _sql(request).query(
            f"SELECT * FROM {settings.table('staffing_coverage_summary')} WHERE dc_id = :dc_id ORDER BY created_at DESC LIMIT 1",
            {"dc_id": dc_id},
        )
        requirements = await _sql(request).query(
            f"""
            SELECT requirement_date AS date, shift_name AS shift, role, baseline_required_workers, required_workers, forecast_lines, required_certification
            FROM {settings.table("shift_labor_requirements")}
            WHERE dc_id = :dc_id
            ORDER BY requirement_date, shift_name, role
            """,
            {"dc_id": dc_id},
        )
        coverage = await _sql(request).query(
            f"""
            SELECT requirement_date AS date, shift_name AS shift, role, baseline_required_workers, required_workers, assigned_workers, shortage_workers, coverage_pct
            FROM {settings.table("staffing_coverage_detail")}
            WHERE dc_id = :dc_id
            ORDER BY requirement_date, shift_name, role
            """,
            {"dc_id": dc_id},
        )
        assignments = await _sql(request).query(
            f"""
            SELECT worker_id, worker_name, requirement_date AS date, shift_name AS shift, role, certifications, cost_eur
            FROM {settings.table("staffing_assignments")}
            WHERE dc_id = :dc_id
            ORDER BY ABS(DATEDIFF(requirement_date, CURRENT_DATE())), requirement_date, shift_name, role, worker_name
            LIMIT 2000
            """,
            {"dc_id": dc_id},
        )
        active_worker_ids = sorted({row["worker_id"] for row in assignments})
        workers = await _sql(request).query(
            f"""
            SELECT worker_id, worker_name, role, base_rate_eur, max_shifts_per_week
            FROM {settings.table("workers")}
            WHERE dc_id = :dc_id
            ORDER BY role, worker_name
            LIMIT 400
            """,
            {"dc_id": dc_id},
        )
        cert_rows = await _sql(request).query(
            f"""
            SELECT worker_id, certification
            FROM {settings.table("worker_certifications")}
            WHERE worker_id IN (
              SELECT worker_id FROM {settings.table("workers")} WHERE dc_id = :dc_id
            )
            """,
            {"dc_id": dc_id},
        )
        certs_by_worker: dict[str, list[str]] = {}
        for row in cert_rows:
            certs_by_worker.setdefault(row["worker_id"], []).append(row["certification"])
        worker_lookup = {
            row["worker_id"]: {**row, "certifications": sorted(certs_by_worker.get(row["worker_id"], []))}
            for row in workers
        }
        requirements = [{**row, "requirement_id": _req_id(row)} for row in requirements]
        coverage = [{**row, "requirement_id": _req_id(row)} for row in coverage]
        assignments = [{**row, "requirement_id": _req_id(row)} for row in assignments]
        assigned_edges = [
            {
                "requirement_id": assignment["requirement_id"],
                "worker_id": assignment["worker_id"],
                "status": "assigned",
            }
            for assignment in assignments
        ]
        assigned_pairs = {(edge["requirement_id"], edge["worker_id"]) for edge in assigned_edges}
        muted_edges: list[dict[str, str]] = []
        for requirement in requirements:
            role = requirement["role"]
            required_cert = requirement.get("required_certification")
            candidates = [
                worker
                for worker in worker_lookup.values()
                if worker["role"] == role and (not required_cert or required_cert in worker["certifications"])
            ][:18]
            for worker in candidates:
                key = (requirement["requirement_id"], worker["worker_id"])
                if key not in assigned_pairs:
                    muted_edges.append(
                        {
                            "requirement_id": requirement["requirement_id"],
                            "worker_id": worker["worker_id"],
                            "status": "eligible",
                        }
                    )
        workers_with_certs = list(worker_lookup.values())
        return {
            "dc_id": dc_id,
            "run_id": summary_rows[0].get("run_id") if summary_rows else "latest",
            "notebook_path": "notebooks/03_solve_staffing_plan.py",
            "last_run_at": summary_rows[0].get("created_at") if summary_rows else None,
            "summary": summary_rows[0] if summary_rows else {},
            "requirements": requirements,
            "assignments": assignments,
            "coverage": coverage,
            "workers": workers_with_certs,
            "graph_edges": [*assigned_edges, *muted_edges[:260]],
        }
    except Exception as exc:
        return _fallback_or_raise(settings, "sql_warehouse", "read staffing plan", exc, demo_data.staffing(dc_id))


def _wave_id_for_dc(dc_id: str) -> str:
    if dc_id == "DE-CEN":
        return "wave-de-cen-thu-am"
    return f"wave-{dc_id.lower()}"


@router.get("/bootstrap")
async def bootstrap(request: Request) -> dict[str, Any]:
    settings = _settings(request)
    if settings.demo_mode:
        forecast_payload = demo_data.forecast_overview()
        return {
            "forecast": forecast_payload,
            "staffing_by_dc": {dc["dc_id"]: demo_data.staffing(dc["dc_id"]) for dc in forecast_payload["dcs"]},
            "routes_by_wave": {
                _wave_id_for_dc(dc["dc_id"]): demo_data.wave_routes(_wave_id_for_dc(dc["dc_id"]))
                for dc in forecast_payload["dcs"]
            },
        }

    try:
        forecast_payload = await forecast_overview(request)
        summary_rows = await _sql(request).query(f"SELECT * FROM {settings.table('staffing_coverage_summary')}")
        requirements_rows = await _sql(request).query(
            f"""
            SELECT dc_id, requirement_date AS date, shift_name AS shift, role, baseline_required_workers, required_workers, forecast_lines, required_certification
            FROM {settings.table("shift_labor_requirements")}
            ORDER BY dc_id, requirement_date, shift_name, role
            """
        )
        coverage_rows = await _sql(request).query(
            f"""
            SELECT dc_id, requirement_date AS date, shift_name AS shift, role, baseline_required_workers, required_workers, assigned_workers, shortage_workers, coverage_pct
            FROM {settings.table("staffing_coverage_detail")}
            ORDER BY dc_id, requirement_date, shift_name, role
            """
        )
        assignments_rows = await _sql(request).query(
            f"""
            SELECT dc_id, worker_id, worker_name, requirement_date AS date, shift_name AS shift, role, certifications, cost_eur
            FROM {settings.table("staffing_assignments")}
            ORDER BY dc_id, requirement_date, shift_name, role, worker_name
            """
        )
        workers_rows = await _sql(request).query(
            f"""
            SELECT dc_id, worker_id, worker_name, role, base_rate_eur, max_shifts_per_week
            FROM {settings.table("workers")}
            ORDER BY dc_id, role, worker_name
            """
        )
        cert_rows = await _sql(request).query(
            f"""
            SELECT wc.worker_id, wc.certification
            FROM {settings.table("worker_certifications")} wc
            """
        )
    except Exception as exc:
        forecast_payload = demo_data.forecast_overview()
        return _fallback_or_raise(settings, "sql_warehouse", "read bootstrap data", exc, {
            "forecast": forecast_payload,
            "staffing_by_dc": {dc["dc_id"]: demo_data.staffing(dc["dc_id"]) for dc in forecast_payload["dcs"]},
            "routes_by_wave": {
                _wave_id_for_dc(dc["dc_id"]): demo_data.wave_routes(_wave_id_for_dc(dc["dc_id"]))
                for dc in forecast_payload["dcs"]
            },
        })
    certs_by_worker: dict[str, list[str]] = {}
    for row in cert_rows:
        certs_by_worker.setdefault(row["worker_id"], []).append(row["certification"])
    summaries = {row["dc_id"]: row for row in summary_rows}
    staffing_by_dc: dict[str, dict[str, Any]] = {}
    for dc in forecast_payload.get("dcs", []):
        dc_id = dc["dc_id"]
        requirements = [{**row, "requirement_id": _req_id(row)} for row in requirements_rows if row["dc_id"] == dc_id]
        coverage = [{**row, "requirement_id": _req_id(row)} for row in coverage_rows if row["dc_id"] == dc_id]
        assignments = [{**row, "requirement_id": _req_id(row)} for row in assignments_rows if row["dc_id"] == dc_id]
        workers_with_certs = [
            {**row, "certifications": sorted(certs_by_worker.get(row["worker_id"], []))}
            for row in workers_rows
            if row["dc_id"] == dc_id
        ]
        worker_lookup = {worker["worker_id"]: worker for worker in workers_with_certs}
        assigned_edges = [
            {"requirement_id": assignment["requirement_id"], "worker_id": assignment["worker_id"], "status": "assigned"}
            for assignment in assignments
        ]
        assigned_pairs = {(edge["requirement_id"], edge["worker_id"]) for edge in assigned_edges}
        muted_edges: list[dict[str, str]] = []
        for requirement in requirements:
            candidates = [
                worker
                for worker in workers_with_certs
                if worker["role"] == requirement["role"]
                and (not requirement.get("required_certification") or requirement["required_certification"] in worker["certifications"])
            ][:18]
            for worker in candidates:
                key = (requirement["requirement_id"], worker["worker_id"])
                if key not in assigned_pairs:
                    muted_edges.append({"requirement_id": requirement["requirement_id"], "worker_id": worker["worker_id"], "status": "eligible"})
        staffing_by_dc[dc_id] = {
            "dc_id": dc_id,
            "run_id": summaries.get(dc_id, {}).get("run_id", "latest"),
            "notebook_path": "notebooks/03_solve_staffing_plan.py",
            "last_run_at": summaries.get(dc_id, {}).get("created_at"),
            "summary": summaries.get(dc_id, {}),
            "requirements": requirements,
            "assignments": assignments,
            "coverage": coverage,
            "workers": list(worker_lookup.values()),
            "graph_edges": [*assigned_edges, *muted_edges[:260]],
        }
    routes_by_wave: dict[str, dict[str, Any]] = {}
    for dc in forecast_payload.get("dcs", []):
        try:
            wave_payload = await dc_waves(dc["dc_id"], request)
            wave_ids = [wave["wave_id"] for wave in wave_payload.get("waves", []) if wave.get("wave_id")]
        except Exception:
            wave_ids = [_wave_id_for_dc(dc["dc_id"])]
        if not wave_ids:
            wave_ids = [_wave_id_for_dc(dc["dc_id"])]
        for wave_id in wave_ids:
            if wave_id in routes_by_wave:
                continue
            try:
                routes_by_wave[wave_id] = await routes(wave_id, request)
            except Exception:
                if settings.allow_demo_fallback:
                    routes_by_wave[wave_id] = demo_data.wave_routes(wave_id)
                continue
    if not routes_by_wave:
        try:
            fallback_wave = _wave_id_for_dc(forecast_payload.get("primary_dc_id", "DE-CEN"))
            routes_by_wave[fallback_wave] = await routes(fallback_wave, request)
        except Exception as exc:
            return _fallback_or_raise(settings, "lakebase", "read planned routes", exc, {
                "forecast": forecast_payload,
                "staffing_by_dc": staffing_by_dc,
                "routes_by_wave": {},
            })
    return {
        "forecast": forecast_payload,
        "staffing_by_dc": staffing_by_dc,
        "routes_by_wave": routes_by_wave,
    }


@router.get("/dcs/{dc_id}/waves")
async def dc_waves(dc_id: str, request: Request) -> dict[str, Any]:
    settings = _settings(request)
    pools = getattr(request.app.state, "lakebase_pools", None)
    if pools and not settings.demo_mode:
        try:
            rows = await pools.fetch(
                settings.lakebase_production_branch,
                "SELECT wave_id, label, status FROM app.plan_waves WHERE dc_id = $1 ORDER BY wave_id",
                dc_id,
            )
            if rows:
                return {"dc_id": dc_id, "waves": rows}
        except Exception as exc:
            if not settings.allow_demo_fallback:
                _raise_dependency("lakebase", "list planned waves", exc)
    return {
        "dc_id": dc_id,
        "waves": [
            {
                "wave_id": _wave_id_for_dc(dc_id),
                "label": f"{dc_id} planned wave",
                "orders": 18,
                "pick_lines": 142,
                "status": "planned",
            }
        ],
    }


@router.get("/waves/{wave_id}/routes")
async def routes(wave_id: str, request: Request) -> dict[str, Any]:
    settings = _settings(request)
    pools = getattr(request.app.state, "lakebase_pools", None)
    if pools and not settings.demo_mode:
        try:
            route_rows = await pools.fetch(
                settings.lakebase_production_branch,
                """
                SELECT route_id, dc_id, layout_id, baseline_seconds, optimized_seconds,
                       savings_seconds, savings_pct, pick_lines, order_id, picker_id, picker_name, picker_color
                FROM app.plan_routes
                WHERE wave_id = $1
                ORDER BY route_id
                """,
                wave_id,
            )
            if route_rows:
                route_ids = [row["route_id"] for row in route_rows]
                stop_rows = await pools.fetch(
                    settings.lakebase_production_branch,
                    """
                    SELECT route_id, stop_seq, zone_id, label, x, y, travel_sec_cumulative
                    FROM app.plan_route_stops
                    WHERE strategy = 'optimized' AND route_id = ANY($1::text[])
                    ORDER BY route_id, stop_seq
                    """,
                    route_ids,
                )
                stops_by_route: dict[str, list[dict[str, Any]]] = {}
                for stop in stop_rows:
                    stops_by_route.setdefault(stop["route_id"], []).append(stop)
                baseline_seconds = sum(int(row["baseline_seconds"]) for row in route_rows)
                optimized_seconds = sum(int(row["optimized_seconds"]) for row in route_rows)
                savings_seconds = baseline_seconds - optimized_seconds
                return {
                    "wave_id": wave_id,
                    "dc_id": route_rows[0]["dc_id"],
                    "layout_id": route_rows[0]["layout_id"],
                    "summary": {
                        "baseline_seconds": baseline_seconds,
                        "optimized_seconds": optimized_seconds,
                        "savings_seconds": savings_seconds,
                        "savings_pct": savings_seconds / baseline_seconds if baseline_seconds else 0,
                        "orders": len(route_rows),
                        "pick_lines": sum(int(row["pick_lines"]) for row in route_rows),
                    },
                    "routes": [
                        _route_payload(route, stops_by_route.get(route["route_id"], []), index)
                        for index, route in enumerate(route_rows)
                    ],
                    "pickers": PICKERS,
                }
        except Exception as exc:
            if not settings.allow_demo_fallback:
                _raise_dependency("lakebase", "read planned routes", exc)
    if settings.demo_mode:
        return demo_data.wave_routes(wave_id)
    try:
        route_rows = await _sql(request).query(
            f"""
            SELECT route_id, wave_id, dc_id, order_id, layout_id, baseline_seconds, optimized_seconds,
                   savings_seconds, savings_pct, pick_lines, picker_id, picker_name, picker_color
            FROM {settings.table("planned_pick_routes")}
            WHERE wave_id = :wave_id
            ORDER BY route_id
            """,
            {"wave_id": wave_id},
        )
        stop_rows = await _sql(request).query(
            f"""
            SELECT route_id, stop_seq, zone_id, label, x, y, travel_sec_cumulative
            FROM {settings.table("planned_pick_route_stops")}
            WHERE wave_id = :wave_id AND strategy = 'optimized'
            ORDER BY route_id, stop_seq
            """,
            {"wave_id": wave_id},
        )
        if route_rows:
            stops_by_route: dict[str, list[dict[str, Any]]] = {}
            for stop in stop_rows:
                stops_by_route.setdefault(stop["route_id"], []).append(stop)
            baseline_seconds = sum(int(row["baseline_seconds"]) for row in route_rows)
            optimized_seconds = sum(int(row["optimized_seconds"]) for row in route_rows)
            savings_seconds = baseline_seconds - optimized_seconds
            return {
                "wave_id": wave_id,
                "dc_id": route_rows[0]["dc_id"],
                "layout_id": route_rows[0]["layout_id"],
                "summary": {
                    "baseline_seconds": baseline_seconds,
                    "optimized_seconds": optimized_seconds,
                    "savings_seconds": savings_seconds,
                    "savings_pct": savings_seconds / baseline_seconds if baseline_seconds else 0,
                    "orders": len(route_rows),
                    "pick_lines": sum(int(row["pick_lines"]) for row in route_rows),
                },
                "routes": [
                    _route_payload(route, stops_by_route.get(route["route_id"], []), index)
                    for index, route in enumerate(route_rows)
                ],
                "pickers": PICKERS,
            }
    except Exception as exc:
        return _fallback_or_raise(settings, "sql_warehouse", "read planned routes", exc, demo_data.wave_routes(wave_id))
    return _fallback_or_raise(
        settings,
        "sql_warehouse",
        "read planned routes",
        RuntimeError(f"No planned routes found for wave_id={wave_id}"),
        demo_data.wave_routes(wave_id),
    )


def _read_layout_file(volume_path: str) -> dict[str, Any]:
    path = Path(volume_path)
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    if volume_path.startswith("/Volumes/"):
        download = WorkspaceClient().files.download(volume_path)
        contents = download.contents.read()
        if isinstance(contents, bytes):
            return json.loads(contents.decode("utf-8"))
        return json.loads(contents)
    raise FileNotFoundError(volume_path)


@router.get("/layouts/{layout_id}")
async def layout(layout_id: str, request: Request) -> dict[str, Any]:
    settings = _settings(request)
    if settings.demo_mode:
        return demo_data.layout(layout_id)
    pools = getattr(request.app.state, "lakebase_pools", None)
    if pools:
        try:
            row = await pools.fetchrow(
                settings.lakebase_production_branch,
                "SELECT volume_path FROM app.dim_layouts WHERE layout_id = $1",
                layout_id,
            )
            if row and row.get("volume_path"):
                return _read_layout_file(row["volume_path"])
        except Exception as exc:
            if not settings.allow_demo_fallback:
                _raise_dependency("lakebase", "read layout path", exc)
    try:
        rows = await _sql(request).query(
            f"""
            SELECT volume_path
            FROM {settings.table("warehouse_layouts")}
            WHERE layout_id = :layout_id
            LIMIT 1
            """,
            {"layout_id": layout_id},
        )
        if rows:
            return _read_layout_file(str(rows[0]["volume_path"]))
    except Exception as exc:
        return _fallback_or_raise(settings, "sql_warehouse", "read warehouse layout", exc, demo_data.layout(layout_id))
    if settings.allow_demo_fallback:
        try:
            return demo_data.layout(layout_id)
        except Exception as exc:
            raise HTTPException(status_code=404, detail="Layout not found") from exc
    raise HTTPException(status_code=404, detail=f"Layout {layout_id} not found")
