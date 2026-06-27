from __future__ import annotations

import asyncio
import itertools
import json
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from databricks.sdk import WorkspaceClient

from backend.config import Settings
from backend.demo_data import wave_routes
from backend.errors import databricks_resource_error
from backend.services.route_context_builder import RouteContext, RouteContextBuilder
from backend.services.route_optimizer import optimize_open_route, route_seconds
from backend.services.lakebase import LakebasePoolManager
from backend.services.reroute_contracts import RerouteRequest
from backend.services.sql import DatabricksSqlService

PICKER_COLORS = [
    "#2563eb",
    "#16a34a",
    "#d97706",
    "#7c3aed",
    "#dc2626",
    "#0891b2",
    "#db2777",
    "#65a30d",
    "#f97316",
    "#0ea5e9",
]
ACTIVE_PICKER_LIMIT = 10
FALLBACK_PICKER_NAMES = [
    "Anna Keller",
    "Milan Horak",
    "Emilia Fischer",
    "Petra Novak",
    "Lukas Schneider",
    "Sofia Romano",
    "Jan Kovacs",
    "Maria Costa",
    "Tomas Vargas",
    "Hanna Becker",
]
FALLBACK_PICKERS = [
    {"picker_id": f"P-{100 + idx:03d}", "name": name, "color": PICKER_COLORS[idx % len(PICKER_COLORS)]}
    for idx, name in enumerate(FALLBACK_PICKER_NAMES)
]


@dataclass
class LiveSessionState:
    session_id: str
    branch_id: str
    wave_id: str
    dc_id: str
    queue: asyncio.Queue[dict[str, Any]] = field(default_factory=asyncio.Queue)
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    rush_requested: asyncio.Event = field(default_factory=asyncio.Event)
    rush_picker_pool: list[str] = field(default_factory=list)
    rush_count: int = 0
    task: asyncio.Task[None] | None = None
    last_event_id: int = 0
    snapshot: dict[str, Any] = field(default_factory=dict)
    layout_id: str | None = None
    last_browser_activity_at: float = field(default_factory=time.monotonic)


class SimulatorRegistry:
    """Runs deterministic live wave simulators and fans updates out over SSE."""

    def __init__(
        self,
        pools: LakebasePoolManager | None = None,
        settings: Settings | None = None,
        sql: DatabricksSqlService | None = None,
    ) -> None:
        self.pools = pools
        self.settings = settings
        self.sql = sql
        self.client: WorkspaceClient | None = None
        self.sessions: dict[str, LiveSessionState] = {}
        self._picker_cache: dict[str, list[dict[str, Any]]] = {}
        self.route_context_builder = RouteContextBuilder(pools)

    def start(self, *, session_id: str, branch_id: str, wave_id: str, dc_id: str) -> LiveSessionState:
        existing = self.sessions.get(session_id)
        if existing and existing.task and not existing.task.done():
            return existing
        state = LiveSessionState(session_id=session_id, branch_id=branch_id, wave_id=wave_id, dc_id=dc_id)
        state.task = asyncio.create_task(self._run(state), name=f"simulator-{session_id}")
        self.sessions[session_id] = state
        return state

    async def stop(self, session_id: str) -> None:
        state = self.sessions.pop(session_id, None)
        if not state:
            return
        state.stop_event.set()
        if state.task:
            state.task.cancel()
            try:
                await state.task
            except asyncio.CancelledError:
                pass

    def get(self, session_id: str) -> LiveSessionState | None:
        return self.sessions.get(session_id)

    def mark_browser_active(self, session_id: str) -> bool:
        state = self.sessions.get(session_id)
        if not state:
            return False
        state.last_browser_activity_at = time.monotonic()
        return True

    def has_recent_browser_activity(self, state: LiveSessionState) -> bool:
        timeout = self.settings.browser_activity_timeout_seconds if self.settings else 45
        return time.monotonic() - state.last_browser_activity_at <= timeout

    async def _wait_for_browser_activity(self, state: LiveSessionState) -> bool:
        while not state.stop_event.is_set():
            if self.has_recent_browser_activity(state):
                return True
            try:
                await asyncio.wait_for(state.stop_event.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                continue
        return False

    def inject_rush_order(self, session_id: str, picker_ids: list[str] | None = None) -> None:
        state = self.sessions.get(session_id)
        if state:
            self.mark_browser_active(session_id)
            state.rush_picker_pool = list(picker_ids or [])
            state.rush_requested.set()

    async def _publish(self, state: LiveSessionState, event_type: str, payload: dict[str, Any]) -> None:
        state.last_event_id += 1
        event = {
            "id": str(state.last_event_id),
            "event": event_type,
            "data": payload,
        }
        state.snapshot = payload if event_type == "snapshot" else {**state.snapshot, **payload}
        if self.pools:
            snapshot = state.snapshot
            await self._persist_tick(state, event_type, payload, snapshot)
        await state.queue.put(event)

    async def _persist_tick(
        self,
        state: LiveSessionState,
        event_type: str,
        payload: dict[str, Any],
        snapshot: dict[str, Any],
    ) -> None:
        try:
            await self._try_persist_snapshot(state, snapshot)
            await self._try_persist_event(state, event_type, payload)
            asyncio.create_task(self._persist_normalized_state(state, payload, snapshot))
        except Exception:
            return

    async def _persist_normalized_state(
        self,
        state: LiveSessionState,
        payload: dict[str, Any],
        snapshot: dict[str, Any],
    ) -> None:
        try:
            if payload.get("routes"):
                await self._try_persist_routes(state, payload["routes"])
            if any(key in payload for key in ("queue", "workers", "kpis")):
                await self._try_persist_state(state, snapshot)
        except Exception:
            return

    async def _try_persist_snapshot(self, state: LiveSessionState, snapshot: dict[str, Any]) -> None:
        if not self.pools:
            return
        try:
            await self.pools.execute(
                state.branch_id,
                """
                INSERT INTO app.live_wave_snapshots(session_id, payload, updated_at)
                VALUES ($1, $2::jsonb, now())
                ON CONFLICT (session_id) DO UPDATE SET
                  payload = EXCLUDED.payload,
                  updated_at = now()
                """,
                state.session_id,
                json.dumps(snapshot),
            )
        except Exception:
            return

    async def _try_persist_event(self, state: LiveSessionState, event_type: str, payload: dict[str, Any]) -> None:
        try:
            await self.pools.execute(
                state.branch_id,
                """
                INSERT INTO app.live_assignment_events(event_id, session_id, event_type, payload, created_at)
                VALUES ($1, $2, $3, $4::jsonb, now())
                """,
                str(uuid4()),
                state.session_id,
                event_type,
                json.dumps(payload),
            )
        except Exception:
            # The simulator must never fail the demo because the optional event log is unavailable.
            return

    async def _try_persist_reroute_event(
        self,
        state: LiveSessionState,
        *,
        route_context: RouteContext,
        optimized_seconds: int,
        response_points: list[dict[str, Any]],
        status: str = "succeeded",
        error_message: str | None = None,
    ) -> None:
        if not self.pools:
            return
        request = route_context.request
        try:
            event_id = str(uuid4())
            await self.pools.execute(
                state.branch_id,
                """
                INSERT INTO app.reroute_events(
                  event_id, session_id, route_id, order_id, picker_id, reason,
                  solver_name, model_version, status, solve_ms, before_seconds,
                  after_seconds, candidate_count, request_summary, response_summary,
                  created_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::jsonb, $15::jsonb, now())
                """,
                event_id,
                state.session_id,
                request.route_id,
                request.order_id,
                request.picker_id,
                request.reason,
                "ortools",
                self.settings.route_optimizer_endpoint if self.settings else None,
                status,
                0,
                route_context.before_seconds,
                optimized_seconds,
                route_context.candidate_count,
                json.dumps(route_context.request_summary),
                json.dumps(
                    {
                        "error": error_message,
                        "optimized_seconds": optimized_seconds,
                        "zone_ids": [int(point["zone_id"]) for point in response_points],
                    }
                ),
            )
            for point in request.points:
                await self.pools.execute(
                    state.branch_id,
                    """
                    INSERT INTO app.reroute_candidates(event_id, session_id, zone_id, label, x, y, reason, created_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, now())
                    ON CONFLICT (event_id, zone_id) DO NOTHING
                    """,
                    event_id,
                    state.session_id,
                    point.zone_id,
                    point.label,
                    point.x,
                    point.y,
                    request.reason,
                )
        except Exception:
            return

    async def _try_persist_state(self, state: LiveSessionState, payload: dict[str, Any]) -> None:
        if not self.pools:
            return
        try:
            await self.pools.execute(state.branch_id, "DELETE FROM app.live_pick_queue WHERE session_id = $1", state.session_id)
            for item in payload.get("queue", []):
                await self.pools.execute(
                    state.branch_id,
                    """
                    INSERT INTO app.live_pick_queue(
                      order_id, session_id, route_id, priority, status, assigned_picker,
                      picker_name, picker_color, lines, current_stop_seq
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    ON CONFLICT (order_id) DO UPDATE SET
                      route_id = EXCLUDED.route_id,
                      status = EXCLUDED.status,
                      assigned_picker = EXCLUDED.assigned_picker,
                      picker_name = EXCLUDED.picker_name,
                      picker_color = EXCLUDED.picker_color,
                      lines = EXCLUDED.lines,
                      current_stop_seq = EXCLUDED.current_stop_seq
                    """,
                    item["order_id"],
                    state.session_id,
                    item["route_id"],
                    item["priority"],
                    item["status"],
                    item["assigned_picker"],
                    item.get("picker_name"),
                    item.get("picker_color"),
                    int(item["lines"]),
                    int(item.get("current_stop_seq") or 0),
                )
            for worker in payload.get("workers", []):
                await self.pools.execute(
                    state.branch_id,
                    """
                    INSERT INTO app.live_picker_state(
                      session_id, picker_id, picker_name, picker_color, x, y, current_zone,
                      status, current_route_id, current_order_id, current_stop_seq, last_event_ts
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now())
                    ON CONFLICT (session_id, picker_id) DO UPDATE SET
                      picker_name = EXCLUDED.picker_name,
                      picker_color = EXCLUDED.picker_color,
                      x = EXCLUDED.x,
                      y = EXCLUDED.y,
                      current_zone = EXCLUDED.current_zone,
                      status = EXCLUDED.status,
                      current_route_id = EXCLUDED.current_route_id,
                      current_order_id = EXCLUDED.current_order_id,
                      current_stop_seq = EXCLUDED.current_stop_seq,
                      last_event_ts = now()
                    """,
                    state.session_id,
                    worker["picker_id"],
                    worker.get("name"),
                    worker.get("color"),
                    float(worker["x"]),
                    float(worker["y"]),
                    worker["current_zone"],
                    worker["status"],
                    worker.get("current_route_id"),
                    worker.get("current_order_id"),
                    int(worker.get("current_stop_seq") or 0),
                )
            kpis = payload.get("kpis")
            if kpis:
                await self.pools.execute(
                    state.branch_id,
                    """
                    INSERT INTO app.live_wave_status(session_id, queue_depth, completed_lines, walk_time_saved_sec, on_time_pct, updated_at)
                    VALUES ($1, $2, $3, $4, $5, now())
                    ON CONFLICT (session_id) DO UPDATE SET
                      queue_depth = EXCLUDED.queue_depth,
                      completed_lines = EXCLUDED.completed_lines,
                      walk_time_saved_sec = EXCLUDED.walk_time_saved_sec,
                      on_time_pct = EXCLUDED.on_time_pct,
                      updated_at = now()
                    """,
                    state.session_id,
                    int(kpis["queue_depth"]),
                    int(kpis["completed_lines"]),
                    int(kpis["walk_time_saved_sec"]),
                    float(kpis["on_time_pct"]),
                )
        except Exception:
            return

    async def _try_persist_routes(self, state: LiveSessionState, routes: list[dict[str, Any]]) -> None:
        if not self.pools or not state.layout_id:
            return
        try:
            for route in routes:
                baseline_seconds = int(route.get("baseline_seconds") or route.get("optimized_seconds") or 0)
                optimized_seconds = int(route.get("optimized_seconds") or 0)
                savings_seconds = max(baseline_seconds - optimized_seconds, 0)
                await self.pools.execute(
                    state.branch_id,
                    """
                    INSERT INTO app.plan_routes(
                      route_id, wave_id, dc_id, order_id, layout_id, baseline_seconds,
                      optimized_seconds, savings_seconds, savings_pct, pick_lines,
                      picker_id, picker_name, picker_color
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                    ON CONFLICT (route_id) DO UPDATE SET
                      wave_id = EXCLUDED.wave_id,
                      dc_id = EXCLUDED.dc_id,
                      order_id = EXCLUDED.order_id,
                      layout_id = EXCLUDED.layout_id,
                      baseline_seconds = EXCLUDED.baseline_seconds,
                      optimized_seconds = EXCLUDED.optimized_seconds,
                      savings_seconds = EXCLUDED.savings_seconds,
                      savings_pct = EXCLUDED.savings_pct,
                      pick_lines = EXCLUDED.pick_lines,
                      picker_id = EXCLUDED.picker_id,
                      picker_name = EXCLUDED.picker_name,
                      picker_color = EXCLUDED.picker_color
                    """,
                    route["route_id"],
                    state.wave_id,
                    state.dc_id,
                    route["order_id"],
                    state.layout_id,
                    baseline_seconds,
                    optimized_seconds,
                    savings_seconds,
                    savings_seconds / baseline_seconds if baseline_seconds else 0,
                    int(route.get("pick_lines") or 0),
                    route.get("picker_id"),
                    route.get("picker_name"),
                    route.get("color"),
                )
                await self.pools.execute(
                    state.branch_id,
                    "DELETE FROM app.plan_route_stops WHERE route_id = $1 AND strategy = 'optimized'",
                    route["route_id"],
                )
                for index, point in enumerate(route.get("points") or []):
                    await self.pools.execute(
                        state.branch_id,
                        """
                        INSERT INTO app.plan_route_stops(route_id, strategy, stop_seq, zone_id, label, x, y, travel_sec_cumulative)
                        VALUES ($1, 'optimized', $2, $3, $4, $5, $6, $7)
                        """,
                        route["route_id"],
                        int(point.get("stop_seq") or index),
                        int(point["zone_id"]),
                        point["label"],
                        float(point["x"]),
                        float(point["y"]),
                        int(point.get("travel_sec_cumulative") or 0),
                    )
        except Exception:
            return

    async def live_state(self, *, session_id: str, branch_id: str) -> dict[str, Any]:
        state = self.sessions.get(session_id)
        if not self.pools:
            snapshot = state.snapshot if state else {}
            return {
                "session_id": session_id,
                "branch_id": branch_id,
                "workers": snapshot.get("workers", []),
                "queue": snapshot.get("queue", []),
                "routes": snapshot.get("routes", []),
                "kpis": snapshot.get("kpis"),
            }
        try:
            snapshot_row = await self.pools.fetchrow(
                branch_id,
                """
                SELECT payload
                FROM app.live_wave_snapshots
                WHERE session_id = $1
                """,
                session_id,
            )
            if snapshot_row and snapshot_row.get("payload"):
                payload = snapshot_row["payload"]
                snapshot = json.loads(payload) if isinstance(payload, str) else payload
                return {
                    "session_id": session_id,
                    "branch_id": branch_id,
                    "workers": snapshot.get("workers", []),
                    "queue": snapshot.get("queue", []),
                    "routes": snapshot.get("routes", []),
                    "kpis": snapshot.get("kpis"),
                }
            queue = await self.pools.fetch(
                branch_id,
                """
                SELECT order_id, route_id, priority, status, assigned_picker,
                       COALESCE(picker_name, assigned_picker) AS picker_name,
                       COALESCE(picker_color, '#2563eb') AS picker_color,
                       lines, COALESCE(current_stop_seq, 0) AS current_stop_seq
                FROM app.live_pick_queue
                WHERE session_id = $1
                ORDER BY CASE WHEN priority = 'rush' THEN 0 ELSE 1 END, created_at, order_id
                """,
                session_id,
            )
            workers = await self.pools.fetch(
                branch_id,
                """
                SELECT picker_id, COALESCE(picker_name, picker_id) AS name,
                       COALESCE(picker_color, '#2563eb') AS color, x, y, current_zone,
                       status, current_route_id, current_order_id, current_stop_seq
                FROM app.live_picker_state
                WHERE session_id = $1
                ORDER BY picker_id
                """,
                session_id,
            )
            kpis = await self.pools.fetchrow(
                branch_id,
                """
                SELECT queue_depth, completed_lines, walk_time_saved_sec, on_time_pct
                FROM app.live_wave_status
                WHERE session_id = $1
                """,
                session_id,
            )
            route_ids = sorted(
                {
                    row["route_id"]
                    for row in queue
                    if row.get("route_id")
                }
                | {
                    row["current_route_id"]
                    for row in workers
                    if row.get("current_route_id")
                }
            )
            routes = await self._load_routes_by_id(branch_id, route_ids) if route_ids else []
            return {
                "session_id": session_id,
                "branch_id": branch_id,
                "workers": workers,
                "queue": queue,
                "routes": routes,
                "kpis": kpis,
            }
        except Exception:
            if self.settings and not self.settings.allow_demo_fallback:
                raise
            snapshot = state.snapshot if state else {}
            return {
                "session_id": session_id,
                "branch_id": branch_id,
                "workers": snapshot.get("workers", []),
                "queue": snapshot.get("queue", []),
                "routes": snapshot.get("routes", []),
                "kpis": snapshot.get("kpis"),
            }

    async def _load_routes_by_id(self, branch_id: str, route_ids: list[str]) -> list[dict[str, Any]]:
        route_rows = await self.pools.fetch(
            branch_id,
            """
            SELECT route_id, order_id, pick_lines, optimized_seconds, picker_id, picker_name, picker_color
            FROM app.plan_routes
            WHERE route_id = ANY($1::text[])
            ORDER BY route_id
            """,
            route_ids,
        )
        stop_rows = await self.pools.fetch(
            branch_id,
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
        return [
            {
                "route_id": route["route_id"],
                "order_id": route["order_id"],
                "picker_id": route.get("picker_id") or "",
                "picker_name": route.get("picker_name") or "",
                "color": route.get("picker_color") or "#2563eb",
                "pick_lines": int(route.get("pick_lines") or 0),
                "optimized_seconds": int(route.get("optimized_seconds") or 0),
                "points": [
                    {
                        "zone_id": int(stop["zone_id"]),
                        "label": stop["label"],
                        "x": float(stop["x"]),
                        "y": float(stop["y"]),
                        "stop_seq": int(stop["stop_seq"]),
                        "travel_sec_cumulative": int(stop["travel_sec_cumulative"] or 0),
                    }
                    for stop in stops_by_route.get(route["route_id"], [])
                ],
            }
            for route in route_rows
        ]

    async def _load_pickers(self, dc_id: str) -> list[dict[str, Any]]:
        cached = self._picker_cache.get(dc_id)
        if cached:
            return cached
        if not self.sql or not self.settings or self.settings.demo_mode:
            self._picker_cache[dc_id] = FALLBACK_PICKERS
            return FALLBACK_PICKERS
        try:
            rows = await self.sql.query(
                f"""
                SELECT DISTINCT w.worker_id, w.worker_name
                FROM {self.settings.table("workers")} w
                JOIN {self.settings.table("staffing_assignments")} a USING (worker_id)
                WHERE w.dc_id = :dc_id AND w.role = 'Picker'
                ORDER BY w.worker_name
                LIMIT {ACTIVE_PICKER_LIMIT}
                """,
                {"dc_id": dc_id},
            )
        except Exception:
            if self.settings and not self.settings.allow_demo_fallback:
                raise
            rows = []
        pickers = [
            {
                "picker_id": row["worker_id"],
                "name": row["worker_name"],
                "color": PICKER_COLORS[idx % len(PICKER_COLORS)],
            }
            for idx, row in enumerate(rows)
        ] or FALLBACK_PICKERS
        self._picker_cache[dc_id] = pickers
        return pickers

    async def _load_routes(self, state: LiveSessionState) -> dict[str, Any]:
        if not self.pools:
            return wave_routes(state.wave_id)
        try:
            route_rows = await self.pools.fetch(
                state.branch_id,
                """
                SELECT route_id, order_id, dc_id, layout_id, baseline_seconds, optimized_seconds, pick_lines, picker_id, picker_name, picker_color
                FROM app.plan_routes
                WHERE wave_id = $1
                ORDER BY route_id
                """,
                state.wave_id,
            )
            if not route_rows:
                if self.settings and not self.settings.allow_demo_fallback:
                    raise RuntimeError(f"No planned routes found for wave_id={state.wave_id}")
                return wave_routes(state.wave_id)
            route_ids = [row["route_id"] for row in route_rows]
            stop_rows = await self.pools.fetch(
                state.branch_id,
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
            pickers = await self._load_pickers(state.dc_id)
            routes = []
            for index, route in enumerate(route_rows):
                picker = pickers[index % len(pickers)]
                routes.append(
                    {
                        "route_id": route["route_id"],
                        "order_id": route["order_id"],
                        "picker_id": picker["picker_id"],
                        "picker_name": picker["name"],
                        "color": picker["color"],
                        "pick_lines": int(route["pick_lines"] or 0),
                        "baseline_seconds": int(route["baseline_seconds"] or 0),
                        "optimized_seconds": int(route["optimized_seconds"] or 0),
                        "points": [
                            {
                                "zone_id": int(stop["zone_id"]),
                                "label": stop["label"],
                                "x": float(stop["x"]),
                                "y": float(stop["y"]),
                                "stop_seq": int(stop["stop_seq"]),
                                "travel_sec_cumulative": int(stop["travel_sec_cumulative"] or 0),
                            }
                            for stop in stops_by_route.get(route["route_id"], [])
                        ],
                    }
                )
            return {
                "wave_id": state.wave_id,
                "dc_id": route_rows[0]["dc_id"],
                "layout_id": route_rows[0]["layout_id"],
                "routes": routes,
                "pickers": pickers,
            }
        except Exception:
            if self.settings and not self.settings.allow_demo_fallback:
                raise
            return wave_routes(state.wave_id)

    def _baseline_seconds(self, points_by_zone: dict[int, dict[str, Any]], zone_ids: list[int]) -> int:
        if not points_by_zone:
            return 0
        start_zone = 0
        end_zone = max(points_by_zone)
        middle = [zone for zone in dict.fromkeys(zone_ids) if zone in points_by_zone and zone not in {start_zone, end_zone}]
        order = [start_zone, *middle, end_zone]
        ordered_points = [points_by_zone[zone] for zone in order if zone in points_by_zone]
        return int(route_seconds(ordered_points))

    def _compute_walk_time_saved(
        self,
        queue_items: list[dict[str, Any]],
        planned_routes: list[dict[str, Any]],
        completed_order_ids: set[str],
    ) -> int:
        routes_by_id = {route["route_id"]: route for route in planned_routes}
        total = 0.0
        for item in queue_items:
            route = routes_by_id.get(item["route_id"])
            if not route:
                continue
            baseline = int(route.get("baseline_seconds") or route.get("optimized_seconds") or 0)
            optimized = int(route.get("optimized_seconds") or 0)
            saving = max(baseline - optimized, 0)
            if saving == 0:
                continue
            if item["order_id"] in completed_order_ids:
                total += saving
                continue
            if "started_at" not in item:
                continue
            total_stops = max(len(route.get("points") or []) - 1, 1)
            progress = min(max(int(item.get("current_stop_seq") or 0) / total_stops, 0.0), 1.0)
            total += saving * progress
        return int(total)

    async def _optimize_route(self, points_by_zone: dict[int, dict[str, Any]], zone_ids: list[int]) -> list[dict[str, Any]]:
        endpoint = self.settings.route_optimizer_endpoint if self.settings else None
        if not endpoint or (self.settings and self.settings.demo_mode):
            return optimize_open_route(points_by_zone, zone_ids)
        try:
            return await asyncio.to_thread(self._query_optimizer_endpoint, endpoint, points_by_zone, zone_ids)
        except Exception as exc:
            if self.settings and not self.settings.allow_demo_fallback:
                raise databricks_resource_error("model_serving", "query route optimizer endpoint", exc) from exc
            return optimize_open_route(points_by_zone, zone_ids)

    async def _optimize_reroute(self, request: RerouteRequest) -> list[dict[str, Any]]:
        endpoint = self.settings.route_optimizer_endpoint if self.settings else None
        if not endpoint or (self.settings and self.settings.demo_mode):
            return optimize_open_route(
                request.points_by_zone,
                request.visit_zone_ids,
                start_zone=request.start_zone,
                end_zone=request.end_zone,
            )
        try:
            return await asyncio.to_thread(self._query_reroute_endpoint, endpoint, request)
        except Exception as exc:
            if self.settings and not self.settings.allow_demo_fallback:
                raise databricks_resource_error("model_serving", "query reroute optimizer endpoint", exc) from exc
            return optimize_open_route(
                request.points_by_zone,
                request.visit_zone_ids,
                start_zone=request.start_zone,
                end_zone=request.end_zone,
            )

    def _query_optimizer_endpoint(self, endpoint: str, points_by_zone: dict[int, dict[str, Any]], zone_ids: list[int]) -> list[dict[str, Any]]:
        if self.client is None:
            self.client = WorkspaceClient()
        record = {
            "route_id": "rush-preview",
            "order_id": "rush-preview",
            "points_json": json.dumps(list(points_by_zone.values())),
            "zone_ids_json": json.dumps(zone_ids),
            "start_zone": 0,
            "end_zone": max(points_by_zone),
        }
        response = self.client.api_client.do(
            "POST",
            f"/serving-endpoints/{endpoint}/invocations",
            body={"dataframe_records": [record]},
        )
        prediction = (response.get("predictions") or [])[0]
        return json.loads(prediction["points_json"])

    def _query_reroute_endpoint(self, endpoint: str, request: RerouteRequest) -> list[dict[str, Any]]:
        if self.client is None:
            self.client = WorkspaceClient()
        response = self.client.api_client.do(
            "POST",
            f"/serving-endpoints/{endpoint}/invocations",
            body={"dataframe_records": [request.to_record(json_fields=True)]},
        )
        prediction = (response.get("predictions") or [])[0]
        if prediction.get("points_json"):
            return json.loads(prediction["points_json"])
        return prediction["points"]

    def _worker_for_progress(
        self,
        active_item: dict[str, Any],
        route: dict[str, Any],
        progress: int,
        *,
        move_ticks: int,
        dwell_ticks: int,
    ) -> tuple[dict[str, Any], bool]:
        points = route["points"]
        step_ticks = move_ticks + dwell_ticks
        total_segments = max(len(points) - 1, 1)
        segment = min(progress // step_ticks, total_segments - 1)
        phase = progress % step_ticks
        start = points[segment]
        end = points[min(segment + 1, len(points) - 1)]
        if phase >= move_ticks:
            fraction = 1.0
            status = "picking" if segment < total_segments - 1 else "packing"
        else:
            fraction = phase / move_ticks
            status = "walking"
        x = start["x"] + (end["x"] - start["x"]) * fraction
        y = start["y"] + (end["y"] - start["y"]) * fraction
        complete = progress >= total_segments * step_ticks
        active_item["status"] = "complete" if complete else status
        active_item["current_stop_seq"] = int(end.get("stop_seq") or segment + 1)
        return (
            {
                "picker_id": active_item["assigned_picker"],
                "name": active_item["picker_name"],
                "color": active_item["picker_color"],
                "x": round(x, 1),
                "y": round(y, 1),
                "status": active_item["status"],
                "current_zone": end["label"],
                "current_route_id": active_item["route_id"],
                "current_order_id": active_item["order_id"],
                "current_stop_seq": active_item["current_stop_seq"],
            },
            complete,
        )

    async def _run(self, state: LiveSessionState) -> None:
        routes = await self._load_routes(state)
        state.layout_id = routes.get("layout_id")
        pickers = await self._load_pickers(state.dc_id)
        if not pickers:
            pickers = routes.get("pickers") or list(FALLBACK_PICKERS)
        picker_start_offset = {picker["picker_id"]: idx for idx, picker in enumerate(pickers)}
        planned_routes = routes["routes"]
        for idx, route in enumerate(planned_routes):
            picker = pickers[idx % len(pickers)]
            route["picker_id"] = picker["picker_id"]
            route["picker_name"] = picker["name"]
            route["color"] = picker["color"]
        points_by_zone = {
            int(point["zone_id"]): point
            for route in planned_routes
            for point in route["points"]
        }
        initial_size = max(len(pickers) + 2, 9)
        queue_items = [
            {
                "order_id": route["order_id"],
                "route_id": route["route_id"],
                "priority": "standard",
                "status": "assigned",
                "lines": route["pick_lines"],
                "assigned_picker": route["picker_id"],
                "picker_name": route["picker_name"],
                "picker_color": route["color"],
                "current_stop_seq": 0,
            }
            for route in planned_routes[:initial_size]
        ]
        move_ticks = 4
        dwell_ticks = 1
        step_ticks = move_ticks + dwell_ticks
        seeded = random.Random(state.session_id)
        initialized_pickers: set[str] = set()
        initial_workers: list[dict[str, Any]] = []
        for item in queue_items:
            picker_id = item["assigned_picker"]
            if picker_id in initialized_pickers:
                continue
            route = next((route for route in planned_routes if route["route_id"] == item["route_id"]), None)
            if not route:
                continue
            total_segments = max(len(route.get("points") or []) - 1, 1)
            max_progress = max(total_segments * step_ticks - 1, move_ticks)
            initial_progress = seeded.randint(move_ticks, max_progress)
            item["started_at"] = -initial_progress
            worker, _complete = self._worker_for_progress(
                item,
                route,
                initial_progress,
                move_ticks=move_ticks,
                dwell_ticks=dwell_ticks,
            )
            initial_workers.append(worker)
            initialized_pickers.add(picker_id)
        initial_queue = [
            {key: value for key, value in item.items() if key != "started_at"}
            for item in queue_items
        ]
        await self._publish(
            state,
            "snapshot",
            {
                "session_id": state.session_id,
                "branch_id": state.branch_id,
                "wave_id": state.wave_id,
                "workers": initial_workers,
                "queue": initial_queue,
                "routes": planned_routes[:initial_size],
                "kpis": {"queue_depth": len(queue_items), "completed_lines": 0, "walk_time_saved_sec": 0, "on_time_pct": 0.97},
            },
        )

        tick_counter = itertools.count()
        completed_order_ids: set[str] = set()
        generated_count = 0
        while not state.stop_event.is_set():
            if not await self._wait_for_browser_activity(state):
                break
            tick = next(tick_counter)
            workers = []
            for picker in pickers:
                active_item = next(
                    (
                        item
                        for item in queue_items
                        if item["assigned_picker"] == picker["picker_id"] and item["order_id"] not in completed_order_ids
                        and "started_at" in item
                    ),
                    None,
                )
                if not active_item:
                    active_item = next(
                        (
                            item
                            for item in queue_items
                            if item["assigned_picker"] == picker["picker_id"] and item["order_id"] not in completed_order_ids
                        ),
                        None,
                    )
                if not active_item:
                    continue
                if "started_at" not in active_item:
                    active_item["started_at"] = tick + picker_start_offset.get(picker["picker_id"], 0)
                route = next((item for item in planned_routes if item["route_id"] == active_item["route_id"]), planned_routes[0])
                progress = max(tick - int(active_item["started_at"]), 0)
                if progress == 0 and tick < int(active_item["started_at"]):
                    continue
                worker, complete = self._worker_for_progress(
                    active_item,
                    route,
                    progress,
                    move_ticks=move_ticks,
                    dwell_ticks=dwell_ticks,
                )
                if complete:
                    completed_order_ids.add(active_item["order_id"])
                workers.append(worker)
            if state.rush_requested.is_set():
                state.rush_requested.clear()
                state.rush_count += 1
                eligible_pool = [p for p in pickers if not state.rush_picker_pool or p["picker_id"] in state.rush_picker_pool]
                if not eligible_pool:
                    eligible_pool = pickers
                state.rush_picker_pool = []
                picker = eligible_pool[tick % len(eligible_pool)]
                candidate_zones = sorted(zone for zone in points_by_zone if zone not in {0, max(points_by_zone)})
                offset = (tick + state.rush_count * 3) % max(len(candidate_zones), 1)
                zone_ids = [candidate_zones[(offset + step * 5) % len(candidate_zones)] for step in range(6)]
                active_item = next(
                    (
                        item
                        for item in queue_items
                        if item["assigned_picker"] == picker["picker_id"]
                        and item["order_id"] not in completed_order_ids
                    ),
                    None,
                )
                active_route = next(
                    (route for route in planned_routes if active_item and route["route_id"] == active_item["route_id"]),
                    None,
                )
                rush_order_id = f"RUSH-{datetime.now(timezone.utc).strftime('%H%M%S')}-{state.rush_count:02d}"
                route_id = f"rush-route-{state.rush_count:03d}"
                route_context = await self.route_context_builder.build(
                    branch_id=state.branch_id,
                    session_id=state.session_id,
                    scenario_id=route_id,
                    route_id=route_id,
                    order_id=rush_order_id,
                    picker_id=picker["picker_id"],
                    points_by_zone=points_by_zone,
                    new_zone_ids=zone_ids,
                    active_item=active_item,
                    active_route=active_route,
                    reason="rush_order",
                )
                points = await self._optimize_reroute(route_context.request)
                baseline_seconds = route_context.baseline_seconds or self._baseline_seconds(points_by_zone, zone_ids)
                optimized_seconds = route_seconds(points)
                await self._try_persist_reroute_event(
                    state,
                    route_context=route_context,
                    optimized_seconds=optimized_seconds,
                    response_points=points,
                )
                route = {
                    "route_id": route_id,
                    "order_id": rush_order_id,
                    "picker_id": picker["picker_id"],
                    "picker_name": picker["name"],
                    "color": picker["color"],
                    "pick_lines": random.randint(7, 12),
                    "baseline_seconds": baseline_seconds,
                    "optimized_seconds": optimized_seconds,
                    "points": points,
                    "reroute_context": route_context.request_summary,
                }
                planned_routes.append(route)
                queue_items.insert(
                    0,
                    {
                        "order_id": route["order_id"],
                        "route_id": route["route_id"],
                        "priority": "rush",
                        "status": "assigned",
                        "lines": route["pick_lines"],
                        "assigned_picker": picker["picker_id"],
                        "picker_name": picker["name"],
                        "picker_color": picker["color"],
                        "current_stop_seq": 0,
                    },
                )
            visible_count = sum(1 for item in queue_items if item["order_id"] not in completed_order_ids)
            target_active = max(len(pickers) + 2, 8)
            while visible_count < target_active:
                picker = pickers[(generated_count + tick) % len(pickers)]
                generated_count += 1
                candidate_zones = sorted(zone for zone in points_by_zone if zone not in {0, max(points_by_zone)})
                offset = (tick * 7 + generated_count * 11) % max(len(candidate_zones), 1)
                stride = 5 + (generated_count % 4) * 2
                zone_ids = [
                    candidate_zones[(offset + step * stride + step * step) % len(candidate_zones)]
                    for step in range(6)
                ]
                points = await self._optimize_route(points_by_zone, zone_ids)
                baseline_seconds = self._baseline_seconds(points_by_zone, zone_ids)
                new_route = {
                    "route_id": f"stream-route-{generated_count:04d}",
                    "order_id": f"ORD-LIVE-{generated_count:04d}",
                    "picker_id": picker["picker_id"],
                    "picker_name": picker["name"],
                    "color": picker["color"],
                    "pick_lines": random.randint(7, 13),
                    "baseline_seconds": baseline_seconds,
                    "optimized_seconds": route_seconds(points),
                    "points": points,
                }
                planned_routes.append(new_route)
                queue_items.append(
                    {
                        "order_id": new_route["order_id"],
                        "route_id": new_route["route_id"],
                        "priority": "standard",
                        "status": "assigned",
                        "lines": new_route["pick_lines"],
                        "assigned_picker": picker["picker_id"],
                        "picker_name": picker["name"],
                        "picker_color": picker["color"],
                        "current_stop_seq": 0,
                    }
                )
                visible_count += 1
            visible_queue = [
                {key: value for key, value in item.items() if key != "started_at"}
                for item in queue_items
                if item["order_id"] not in completed_order_ids
            ][: target_active + 4]
            walk_time_saved_sec = self._compute_walk_time_saved(queue_items, planned_routes, completed_order_ids)
            payload = {
                "workers": workers,
                "queue": visible_queue,
                "routes": planned_routes[-(target_active + 4):],
                "kpis": {
                    "queue_depth": len(visible_queue),
                    "completed_lines": sum(int(item["lines"]) for item in queue_items if item["order_id"] in completed_order_ids),
                    "walk_time_saved_sec": walk_time_saved_sec,
                    "on_time_pct": 0.97 if tick < 90 else 0.95,
                },
            }
            await self._publish(
                state,
                "wave_delta",
                payload,
            )
            await asyncio.sleep(2.0)
