from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any
from uuid import uuid4

from backend.config import Settings
from backend.services.branch_manager import BranchManager
from backend.services.lakebase import LakebasePoolManager
from backend.services.simulator import SimulatorRegistry


@dataclass
class DemoSession:
    session_id: str
    branch_id: str
    branch_endpoint: str
    wave_id: str
    dc_id: str
    user_email: str | None
    status: str
    ttl_expires_at: datetime
    created_at: datetime
    simulator_started: bool = False


class SessionService:
    """Coordinates Lakebase branches, session registry rows, and simulators."""

    def __init__(
        self,
        settings: Settings,
        branch_manager: BranchManager,
        simulator: SimulatorRegistry,
        pools: LakebasePoolManager | None = None,
    ) -> None:
        self.settings = settings
        self.branch_manager = branch_manager
        self.simulator = simulator
        self.pools = pools
        self.sessions: dict[str, DemoSession] = {}
        self._demo_approvals: dict[str, list[dict[str, Any]]] = {}
        self._production_schema_ready = False
        self._start_locks: dict[str, asyncio.Lock] = {}

    async def create(self, *, wave_id: str, dc_id: str, user_email: str | None, start_simulator: bool = True) -> DemoSession:
        branch = await self.branch_manager.create_session_branch(user_email)
        session = DemoSession(
            session_id=str(uuid4()),
            branch_id=branch.branch_id,
            branch_endpoint=branch.endpoint_path,
            wave_id=wave_id,
            dc_id=dc_id,
            user_email=user_email,
            status="active",
            ttl_expires_at=branch.ttl_expires_at,
            created_at=datetime.now(timezone.utc),
        )
        self.sessions[session.session_id] = session
        await self._try_ensure_branch_schema(session.branch_id)
        await self._try_register(session)
        if start_simulator:
            await self.start_simulator(session.session_id)
        return session

    async def start_simulator(self, session_id: str) -> bool:
        session = await self.get(session_id)
        if not session:
            return False
        lock = self._start_locks.setdefault(session_id, asyncio.Lock())
        async with lock:
            running = self.simulator.get(session_id)
            if running and running.task and not running.task.done():
                session.simulator_started = True
                return True
            await self._try_ensure_branch_schema(session.branch_id)
            self.simulator.start(
                session_id=session.session_id,
                branch_id=session.branch_id,
                wave_id=session.wave_id,
                dc_id=session.dc_id,
            )
            session.simulator_started = True
            return True

    async def get(self, session_id: str) -> DemoSession | None:
        cached = self.sessions.get(session_id)
        if cached:
            return cached
        rehydrated = await self._try_load_from_db(session_id)
        if rehydrated:
            self.sessions[session_id] = rehydrated
        return rehydrated

    async def end(self, session_id: str) -> bool:
        session = await self.get(session_id)
        if not session:
            return False
        self.sessions.pop(session_id, None)
        session.status = "ended"
        await self.simulator.stop(session_id)
        await self._try_mark_ended(session)
        await self.branch_manager.delete_branch(session.branch_id)
        return True

    async def inject_rush_order(self, session_id: str, picker_ids: list[str] | None = None) -> bool:
        session = await self.get(session_id)
        if not session:
            return False
        self.simulator.inject_rush_order(session_id, picker_ids=picker_ids)
        return True

    async def approve_shift(self, session_id: str, *, dc_id: str, shift_date: str, shift_name: str) -> dict[str, Any] | None:
        session = await self.get(session_id)
        if not session:
            return None
        try:
            shift_date_value = date.fromisoformat(shift_date)
        except ValueError:
            return None
        row = {
            "session_id": session.session_id,
            "dc_id": dc_id,
            "shift_date": shift_date_value.isoformat(),
            "shift_name": shift_name,
            "approved_by": session.user_email,
            "approved_at": datetime.now(timezone.utc).isoformat(),
        }
        if not self.pools or self.settings.demo_mode:
            approvals = [
                item
                for item in self._demo_approvals.get(session_id, [])
                if not (item["dc_id"] == dc_id and item["shift_date"] == row["shift_date"] and item["shift_name"] == shift_name)
            ]
            approvals.append(row)
            self._demo_approvals[session_id] = approvals
            return row
        await self._try_ensure_branch_schema(session.branch_id)
        db_row = await self.pools.fetchrow(
            session.branch_id,
            """
            INSERT INTO app.shift_approvals(session_id, dc_id, shift_date, shift_name, approved_by, approved_at)
            VALUES ($1, $2, $3, $4, $5, now())
            ON CONFLICT (session_id, dc_id, shift_date, shift_name) DO UPDATE SET
              approved_by = EXCLUDED.approved_by,
              approved_at = EXCLUDED.approved_at
            RETURNING session_id, dc_id, shift_date::text AS shift_date, shift_name, approved_by, approved_at
            """,
            session.session_id,
            dc_id,
            shift_date_value,
            shift_name,
            session.user_email,
        )
        return db_row

    async def list_shift_approvals(self, session_id: str) -> list[dict[str, Any]] | None:
        session = await self.get(session_id)
        if not session:
            return None
        if not self.pools or self.settings.demo_mode:
            return sorted(
                self._demo_approvals.get(session_id, []),
                key=lambda row: (row["shift_date"], row["shift_name"], row["dc_id"]),
            )
        await self._try_ensure_branch_schema(session.branch_id)
        return await self.pools.fetch(
            session.branch_id,
            """
            SELECT session_id, dc_id, shift_date::text AS shift_date, shift_name, approved_by, approved_at
            FROM app.shift_approvals
            WHERE session_id = $1
            ORDER BY shift_date, shift_name, dc_id
            """,
            session.session_id,
        )

    async def live_state(self, session_id: str) -> dict[str, Any] | None:
        session = await self.get(session_id)
        if not session:
            return None
        return await self.simulator.live_state(session_id=session.session_id, branch_id=session.branch_id)

    async def mark_browser_active(self, session_id: str) -> bool:
        session = await self.get(session_id)
        if not session:
            return False
        return self.simulator.mark_browser_active(session.session_id)

    async def _try_ensure_production_schema(self) -> None:
        if self._production_schema_ready or not self.pools or self.settings.demo_mode:
            return
        statements = [
            "ALTER TABLE app.demo_sessions ADD COLUMN IF NOT EXISTS wave_id text",
            "ALTER TABLE app.demo_sessions ADD COLUMN IF NOT EXISTS dc_id text",
        ]
        for statement in statements:
            try:
                await self.pools.execute(self.settings.lakebase_production_branch, statement)
            except Exception:
                return
        self._production_schema_ready = True

    async def _try_register(self, session: DemoSession) -> None:
        if not self.pools or self.settings.demo_mode:
            return
        await self._try_ensure_production_schema()
        try:
            await self.pools.execute(
                self.settings.lakebase_production_branch,
                """
                INSERT INTO app.demo_sessions(
                  session_id, user_email, branch_id, branch_endpoint, status,
                  created_at, last_heartbeat, ttl_expires_at, wave_id, dc_id
                )
                VALUES ($1, $2, $3, $4, $5, $6, $6, $7, $8, $9)
                ON CONFLICT (session_id) DO UPDATE SET
                  status = EXCLUDED.status,
                  last_heartbeat = EXCLUDED.last_heartbeat,
                  wave_id = EXCLUDED.wave_id,
                  dc_id = EXCLUDED.dc_id
                """,
                session.session_id,
                session.user_email,
                session.branch_id,
                session.branch_endpoint,
                session.status,
                session.created_at,
                session.ttl_expires_at,
                session.wave_id,
                session.dc_id,
            )
        except Exception:
            return

    async def _try_load_from_db(self, session_id: str) -> DemoSession | None:
        if not self.pools or self.settings.demo_mode:
            return None
        await self._try_ensure_production_schema()
        try:
            row = await self.pools.fetchrow(
                self.settings.lakebase_production_branch,
                """
                SELECT session_id, user_email, branch_id, branch_endpoint, status,
                       created_at, ttl_expires_at, wave_id, dc_id
                FROM app.demo_sessions
                WHERE session_id = $1 AND status = 'active'
                """,
                session_id,
            )
        except Exception:
            return None
        if not row or not row.get("wave_id") or not row.get("dc_id") or not row.get("branch_id"):
            return None
        return DemoSession(
            session_id=row["session_id"],
            branch_id=row["branch_id"],
            branch_endpoint=row.get("branch_endpoint") or "",
            wave_id=row["wave_id"],
            dc_id=row["dc_id"],
            user_email=row.get("user_email"),
            status=row.get("status") or "active",
            ttl_expires_at=row.get("ttl_expires_at") or datetime.now(timezone.utc),
            created_at=row.get("created_at") or datetime.now(timezone.utc),
            simulator_started=False,
        )

    async def _try_ensure_branch_schema(self, branch_id: str, *, required: bool = False) -> None:
        if not self.pools or self.settings.demo_mode:
            return
        statements = [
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
            """,
            """
            CREATE TABLE IF NOT EXISTS app.live_wave_snapshots (
              session_id text PRIMARY KEY,
              payload jsonb NOT NULL,
              updated_at timestamptz DEFAULT now()
            )
            """,
            "ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS route_id text",
            "ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS picker_name text",
            "ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS picker_color text",
            "ALTER TABLE app.live_pick_queue ADD COLUMN IF NOT EXISTS current_stop_seq integer DEFAULT 0",
            "ALTER TABLE app.live_picker_state ADD COLUMN IF NOT EXISTS picker_name text",
            "ALTER TABLE app.live_picker_state ADD COLUMN IF NOT EXISTS picker_color text",
            "ALTER TABLE app.live_picker_state ADD COLUMN IF NOT EXISTS current_order_id text",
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
            """,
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
            """,
            "CREATE INDEX IF NOT EXISTS idx_plan_routes_wave ON app.plan_routes (wave_id)",
            "CREATE INDEX IF NOT EXISTS idx_plan_routes_dc_wave ON app.plan_routes (dc_id, wave_id)",
            "CREATE INDEX IF NOT EXISTS idx_plan_route_stops_route_strategy ON app.plan_route_stops (route_id, strategy)",
            "CREATE INDEX IF NOT EXISTS idx_plan_route_stops_zone ON app.plan_route_stops (zone_id)",
            "CREATE INDEX IF NOT EXISTS idx_live_pick_queue_session ON app.live_pick_queue (session_id)",
            "CREATE INDEX IF NOT EXISTS idx_live_pick_queue_session_status ON app.live_pick_queue (session_id, status)",
            "CREATE INDEX IF NOT EXISTS idx_live_picker_state_session_status ON app.live_picker_state (session_id, status)",
            "CREATE INDEX IF NOT EXISTS idx_live_assignment_events_session_ts ON app.live_assignment_events (session_id, created_at DESC)",
            "CREATE INDEX IF NOT EXISTS idx_reroute_events_session_created ON app.reroute_events (session_id, created_at DESC)",
        ]
        for statement in statements:
            try:
                await self.pools.execute(branch_id, statement)
            except Exception:
                if required:
                    raise
                return

    async def _try_mark_ended(self, session: DemoSession) -> None:
        if not self.pools or self.settings.demo_mode:
            return
        try:
            await self.pools.execute(
                self.settings.lakebase_production_branch,
                """
                UPDATE app.demo_sessions
                SET status = 'ended', ended_at = now(), last_heartbeat = now()
                WHERE session_id = $1
                """,
                session.session_id,
            )
        except Exception:
            return
