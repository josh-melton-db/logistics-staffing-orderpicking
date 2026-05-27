from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any

import asyncpg
from databricks.sdk import WorkspaceClient

from backend.config import Settings
from backend.errors import AppDependencyError, lakebase_error


@dataclass
class LakebaseEndpoint:
    branch_id: str
    branch_path: str
    endpoint_path: str
    host: str
    database: str


@dataclass
class _PoolEntry:
    pool: asyncpg.Pool
    token_expires_at: float
    endpoint: LakebaseEndpoint


class LakebasePoolManager:
    """Creates asyncpg pools for fixed and ephemeral Lakebase branches."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.client = WorkspaceClient()
        self._pools: dict[str, _PoolEntry] = {}
        self._lock = asyncio.Lock()
        self._user_name: str | None = None

    async def resolve_endpoint(self, branch_id: str) -> LakebaseEndpoint:
        branch_path = f"{self.settings.lakebase_project_path}/branches/{branch_id}"
        endpoint_path = f"{branch_path}/endpoints/primary"
        endpoint = await asyncio.to_thread(self.client.postgres.get_endpoint, name=endpoint_path)
        host = endpoint.status.hosts.host if endpoint.status and endpoint.status.hosts else ""
        if not host:
            raise RuntimeError(f"Lakebase endpoint {endpoint_path} did not return a host")
        return LakebaseEndpoint(
            branch_id=branch_id,
            branch_path=branch_path,
            endpoint_path=endpoint_path,
            host=host,
            database=self.settings.lakebase_database,
        )

    async def pool_for_branch(self, branch_id: str) -> asyncpg.Pool:
        async with self._lock:
            entry = self._pools.get(branch_id)
            now = time.time()
            if entry and entry.token_expires_at - now > 600:
                return entry.pool
            if entry:
                await entry.pool.close()
                self._pools.pop(branch_id, None)
            endpoint = await self.resolve_endpoint(branch_id)
            pool = await self._create_pool(endpoint)
            self._pools[branch_id] = _PoolEntry(
                pool=pool,
                token_expires_at=now + 50 * 60,
                endpoint=endpoint,
            )
            return pool

    async def close_branch(self, branch_id: str) -> None:
        async with self._lock:
            entry = self._pools.pop(branch_id, None)
        if entry:
            await entry.pool.close()

    async def close_all(self) -> None:
        async with self._lock:
            entries = list(self._pools.values())
            self._pools.clear()
        for entry in entries:
            await entry.pool.close()

    async def execute(self, branch_id: str, statement: str, *args: Any) -> str:
        try:
            pool = await self.pool_for_branch(branch_id)
            async with pool.acquire() as conn:
                return await conn.execute(statement, *args)
        except AppDependencyError:
            raise
        except Exception as exc:
            raise lakebase_error("execute SQL", exc, branch_id=branch_id) from exc

    async def fetch(self, branch_id: str, statement: str, *args: Any) -> list[dict[str, Any]]:
        try:
            pool = await self.pool_for_branch(branch_id)
            async with pool.acquire() as conn:
                rows = await conn.fetch(statement, *args)
            return [dict(row) for row in rows]
        except AppDependencyError:
            raise
        except Exception as exc:
            raise lakebase_error("query SQL", exc, branch_id=branch_id) from exc

    async def fetchrow(self, branch_id: str, statement: str, *args: Any) -> dict[str, Any] | None:
        try:
            pool = await self.pool_for_branch(branch_id)
            async with pool.acquire() as conn:
                row = await conn.fetchrow(statement, *args)
            return dict(row) if row else None
        except AppDependencyError:
            raise
        except Exception as exc:
            raise lakebase_error("query SQL", exc, branch_id=branch_id) from exc

    async def prewarm(self, branch_id: str) -> None:
        for attempt in range(3):
            try:
                await self.fetchrow(branch_id, "SELECT 1 AS ok")
                return
            except Exception:
                if attempt == 2:
                    raise
                await asyncio.sleep(2)

    async def _create_pool(self, endpoint: LakebaseEndpoint) -> asyncpg.Pool:
        try:
            user_name = await self._current_user_name()
            token = await asyncio.to_thread(
                self.client.postgres.generate_database_credential,
                endpoint=endpoint.endpoint_path,
            )
            return await asyncpg.create_pool(
                host=endpoint.host,
                port=5432,
                database=endpoint.database,
                user=user_name,
                password=token.token,
                ssl="require",
                min_size=1,
                max_size=4,
                command_timeout=30,
                max_inactive_connection_lifetime=120,
            )
        except AppDependencyError:
            raise
        except Exception as exc:
            raise lakebase_error("connect", exc, branch_id=endpoint.branch_id) from exc

    async def _current_user_name(self) -> str:
        if self._user_name:
            return self._user_name
        me = await asyncio.to_thread(self.client.current_user.me)
        self._user_name = me.user_name or "databricks-app"
        return self._user_name
