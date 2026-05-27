from __future__ import annotations

import asyncio
import re
import time
from uuid import uuid4
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.postgres import Branch, BranchSpec, Duration

from backend.config import Settings
from backend.errors import AppDependencyError, databricks_resource_error
from backend.services.lakebase import LakebasePoolManager


DEMO_BRANCH_PREFIX = "demo-live"


@dataclass
class BranchInfo:
    branch_id: str
    branch_path: str
    endpoint_path: str
    host: str | None
    ttl_expires_at: datetime


class BranchManager:
    """Manages short-lived Lakebase branches used as isolated demo state."""

    def __init__(self, settings: Settings, pools: LakebasePoolManager | None = None) -> None:
        self.settings = settings
        self.client: WorkspaceClient | None = None
        self.pools = pools

    def branch_id_for_user(self, user_email: str | None) -> str:
        local_part = (user_email or "anon").split("@")[0]
        slug = re.sub(r"[^a-z0-9-]+", "-", local_part.lower()).strip("-") or "anon"
        slug = slug[:32]
        suffix = f"{int(time.time())}-{uuid4().hex[:6]}"
        branch_id = f"{DEMO_BRANCH_PREFIX}-{slug}-{suffix}"
        return branch_id[:63].rstrip("-")

    async def create_session_branch(self, user_email: str | None) -> BranchInfo:
        if self.settings.demo_mode:
            return self._demo_branch(user_email)
        await self._enforce_soft_cap()
        if self.client is None:
            self.client = WorkspaceClient()
        branch_id = self.branch_id_for_user(user_email)
        source = self.settings.production_branch_path
        branch = Branch(
            spec=BranchSpec(
                source_branch=source,
                ttl=Duration(seconds=self.settings.live_branch_ttl_seconds),
            )
        )
        try:
            operation = await asyncio.to_thread(
                self.client.postgres.create_branch,
                parent=self.settings.lakebase_project_path,
                branch=branch,
                branch_id=branch_id,
            )
            await asyncio.to_thread(operation.wait)
            if self.pools:
                await self.pools.prewarm(branch_id)
                endpoint = await self.pools.resolve_endpoint(branch_id)
                host = endpoint.host
            else:
                host = None
        except AppDependencyError:
            raise
        except Exception as exc:
            raise databricks_resource_error("lakebase", "create live demo branch", exc) from exc
        return BranchInfo(
            branch_id=branch_id,
            branch_path=f"{self.settings.lakebase_project_path}/branches/{branch_id}",
            endpoint_path=f"{self.settings.lakebase_project_path}/branches/{branch_id}/endpoints/primary",
            host=host,
            ttl_expires_at=datetime.now(timezone.utc) + timedelta(seconds=self.settings.live_branch_ttl_seconds),
        )

    async def delete_branch(self, branch_id: str) -> None:
        if self.settings.demo_mode:
            return
        if self.client is None:
            self.client = WorkspaceClient()
        if self.pools:
            await self.pools.close_branch(branch_id)
        try:
            await asyncio.to_thread(
                self.client.postgres.delete_branch,
                name=f"{self.settings.lakebase_project_path}/branches/{branch_id}",
            )
        except AppDependencyError:
            raise
        except Exception as exc:
            raise databricks_resource_error("lakebase", "delete live demo branch", exc) from exc

    async def list_demo_branches(self) -> list[str]:
        if self.settings.demo_mode:
            return []
        if self.client is None:
            self.client = WorkspaceClient()
        branches = await asyncio.to_thread(
            lambda: list(self.client.postgres.list_branches(parent=self.settings.lakebase_project_path))
        )
        out: list[str] = []
        for branch in branches:
            branch_name = branch.name or ""
            branch_id = branch_name.rsplit("/", 1)[-1]
            if branch_id.startswith(f"{DEMO_BRANCH_PREFIX}-"):
                out.append(branch_id)
        return out

    async def _enforce_soft_cap(self) -> None:
        active = await self.list_demo_branches()
        overflow = len(active) - self.settings.live_branch_soft_cap + 1
        if overflow <= 0:
            return
        for branch_id in sorted(active)[:overflow]:
            try:
                await self.delete_branch(branch_id)
            except Exception:
                continue

    def _demo_branch(self, user_email: str | None) -> BranchInfo:
        branch_id = self.branch_id_for_user(user_email)
        return BranchInfo(
            branch_id=branch_id,
            branch_path=f"demo://{branch_id}",
            endpoint_path=f"demo://{branch_id}/primary",
            host=None,
            ttl_expires_at=datetime.now(timezone.utc) + timedelta(seconds=self.settings.live_branch_ttl_seconds),
        )
