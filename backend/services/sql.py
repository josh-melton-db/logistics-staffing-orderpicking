from __future__ import annotations

import asyncio
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, StatementParameterListItem

from backend.config import Settings


class DatabricksSqlService:
    """Small wrapper around the Statement Execution API.

    The app uses UC Delta as the analytical contract for Acts 1 and 2. This
    wrapper deliberately keeps reads coarse-grained so the UI does not issue
    N+1 SQL requests while presenting the story.
    """

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.client: WorkspaceClient | None = None

    async def query(self, statement: str, parameters: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if not self.settings.warehouse_id:
            raise RuntimeError("DATABRICKS_SQL_WAREHOUSE_ID is required for UC reads")
        return await asyncio.to_thread(self._query_sync, statement, parameters or {})

    def _query_sync(self, statement: str, parameters: dict[str, Any]) -> list[dict[str, Any]]:
        if self.client is None:
            self.client = WorkspaceClient()
        response = self.client.statement_execution.execute_statement(
            warehouse_id=self.settings.warehouse_id,
            statement=statement,
            parameters=[
                StatementParameterListItem(name=key, value=str(value), type="STRING")
                for key, value in parameters.items()
            ],
            wait_timeout="30s",
            disposition=Disposition.INLINE,
        )
        if not response.result or not response.manifest:
            return []
        columns = [col.name for col in response.manifest.schema.columns]
        rows = response.result.data_array or []
        return [dict(zip(columns, row, strict=False)) for row in rows]
