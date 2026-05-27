from __future__ import annotations

from functools import lru_cache
from os import getenv

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings shared by Databricks Apps and local development."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    catalog: str = Field(default="main", alias="DEMO_CATALOG")
    schema_name: str = Field(
        default="logistics_staffing_orderpicking",
        alias="DEMO_SCHEMA",
    )
    warehouse_id: str | None = Field(default=None, alias="DATABRICKS_SQL_WAREHOUSE_ID")
    lakebase_project_id: str = Field(default="logistics-picking-demo-db-dev", alias="LAKEBASE_PROJECT_ID")
    lakebase_production_branch: str = Field(default="production", alias="LAKEBASE_PRODUCTION_BRANCH")
    lakebase_database: str = Field(default="databricks_postgres", alias="LAKEBASE_DATABASE")
    live_branch_ttl_seconds: int = Field(default=43_200, alias="LIVE_BRANCH_TTL_SECONDS")
    live_branch_soft_cap: int = Field(default=6, alias="LIVE_BRANCH_SOFT_CAP")
    session_idle_timeout_seconds: int = Field(default=1_800, alias="SESSION_IDLE_TIMEOUT_SECONDS")
    browser_activity_timeout_seconds: int = Field(default=45, alias="BROWSER_ACTIVITY_TIMEOUT_SECONDS")
    route_optimizer_endpoint: str | None = Field(default=None, alias="ROUTE_OPTIMIZER_ENDPOINT")
    demo_mode: bool = Field(default=False, alias="DEMO_MODE")
    allow_demo_fallback: bool = Field(default=False, alias="ALLOW_DEMO_FALLBACK")

    @property
    def fq_schema(self) -> str:
        return f"{self.catalog}.{self.schema_name}"

    @property
    def lakebase_project_path(self) -> str:
        if self.lakebase_project_id.startswith("projects/"):
            return self.lakebase_project_id
        return f"projects/{self.lakebase_project_id}"

    @property
    def production_branch_path(self) -> str:
        return f"{self.lakebase_project_path}/branches/{self.lakebase_production_branch}"

    def table(self, name: str) -> str:
        return f"{self.fq_schema}.{name}"


@lru_cache
def get_settings() -> Settings:
    settings = Settings()
    if getenv("DATABRICKS_RUNTIME_VERSION") is None and not settings.warehouse_id:
        settings.demo_mode = True
    return settings
