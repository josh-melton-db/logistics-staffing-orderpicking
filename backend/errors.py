from __future__ import annotations

from typing import Any

from fastapi import HTTPException


class AppDependencyError(RuntimeError):
    """Actionable runtime error for external Databricks dependencies."""

    def __init__(
        self,
        *,
        dependency: str,
        action: str,
        message: str,
        remediation: str,
        status_code: int = 502,
    ) -> None:
        super().__init__(message)
        self.dependency = dependency
        self.action = action
        self.message = message
        self.remediation = remediation
        self.status_code = status_code

    def detail(self) -> dict[str, Any]:
        return {
            "error": "dependency_unavailable",
            "dependency": self.dependency,
            "action": self.action,
            "message": self.message,
            "remediation": self.remediation,
        }


def dependency_http_exception(exc: AppDependencyError) -> HTTPException:
    return HTTPException(status_code=exc.status_code, detail=exc.detail())


def lakebase_error(action: str, exc: Exception, *, branch_id: str | None = None) -> AppDependencyError:
    message = str(exc) or exc.__class__.__name__
    lowered = message.lower()
    is_permission = any(
        token in lowered
        for token in (
            "permission denied",
            "insufficient privilege",
            "not authorized",
            "unauthorized",
            "forbidden",
            "does not have",
        )
    )
    schema_hint = "schema app" in lowered or "relation \"app." in lowered or "does not exist" in lowered
    if is_permission or schema_hint:
        remediation = (
            "Lakebase app role is missing privileges on the app schema or project. "
            "Run scripts/bootstrap_databricks_app.py to discover the app service principal, "
            "approve CAN_MANAGE on the Lakebase project for live branches, then rerun the setup job "
            "with --var app_service_principal_client_id=<client-id>."
        )
        status_code = 403
    else:
        remediation = (
            "Verify the Lakebase project, production branch, endpoint, and database are available, "
            "then rerun the fresh-workspace bootstrap steps."
        )
        status_code = 502
    branch_text = f" on branch {branch_id}" if branch_id else ""
    return AppDependencyError(
        dependency="lakebase",
        action=f"{action}{branch_text}",
        message=message,
        remediation=remediation,
        status_code=status_code,
    )


def databricks_resource_error(dependency: str, action: str, exc: Exception) -> AppDependencyError:
    message = str(exc) or exc.__class__.__name__
    return AppDependencyError(
        dependency=dependency,
        action=action,
        message=message,
        remediation="Verify the resource exists and the Databricks App service principal has the documented permission.",
        status_code=502,
    )
