#!/usr/bin/env python3
"""One-command deploy for the logistics staffing/order-picking demo.

This script wraps the operations that are awkward to express as a single first
bundle deploy: app service-principal discovery, Lakebase project permission
approval, model registration, endpoint creation, app restart, and smoke test.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

from bootstrap_databricks_app import (
    as_dict,
    create_or_update_endpoint,
    find_service_principal_client_id,
    grant_permission,
    latest_model_version,
    workspace_client,
)


ROOT = Path(__file__).resolve().parents[1]


def run(command: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    print(f"+ {' '.join(command)}", flush=True)
    return subprocess.run(command, cwd=ROOT, text=True, check=check)


def run_capture(command: list[str], *, check: bool = False) -> subprocess.CompletedProcess[str]:
    print(f"+ {' '.join(command)}", flush=True)
    return subprocess.run(command, cwd=ROOT, text=True, check=check, capture_output=True)


def bundle_vars(args: argparse.Namespace, *, app_service_principal_client_id: str | None = None) -> list[str]:
    values = {
        "catalog": args.catalog,
        "schema": args.schema,
        "lakebase_project_id": args.lakebase_project_id,
        "warehouse_name": args.warehouse_name,
        "app_name": args.app_name,
        "setup_job_name": args.setup_job_name,
        "route_optimizer_model_job_name": args.route_optimizer_model_job_name,
        "route_optimizer_endpoint_name": args.endpoint_name,
    }
    if app_service_principal_client_id:
        values["app_service_principal_client_id"] = app_service_principal_client_id
    out: list[str] = []
    for key, value in values.items():
        out.extend(["--var", f"{key}={value}"])
    return out


def databricks_base(args: argparse.Namespace) -> list[str]:
    command = ["databricks"]
    if args.profile:
        command.extend(["--profile", args.profile])
    return command


def bundle_command(args: argparse.Namespace, *parts: str, app_service_principal_client_id: str | None = None) -> list[str]:
    return [
        "databricks",
        "bundle",
        *parts,
        *bundle_vars(args, app_service_principal_client_id=app_service_principal_client_id),
        *(["--profile", args.profile] if args.profile else []),
    ]


def maybe_install_node(args: argparse.Namespace) -> None:
    if args.skip_npm_install:
        return
    if (ROOT / "node_modules").exists():
        return
    run(["npm", "install"])


def databricks_profile_args(args: argparse.Namespace) -> list[str]:
    return ["--profile", args.profile] if args.profile else []


def wait_for_lakebase_production_branch(args: argparse.Namespace) -> None:
    branch_name = f"projects/{args.lakebase_project_id}/branches/production"
    command = ["databricks", "postgres", "get-branch", branch_name, *databricks_profile_args(args), "--output", "json"]
    for attempt in range(args.lakebase_wait_attempts):
        result = run_capture(command)
        if result.returncode == 0:
            print(f"Lakebase production branch is ready after {attempt + 1} checks.", flush=True)
            return
        print(f"lakebase branch attempt={attempt + 1} not ready: {result.stderr.strip()}", flush=True)
        time.sleep(args.lakebase_wait_seconds)
    raise TimeoutError(f"Lakebase branch {branch_name} did not become ready")


def lakebase_project_is_listed(args: argparse.Namespace) -> bool:
    project_name = f"projects/{args.lakebase_project_id}"
    result = run_capture(["databricks", "postgres", "list-projects", *databricks_profile_args(args), "--output", "json"], check=True)
    projects = json.loads(result.stdout)
    return any(project.get("name") == project_name for project in projects)


def ensure_lakebase_project(args: argparse.Namespace) -> None:
    project_name = f"projects/{args.lakebase_project_id}"
    if lakebase_project_is_listed(args):
        print(f"Lakebase project {project_name} already exists.", flush=True)
        wait_for_lakebase_production_branch(args)
        return

    project_request = {
        "spec": {
            "display_name": "Logistics Picking Demo Lakebase",
            "pg_version": 17,
            "history_retention_duration": "172800s",
            "default_endpoint_settings": {
                "autoscaling_limit_min_cu": 0.5,
                "autoscaling_limit_max_cu": 1.0,
                "suspend_timeout_duration": "300s",
            },
        },
    }
    result = run(
        [
            "databricks",
            "postgres",
            "create-project",
            args.lakebase_project_id,
            "--json",
            json.dumps(project_request),
            "--timeout",
            args.lakebase_create_timeout,
            *databricks_profile_args(args),
        ],
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Unable to create Lakebase project {project_name}. If it was just deleted, "
            "Databricks may still be holding the project ID; re-run with a new "
            "--lakebase-project-id suffix or wait for deletion propagation."
        )
    wait_for_lakebase_production_branch(args)


def get_app_service_principal(args: argparse.Namespace) -> str:
    client = workspace_client(args.profile)
    app = as_dict(client.apps.get(args.app_name))
    client_id = find_service_principal_client_id(app)
    if not client_id:
        raise RuntimeError(f"Unable to discover service principal for app {args.app_name}")
    print(json.dumps({"app_name": args.app_name, "app_service_principal_client_id": client_id}, indent=2), flush=True)
    return client_id


def grant_lakebase_can_manage(args: argparse.Namespace, app_client_id: str) -> None:
    if not args.approve_lakebase_can_manage:
        raise SystemExit(
            "Refusing to continue without Lakebase CAN_MANAGE approval. "
            "Re-run with --approve-lakebase-can-manage after customer/workspace-owner approval."
        )
    client = workspace_client(args.profile)
    grant_permission(client, "database-projects", args.lakebase_project_id, app_client_id, "CAN_MANAGE")
    print(f"Granted CAN_MANAGE on Lakebase project {args.lakebase_project_id} to {app_client_id}.", flush=True)


def bootstrap_endpoint(args: argparse.Namespace, app_client_id: str) -> None:
    client = workspace_client(args.profile)
    model_name = f"{args.catalog}.{args.schema}.route_optimizer"
    model_version = args.model_version
    if model_version == "latest":
        model_version = latest_model_version(client, model_name)
    endpoint = create_or_update_endpoint(
        client,
        endpoint_name=args.endpoint_name,
        model_name=model_name,
        model_version=model_version,
    )
    endpoint_id = endpoint.get("id") or endpoint.get("endpoint_id")
    if endpoint_id:
        grant_permission(client, "serving-endpoints", endpoint_id, app_client_id, "CAN_QUERY")
    print(
        json.dumps(
            {
                "endpoint_name": args.endpoint_name,
                "model_name": model_name,
                "model_version": model_version,
                "app_can_query_granted": bool(endpoint_id),
            },
            indent=2,
        ),
        flush=True,
    )


def wait_for_endpoint(args: argparse.Namespace) -> None:
    client = workspace_client(args.profile)
    for attempt in range(args.endpoint_wait_attempts):
        endpoint = client.api_client.do("GET", f"/api/2.0/serving-endpoints/{args.endpoint_name}")
        state = endpoint.get("state", {})
        ready = state.get("ready")
        update = state.get("config_update")
        print(f"endpoint attempt={attempt + 1} ready={ready} config_update={update}", flush=True)
        if ready == "READY" and update in (None, "NOT_UPDATING"):
            return
        if update == "UPDATE_FAILED":
            served_entities = endpoint.get("pending_config", {}).get("served_entities", [])
            messages = [
                entity.get("state", {}).get("deployment_state_message")
                for entity in served_entities
                if entity.get("state", {}).get("deployment_state_message")
            ]
            detail = "; ".join(messages) or json.dumps(endpoint.get("state", {}))
            raise RuntimeError(f"Serving endpoint {args.endpoint_name} update failed: {detail}")
        time.sleep(args.endpoint_wait_seconds)
    raise TimeoutError(f"Serving endpoint {args.endpoint_name} did not become READY")


def smoke(args: argparse.Namespace) -> None:
    if args.skip_smoke:
        return
    command = [
        sys.executable,
        "scripts/smoke_databricks_app.py",
        "--app-name",
        args.app_name,
    ]
    if args.profile:
        command.extend(["--profile", args.profile])
    run(command)


def main() -> int:
    parser = argparse.ArgumentParser(description="Build, deploy, bootstrap, and smoke test the Databricks demo.")
    parser.add_argument("--profile", default="DEFAULT", help="Databricks CLI profile.")
    parser.add_argument("--catalog", required=True, help="Unity Catalog catalog for demo tables and model.")
    parser.add_argument("--schema", default="logistics_staffing_orderpicking", help="Unity Catalog schema.")
    parser.add_argument("--lakebase-project-id", default="logistics-picking-demo-db-dev", help="Lakebase project ID.")
    parser.add_argument("--warehouse-name", default="logistics-picking-demo-wh-dev", help="SQL warehouse name.")
    parser.add_argument("--app-name", default="logistics-picking-demo-dev", help="Databricks App name.")
    parser.add_argument("--setup-job-name", default="logistics-picking-demo-setup-dev", help="Setup job name.")
    parser.add_argument("--route-optimizer-model-job-name", default="logistics-route-optimizer-model-dev", help="Model registration job name.")
    parser.add_argument("--endpoint-name", default="logistics-route-optimizer-dev", help="Serving endpoint name.")
    parser.add_argument("--model-version", default="latest", help="Model version to serve, or latest.")
    parser.add_argument("--approve-lakebase-can-manage", action="store_true", help="Approve granting the app SP CAN_MANAGE on the Lakebase project.")
    parser.add_argument("--skip-npm-install", action="store_true", help="Do not run npm install when node_modules is missing.")
    parser.add_argument("--skip-smoke", action="store_true", help="Skip deployed API smoke test.")
    parser.add_argument("--endpoint-wait-attempts", type=int, default=60, help="Serving endpoint readiness attempts.")
    parser.add_argument("--endpoint-wait-seconds", type=int, default=20, help="Seconds between serving endpoint readiness checks.")
    parser.add_argument("--lakebase-create-timeout", default="20m", help="Maximum time to wait for Lakebase project creation.")
    parser.add_argument("--lakebase-wait-attempts", type=int, default=60, help="Lakebase production branch readiness attempts.")
    parser.add_argument("--lakebase-wait-seconds", type=int, default=10, help="Seconds between Lakebase readiness checks.")
    args = parser.parse_args()

    maybe_install_node(args)
    run(["npm", "run", "build"])
    ensure_lakebase_project(args)
    run(bundle_command(args, "validate", "--strict"))
    run(bundle_command(args, "deploy"))
    run(bundle_command(args, "run", "logistics_picking_demo"))

    app_client_id = get_app_service_principal(args)
    grant_lakebase_can_manage(args, app_client_id)

    run(bundle_command(args, "run", "logistics_demo_setup"))
    run(bundle_command(args, "run", "logistics_route_optimizer_model"))
    bootstrap_endpoint(args, app_client_id)
    wait_for_endpoint(args)
    run(bundle_command(args, "run", "logistics_picking_demo"))
    smoke(args)
    print("Easy-button deployment complete.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
