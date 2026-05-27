#!/usr/bin/env python3
"""Bootstrap workspace-specific resources after the first app deployment.

The bundle intentionally avoids hard-coding the Databricks App service
principal and no longer creates the serving endpoint during the first deploy.
Run this after `databricks bundle deploy` / `bundle run logistics_picking_demo`.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Iterable
from typing import Any
from urllib.parse import quote

from databricks.sdk import WorkspaceClient


def as_dict(value: Any) -> Any:
    if hasattr(value, "as_dict"):
        return value.as_dict()
    if isinstance(value, dict):
        return {key: as_dict(item) for key, item in value.items()}
    if isinstance(value, list):
        return [as_dict(item) for item in value]
    if hasattr(value, "__dict__"):
        return {key: as_dict(item) for key, item in vars(value).items() if not key.startswith("_")}
    return value


def walk_values(value: Any) -> Iterable[tuple[str, Any]]:
    if isinstance(value, dict):
        for key, item in value.items():
            yield key, item
            yield from walk_values(item)
    elif isinstance(value, list):
        for item in value:
            yield from walk_values(item)


def find_service_principal_client_id(app_payload: dict[str, Any]) -> str | None:
    preferred_keys = {
        "service_principal_client_id",
        "service_principal_application_id",
        "app_service_principal_client_id",
        "client_id",
    }
    fallback: str | None = None
    for key, value in walk_values(app_payload):
        if not isinstance(value, str) or not value:
            continue
        normalized = key.lower()
        if normalized in preferred_keys and "service" in json.dumps(app_payload).lower():
            return value
        if "service_principal" in normalized and ("client" in normalized or "application" in normalized):
            return value
        if "service_principal" in normalized and fallback is None:
            fallback = value
    return fallback


def workspace_client(profile: str | None) -> WorkspaceClient:
    if profile:
        return WorkspaceClient(profile=profile)
    return WorkspaceClient()


def api_call(client: WorkspaceClient, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    kwargs: dict[str, Any] = {}
    if body is not None:
        kwargs["body"] = body
    return client.api_client.do(method, path, **kwargs)


def latest_model_version(client: WorkspaceClient, model_name: str) -> str:
    filter_string = quote(f"name='{model_name}'")
    response = api_call(client, "GET", f"/api/2.0/mlflow/unity-catalog/model-versions/search?filter={filter_string}")
    versions = response.get("model_versions", [])
    numeric_versions = [int(version["version"]) for version in versions if str(version.get("version", "")).isdigit()]
    if not numeric_versions:
        raise ValueError(f"No Unity Catalog model versions found for {model_name}. Run the model registration job first.")
    return str(max(numeric_versions))


def grant_permission(client: WorkspaceClient, resource_type: str, resource_id: str, client_id: str, level: str) -> None:
    body = {
        "access_control_list": [
            {
                "service_principal_name": client_id,
                "permission_level": level,
            }
        ]
    }
    api_call(client, "PATCH", f"/api/2.0/permissions/{resource_type}/{resource_id}", body)


def create_or_update_endpoint(
    client: WorkspaceClient,
    *,
    endpoint_name: str,
    model_name: str,
    model_version: str,
) -> dict[str, Any]:
    served_entity_name = f"route_optimizer_v{model_version}".replace(".", "_")
    config = {
        "served_entities": [
            {
                "name": served_entity_name,
                "entity_name": model_name,
                "entity_version": model_version,
                "workload_size": "Small",
                "scale_to_zero_enabled": True,
            }
        ],
        "traffic_config": {
            "routes": [
                {
                    "served_entity_name": served_entity_name,
                    "traffic_percentage": 100,
                }
            ]
        },
    }
    try:
        endpoint = api_call(client, "GET", f"/api/2.0/serving-endpoints/{endpoint_name}")
        api_call(client, "PUT", f"/api/2.0/serving-endpoints/{endpoint_name}/config", config)
        endpoint["updated_config"] = config
        return endpoint
    except Exception:
        return api_call(
            client,
            "POST",
            "/api/2.0/serving-endpoints",
            {
                "name": endpoint_name,
                "config": config,
            },
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Bootstrap the Databricks App template after first deploy.")
    parser.add_argument("--profile", help="Databricks CLI profile to use.")
    parser.add_argument("--app-name", required=True, help="Databricks App name, for example logistics-picking-demo-dev.")
    parser.add_argument("--catalog", required=True, help="Unity Catalog catalog containing the registered model.")
    parser.add_argument("--schema", default="logistics_staffing_orderpicking", help="Unity Catalog schema containing the registered model.")
    parser.add_argument("--lakebase-project-id", required=True, help="Lakebase project ID, without the projects/ prefix.")
    parser.add_argument("--endpoint-name", required=True, help="Model Serving endpoint name to create or update.")
    parser.add_argument("--model-version", default="latest", help="UC model version to serve, or latest.")
    parser.add_argument("--apply-lakebase-can-manage", action="store_true", help="Grant the app SP CAN_MANAGE on the Lakebase project.")
    parser.add_argument("--create-serving-endpoint", action="store_true", help="Create or update the route optimizer serving endpoint.")
    args = parser.parse_args()

    client = workspace_client(args.profile)
    app = as_dict(client.apps.get(args.app_name))
    client_id = find_service_principal_client_id(app)
    if not client_id:
        print("Unable to discover the app service principal client ID from the app payload.", file=sys.stderr)
        print(json.dumps(app, indent=2, sort_keys=True), file=sys.stderr)
        return 2

    model_name = f"{args.catalog}.{args.schema}.route_optimizer"
    model_version = latest_model_version(client, model_name) if args.model_version == "latest" else args.model_version

    print(json.dumps({"app_name": args.app_name, "app_service_principal_client_id": client_id}, indent=2))
    print()
    print("Use this value when running the setup job:")
    print(f"  --var app_service_principal_client_id={client_id}")

    if args.apply_lakebase_can_manage:
        try:
            grant_permission(client, "database-projects", args.lakebase_project_id, client_id, "CAN_MANAGE")
            print(f"Granted CAN_MANAGE on Lakebase project {args.lakebase_project_id} to {client_id}.")
        except Exception as exc:
            print(f"Lakebase CAN_MANAGE grant failed: {exc}", file=sys.stderr)
            print("Grant CAN_MANAGE to the app service principal manually before live branch demos.", file=sys.stderr)
            return 3
    else:
        print("Lakebase CAN_MANAGE not applied. Re-run with --apply-lakebase-can-manage after customer approval.")

    if args.create_serving_endpoint:
        endpoint = create_or_update_endpoint(
            client,
            endpoint_name=args.endpoint_name,
            model_name=model_name,
            model_version=model_version,
        )
        endpoint_id = endpoint.get("id") or endpoint.get("endpoint_id")
        if endpoint_id:
            grant_permission(client, "serving-endpoints", endpoint_id, client_id, "CAN_QUERY")
        print(
            json.dumps(
                {
                    "endpoint_name": args.endpoint_name,
                    "model_name": model_name,
                    "model_version": model_version,
                    "app_can_query_granted": bool(endpoint_id),
                },
                indent=2,
            )
        )
    else:
        print("Serving endpoint not created. Re-run with --create-serving-endpoint after model registration.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
