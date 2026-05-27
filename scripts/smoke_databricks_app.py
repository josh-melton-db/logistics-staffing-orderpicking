#!/usr/bin/env python3
"""Smoke test the deployed Databricks App API.

The script uses a Databricks OAuth/PAT bearer token when provided. It can read
`DATABRICKS_TOKEN`, accept `--token`, or ask the Databricks CLI for a profile
token via `databricks auth token`.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import contextmanager
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin
from urllib.request import Request, urlopen


def cli_token(profile: str | None) -> str | None:
    command = ["databricks", "auth", "token"]
    if profile:
        command.extend(["--profile", profile])
    command.extend(["--output", "json"])
    try:
        result = subprocess.run(command, check=True, capture_output=True, text=True)
    except (FileNotFoundError, subprocess.CalledProcessError):
        return None
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError:
        return None
    return payload.get("access_token") or payload.get("token")


def discover_app_url(app_name: str, profile: str | None) -> str:
    try:
        from databricks.sdk import WorkspaceClient
    except Exception as exc:  # pragma: no cover - only used outside local tests
        raise RuntimeError("--app-url is required when databricks-sdk is unavailable") from exc
    client = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    app = client.apps.get(app_name)
    payload = app.as_dict() if hasattr(app, "as_dict") else vars(app)
    for key in ("url", "app_url", "effective_app_url"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    status = payload.get("status") if isinstance(payload.get("status"), dict) else {}
    for key in ("url", "app_url", "effective_app_url"):
        value = status.get(key)
        if isinstance(value, str) and value:
            return value
    raise RuntimeError(f"Unable to discover app URL for {app_name}; pass --app-url explicitly.")


def request_json(base_url: str, path: str, *, token: str | None, method: str = "GET", body: dict[str, Any] | None = None) -> dict[str, Any]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = Request(urljoin(base_url.rstrip("/") + "/", path.lstrip("/")), data=data, headers=headers, method=method)
    try:
        with urlopen(request, timeout=60) as response:
            response_body = response.read().decode("utf-8")
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise AssertionError(f"{method} {path} returned {exc.code}: {detail}") from exc
    except URLError as exc:
        raise AssertionError(f"{method} {path} failed: {exc}") from exc
    if not response_body:
        return {}
    try:
        return json.loads(response_body)
    except json.JSONDecodeError as exc:
        raise AssertionError(f"{method} {path} returned non-JSON: {response_body[:200]}") from exc


def assert_has(payload: dict[str, Any], key: str, label: str) -> None:
    if key not in payload or payload[key] in (None, "", []):
        raise AssertionError(f"{label} response missing {key}: {payload}")


@contextmanager
def step(label: str):
    try:
        yield
    except Exception as exc:
        raise AssertionError(f"Smoke step failed: {label}: {exc}") from exc
    print(f"ok {label}")


def retry(label: str, fn: Callable[[], dict[str, Any]], *, attempts: int = 6, delay_seconds: float = 2.0) -> dict[str, Any]:
    last_error: Exception | None = None
    for _ in range(attempts):
        try:
            return fn()
        except Exception as exc:
            last_error = exc
            time.sleep(delay_seconds)
    raise AssertionError(f"{label} did not become ready after {attempts} attempts: {last_error}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Smoke test a deployed Databricks App API.")
    parser.add_argument("--app-url", help="Databricks App URL. If omitted, --app-name is used for discovery.")
    parser.add_argument("--app-name", help="Databricks App name for URL discovery.")
    parser.add_argument("--profile", help="Databricks CLI profile used for token and app discovery.")
    parser.add_argument("--token", help="Bearer token. Defaults to DATABRICKS_TOKEN or databricks auth token.")
    parser.add_argument("--dc-id", default="DE-CEN", help="Distribution center ID to test.")
    parser.add_argument("--wave-id", default="wave-de-cen-thu-am", help="Wave ID to test.")
    parser.add_argument("--layout-id", default="layout-central-eu", help="Layout ID to test.")
    args = parser.parse_args()

    if not args.app_url and not args.app_name:
        parser.error("Provide --app-url or --app-name")
    base_url = args.app_url or discover_app_url(args.app_name or "", args.profile)
    token = args.token or os.getenv("DATABRICKS_TOKEN") or cli_token(args.profile)

    print(f"Smoking {base_url}")
    session_id: str | None = None
    try:
        with step("health"):
            health = request_json(base_url, "/api/health", token=token)
            if health.get("ok") is not True:
                raise AssertionError(f"Health check did not return ok=true: {health}")

        with step("forecast overview"):
            forecast = request_json(base_url, "/api/forecast/overview", token=token)
            assert_has(forecast, "dcs", "forecast")

        with step("bootstrap payload"):
            bootstrap = request_json(base_url, "/api/bootstrap", token=token)
            assert_has(bootstrap, "forecast", "bootstrap")
            assert_has(bootstrap, "staffing_by_dc", "bootstrap")
            assert_has(bootstrap, "routes_by_wave", "bootstrap")
            route_candidates = [
                (wave_id, routes_payload)
                for wave_id, routes_payload in bootstrap["routes_by_wave"].items()
                if routes_payload.get("routes")
            ]
            if not route_candidates:
                raise AssertionError(f"bootstrap returned no routable waves: {bootstrap['routes_by_wave']}")
            if args.wave_id in bootstrap["routes_by_wave"]:
                wave_id, bootstrap_routes = args.wave_id, bootstrap["routes_by_wave"][args.wave_id]
            else:
                wave_id, bootstrap_routes = next(
                    (
                        (candidate_wave_id, routes_payload)
                        for candidate_wave_id, routes_payload in route_candidates
                        if routes_payload.get("dc_id") == args.dc_id
                    ),
                    route_candidates[0],
                )
            dc_id = bootstrap_routes["dc_id"]
            layout_id = bootstrap_routes.get("layout_id") or args.layout_id
            first_dc = next((dc for dc in forecast["dcs"] if dc.get("dc_id") == dc_id), forecast["dcs"][0])
            first_point = first_dc["forecast"][0]

        with step("per-DC forecast"):
            dc_forecast = request_json(base_url, f"/api/dcs/{dc_id}/forecast", token=token)
            assert_has(dc_forecast, "points", "DC forecast")
            assert_has(dc_forecast, "requirements", "DC forecast")

        with step("staffing plan"):
            staffing = request_json(base_url, f"/api/dcs/{dc_id}/staffing/latest", token=token)
            assert_has(staffing, "coverage", "staffing")
            assert_has(staffing, "assignments", "staffing")

        with step("wave discovery"):
            waves = request_json(base_url, f"/api/dcs/{dc_id}/waves", token=token)
            assert_has(waves, "waves", "waves")

        with step("planned routes"):
            routes = request_json(base_url, f"/api/waves/{wave_id}/routes", token=token)
            assert_has(routes, "routes", "routes")

        with step("warehouse layout"):
            layout = request_json(base_url, f"/api/layouts/{layout_id}", token=token)
            assert_has(layout, "zones", "layout")

        with step("session create"):
            session = request_json(
                base_url,
                "/api/sessions",
                token=token,
                method="POST",
                body={"wave_id": wave_id, "dc_id": dc_id, "start_simulator": True},
            )
            session_id = session["session_id"]

        with step("browser activity heartbeat"):
            request_json(base_url, f"/api/sessions/{session_id}/activity", token=token, method="POST")

        with step("live state"):
            def read_populated_live_state() -> dict[str, Any]:
                payload = request_json(base_url, f"/api/sessions/{session_id}/live-state", token=token)
                assert_has(payload, "session_id", "live-state")
                if not (payload.get("routes") or payload.get("queue") or payload.get("workers")):
                    raise AssertionError(f"live-state is empty: {payload}")
                return payload

            last_state = retry(
                "live-state",
                read_populated_live_state,
                attempts=12,
                delay_seconds=5,
            )
            assert_has(last_state, "session_id", "live-state")

        with step("rush order"):
            request_json(base_url, f"/api/sessions/{session_id}/rush-order", token=token, method="POST", body={"picker_ids": None})

        with step("shift approval"):
            request_json(
                base_url,
                f"/api/sessions/{session_id}/shift-approvals",
                token=token,
                method="POST",
                body={"dc_id": dc_id, "shift_date": first_point["date"], "shift_name": first_point["shift"]},
            )
            approvals = request_json(base_url, f"/api/sessions/{session_id}/shift-approvals", token=token)
            assert_has(approvals, "approvals", "shift approvals")
    finally:
        if session_id:
            with step("session cleanup"):
                request_json(base_url, f"/api/sessions/{session_id}", token=token, method="DELETE")

    print("Smoke test passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
