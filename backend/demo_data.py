from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any


BASE_DATE = datetime(2026, 5, 25, tzinfo=timezone.utc)


def network_overview() -> dict[str, Any]:
    dcs = [
        {
            "dc_id": "DE-CEN",
            "name": "Rhine Valley DC",
            "city": "Rhine Valley",
            "country": "Germany",
            "layout_id": "layout-central-eu",
            "weekly_lines": 482_000,
            "labor_gap": 18,
            "sla_risk": 0.17,
            "story": "Automotive JIT and high-tech fulfillment spike on Thursday AM.",
        },
        {
            "dc_id": "NL-TIL",
            "name": "Tilburg DC",
            "city": "Tilburg",
            "country": "Netherlands",
            "layout_id": "layout-tilburg",
            "weekly_lines": 336_000,
            "labor_gap": 7,
            "sla_risk": 0.08,
            "story": "Fashion and e-commerce cross-border wave remains stable.",
        },
        {
            "dc_id": "CZ-PRG",
            "name": "Prague DC",
            "city": "Prague",
            "country": "Czech Republic",
            "layout_id": "layout-prague",
            "weekly_lines": 291_000,
            "labor_gap": 11,
            "sla_risk": 0.12,
            "story": "Eastern EU industrial replenishment creates weekend backlog risk.",
        },
        {
            "dc_id": "AT-VIE",
            "name": "Vienna DC",
            "city": "Vienna",
            "country": "Austria",
            "layout_id": "layout-vienna",
            "weekly_lines": 184_000,
            "labor_gap": 4,
            "sla_risk": 0.05,
            "story": "Healthcare and regulated goods run close to plan.",
        },
        {
            "dc_id": "UK-MID",
            "name": "Midlands DC",
            "city": "Leicester",
            "country": "United Kingdom",
            "layout_id": "layout-midlands",
            "weekly_lines": 248_000,
            "labor_gap": 9,
            "sla_risk": 0.10,
            "story": "UK e-commerce returns wave increases pack-station load.",
        },
    ]
    return {
        "generated_at": BASE_DATE.isoformat(),
        "primary_dc_id": "DE-CEN",
        "dcs": dcs,
        "summary": {
            "weekly_lines": sum(dc["weekly_lines"] for dc in dcs),
            "labor_gap": sum(dc["labor_gap"] for dc in dcs),
            "high_risk_sites": sum(1 for dc in dcs if dc["sla_risk"] >= 0.1),
        },
    }


def forecast_overview() -> dict[str, Any]:
    overview = network_overview()
    cards = []
    for dc in overview["dcs"]:
        forecast_payload = forecast(dc["dc_id"])
        cards.append(
            {
                **{key: value for key, value in dc.items() if key != "story"},
                "forecast": [
                    {
                        **point,
                        "baseline_capacity_lines": int(point["baseline_lines"]),
                        "capacity_lines": int(point["baseline_lines"]),
                    }
                    for point in forecast_payload["points"]
                ],
                "peak_shift": max(forecast_payload["points"], key=lambda point: point["forecast_lines"]),
                "staffing": {
                    "assigned_workers": max(30, round(dc["weekly_lines"] / 5200)),
                    "required_workers": max(32, round(dc["weekly_lines"] / 4800)),
                    "coverage_pct": 1.0,
                    "shortage_workers": 0,
                },
            }
        )
    return {**overview, "dcs": cards}


def forecast(dc_id: str = "DE-CEN") -> dict[str, Any]:
    shifts = ["AM", "PM", "Night"]
    days = [BASE_DATE + timedelta(days=i) for i in range(7)]
    points: list[dict[str, Any]] = []
    requirements: list[dict[str, Any]] = []
    for day_index, day in enumerate(days):
        for shift_index, shift in enumerate(shifts):
            base = 18_000 + day_index * 650 + shift_index * 1_800
            spike = 12_500 if dc_id == "DE-CEN" and day_index == 3 and shift == "AM" else 0
            forecast_lines = base + spike
            baseline_lines = base - 1_200
            points.append(
                {
                    "date": day.date().isoformat(),
                    "shift": shift,
                    "forecast_lines": forecast_lines,
                    "baseline_lines": baseline_lines,
                    "sla_risk_lines": max(forecast_lines - baseline_lines - 2_000, 0),
                }
            )
            requirements.extend(
                [
                    {
                        "date": day.date().isoformat(),
                        "shift": shift,
                        "role": "Picker",
                        "baseline_required_workers": max(round(baseline_lines / 1_850), 4),
                        "required_workers": max(round(forecast_lines / 1_850), 4),
                    },
                    {
                        "date": day.date().isoformat(),
                        "shift": shift,
                        "role": "Packer",
                        "baseline_required_workers": max(round(baseline_lines / 2_850), 3),
                        "required_workers": max(round(forecast_lines / 2_850), 3),
                    },
                    {
                        "date": day.date().isoformat(),
                        "shift": shift,
                        "role": "Forklift",
                        "baseline_required_workers": max(round(baseline_lines / 10_500), 1),
                        "required_workers": max(round(forecast_lines / 10_500), 1),
                    },
                ]
            )
    return {
        "dc_id": dc_id,
        "run_id": "forecast-2026w22",
        "notebook_path": "notebooks/01_forecast_outbound_demand.py",
        "last_run_at": BASE_DATE.isoformat(),
        "breadcrumb": "Scale this to DC x customer x SKU family x shift with databricks-industry-solutions/many-model-forecasting.",
        "points": points,
        "requirements": requirements,
    }


def staffing(dc_id: str = "DE-CEN") -> dict[str, Any]:
    forecast_payload = forecast(dc_id)
    requirements = [
        {
            **req,
            "requirement_id": f"{req['date']}|{req['shift']}|{req['role']}",
            "forecast_lines": next(
                point["forecast_lines"]
                for point in forecast_payload["points"]
                if point["date"] == req["date"] and point["shift"] == req["shift"]
            ),
            "required_certification": "can_lift_20kg" if req["role"] == "Picker" else "forklift" if req["role"] == "Forklift" else None,
        }
        for req in forecast_payload["requirements"]
    ]
    assignments = []
    workers = []
    names = ["Anna Keller", "Lukas Weber", "Sofia Novak", "Milan Horak", "Emilia Fischer", "Tom Schneider", "Nina Bauer", "Jakub Novak"]
    for req in requirements:
        for idx in range(int(req["required_workers"])):
            worker_idx = len(workers) + 1
            certs = ["can_lift_20kg"] if req["role"] == "Picker" else ["forklift", "can_lift_20kg"] if req["role"] == "Forklift" else ["general_ops"]
            worker = {
                "worker_id": f"W-{worker_idx:04d}",
                "worker_name": f"{names[worker_idx % len(names)]} {worker_idx:03d}",
                "role": req["role"],
                "base_rate_eur": 17.5 + (worker_idx % 7) * 0.9,
                "max_shifts_per_week": 5,
                "certifications": certs,
            }
            workers.append(worker)
            assignments.append(
                {
                    "worker_id": worker["worker_id"],
                    "worker_name": worker["worker_name"],
                    "date": req["date"],
                    "shift": req["shift"],
                    "role": req["role"],
                    "certifications": certs,
                    "cost_eur": round(worker["base_rate_eur"] * 8, 2),
                    "requirement_id": req["requirement_id"],
                }
            )
    coverage = [
        {
            "requirement_id": req["requirement_id"],
            "date": req["date"],
            "shift": req["shift"],
            "role": req["role"],
            "baseline_required_workers": req.get("baseline_required_workers", req["required_workers"]),
            "required_workers": req["required_workers"],
            "assigned_workers": req["required_workers"],
            "shortage_workers": 0,
            "coverage_pct": 1.0,
        }
        for req in requirements
    ]
    assigned_edges = [
        {"requirement_id": assignment["requirement_id"], "worker_id": assignment["worker_id"], "status": "assigned"}
        for assignment in assignments
    ]
    eligible_edges = [
        {"requirement_id": req["requirement_id"], "worker_id": worker["worker_id"], "status": "eligible"}
        for req in requirements[:18]
        for worker in workers
        if worker["role"] == req["role"]
    ]
    return {
        "dc_id": dc_id,
        "run_id": "staffing-2026w22-basic",
        "notebook_path": "notebooks/03_solve_staffing_plan.py",
        "last_run_at": (BASE_DATE + timedelta(minutes=14)).isoformat(),
        "summary": {
            "coverage_pct": 1.0,
            "assigned_workers": len(assignments),
            "shortage_workers": 0,
            "weekly_cost_eur": 86_420,
            "baseline_cost_eur": 94_760,
            "certification_fit": 1.0,
        },
        "requirements": requirements,
        "assignments": assignments,
        "coverage": coverage,
        "workers": workers,
        "graph_edges": [*assigned_edges, *eligible_edges],
    }


LAYOUT_CATALOG = {
    "layout-central-eu": {"name": "Rhine Valley warehouse", "jitter": 0},
    "layout-tilburg": {"name": "Tilburg e-commerce crossdock", "jitter": 8},
    "layout-prague": {"name": "Prague industrial fulfillment", "jitter": -6},
    "layout-vienna": {"name": "Vienna regulated goods", "jitter": 5},
    "layout-midlands": {"name": "Midlands returns and fulfillment", "jitter": -4},
}


def layout(layout_id: str = "layout-central-eu") -> dict[str, Any]:
    spec = LAYOUT_CATALOG.get(layout_id, LAYOUT_CATALOG["layout-central-eu"])
    jitter = spec["jitter"]
    aisle_names = ["A", "B", "C", "D", "E"]
    zones = [
        {
            "id": aisle_idx * 7 + slot,
            "label": f"{aisle}-{slot:02d}",
            "x": 135 + (slot - 1) * 92 + jitter * (((aisle_idx * 7 + slot - 1) % 3) - 1),
            "y": 80 + aisle_idx * 96 + jitter * (((aisle_idx * 7 + slot - 1) % 2) - 1),
            "w": 68,
            "h": 38,
        }
        for aisle_idx, aisle in enumerate(aisle_names)
        for slot in range(1, 8)
    ]
    zones.append({"id": 36, "label": "Pack", "x": 820, "y": 272, "w": 96, "h": 58})
    horizontal_edges = [
        [aisle_idx * 7 + slot, aisle_idx * 7 + slot + 1]
        for aisle_idx in range(5)
        for slot in range(1, 7)
    ]
    vertical_edges = [
        [aisle_idx * 7 + slot, (aisle_idx + 1) * 7 + slot]
        for aisle_idx in range(4)
        for slot in range(1, 8)
        if slot in {1, 4, 7}
    ]
    return {
        "layout_id": layout_id,
        "name": spec["name"],
        "viewBox": [0, 0, 980, 610],
        "staging": {"id": 0, "label": "Staging", "x": 35, "y": 272, "w": 82, "h": 58},
        "pack": {"id": 36, "label": "Pack", "x": 820, "y": 272, "w": 96, "h": 58},
        "shelves": [
            {"x": 105, "y": 52 + idx * 96, "w": 695, "h": 18, "label": f"Aisle {aisle}"}
            for idx, aisle in enumerate(aisle_names)
        ],
        "zones": zones,
        "edges": [[0, 15], [0, 22], *horizontal_edges, *vertical_edges, [7, 36], [14, 36], [21, 36], [28, 36], [35, 36]],
    }


WAVE_CATALOG = {
    "wave-de-cen-thu-am": {"dc_id": "DE-CEN", "layout_id": "layout-central-eu"},
    "wave-nl-til": {"dc_id": "NL-TIL", "layout_id": "layout-tilburg"},
    "wave-cz-prg": {"dc_id": "CZ-PRG", "layout_id": "layout-prague"},
    "wave-at-vie": {"dc_id": "AT-VIE", "layout_id": "layout-vienna"},
    "wave-uk-mid": {"dc_id": "UK-MID", "layout_id": "layout-midlands"},
}


def wave_routes(wave_id: str = "wave-de-cen-thu-am") -> dict[str, Any]:
    spec = WAVE_CATALOG.get(wave_id, WAVE_CATALOG["wave-de-cen-thu-am"])
    l = layout(spec["layout_id"])
    by_id = {0: l["staging"], 36: l["pack"], **{zone["id"]: zone for zone in l["zones"]}}

    def point(zone_id: int) -> dict[str, Any]:
        zone = by_id[zone_id]
        return {"zone_id": zone_id, "x": zone["x"] + zone["w"] / 2, "y": zone["y"] + zone["h"] / 2, "label": zone["label"]}

    route_defs = [
        ("route-001", "ORD-000001", [0, 2, 4, 11, 18, 25, 33, 36], 12, 612),
        ("route-002", "ORD-000066", [0, 1, 8, 16, 23, 31, 35, 36], 14, 648),
        ("route-003", "ORD-000131", [0, 3, 10, 12, 20, 28, 34, 36], 11, 577),
        ("route-004", "ORD-000196", [0, 5, 7, 14, 21, 27, 32, 36], 13, 621),
        ("route-005", "ORD-000261", [0, 6, 13, 19, 22, 30, 35, 36], 10, 594),
        ("route-006", "ORD-000326", [0, 4, 9, 15, 24, 29, 34, 36], 12, 608),
    ]
    pickers = [
        {"picker_id": "P-101", "name": "Anna Keller", "color": "#2563eb"},
        {"picker_id": "P-104", "name": "Milan Horak", "color": "#16a34a"},
        {"picker_id": "P-108", "name": "Emilia Fischer", "color": "#d97706"},
    ]
    routes = []
    for idx, (route_id, order_id, zone_ids, pick_lines, seconds) in enumerate(route_defs):
        picker = pickers[idx % len(pickers)]
        routes.append(
            {
                "route_id": route_id,
                "order_id": order_id,
                "picker_id": picker["picker_id"],
                "picker_name": picker["name"],
                "color": picker["color"],
                "pick_lines": pick_lines,
                "optimized_seconds": seconds,
                "points": [
                    {**point(zone_id), "stop_seq": stop_seq, "travel_sec_cumulative": stop_seq * 55}
                    for stop_seq, zone_id in enumerate(zone_ids)
                ],
            }
        )
    return {
        "wave_id": wave_id,
        "dc_id": spec["dc_id"],
        "layout_id": spec["layout_id"],
        "summary": {
            "baseline_seconds": 3400,
            "optimized_seconds": sum(route["optimized_seconds"] for route in routes),
            "savings_seconds": 760,
            "savings_pct": 0.224,
            "orders": len(routes),
            "pick_lines": sum(route["pick_lines"] for route in routes),
        },
        "routes": routes,
        "pickers": pickers,
    }
