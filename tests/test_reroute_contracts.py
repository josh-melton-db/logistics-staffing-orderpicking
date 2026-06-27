from __future__ import annotations

import json
import unittest

from backend.services.reroute_contracts import RerouteRequest
from backend.services.route_context_builder import RouteContextBuilder
from backend.services.route_optimizer import optimize_open_route


POINTS = {
    0: {"zone_id": 0, "label": "Staging", "x": 0.0, "y": 0.0, "stop_seq": 0},
    1: {"zone_id": 1, "label": "A-01", "x": 10.0, "y": 0.0, "stop_seq": 1},
    2: {"zone_id": 2, "label": "A-02", "x": 20.0, "y": 0.0, "stop_seq": 2},
    3: {"zone_id": 3, "label": "A-03", "x": 30.0, "y": 0.0, "stop_seq": 3},
    9: {"zone_id": 9, "label": "Pack", "x": 40.0, "y": 0.0, "stop_seq": 4},
}


class RerouteContractTests(unittest.TestCase):
    def test_legacy_json_serving_record_normalizes_to_reroute_request(self) -> None:
        request = RerouteRequest.from_record(
            {
                "route_id": "route-1",
                "order_id": "order-1",
                "points_json": json.dumps(list(POINTS.values())),
                "zone_ids_json": json.dumps([1, 2]),
                "new_zone_ids": [3],
                "completed_zone_ids": [0],
                "start_zone": 0,
                "end_zone": 9,
            }
        )

        self.assertEqual(request.visit_zone_ids, [1, 2, 3])
        self.assertEqual(request.completed_zone_ids, [0])
        self.assertEqual(set(request.points_by_zone), set(POINTS))

    def test_context_builder_compacts_route_suffix_and_new_zones(self) -> None:
        builder = RouteContextBuilder(max_candidates=4)
        context = builder.build_from_memory(
            scenario_id="rush-1",
            route_id="rush-route-1",
            order_id="rush-order-1",
            picker_id="P-101",
            points_by_zone=POINTS,
            new_zone_ids=[3],
            active_item={"current_stop_seq": 1},
            active_route={"optimized_seconds": 100, "points": list(POINTS.values())},
        )

        self.assertEqual(context.request.start_zone, 1)
        self.assertEqual(context.request.completed_zone_ids, [0, 1])
        self.assertEqual(context.request.remaining_zone_ids, [2, 3])
        self.assertEqual(context.request.new_zone_ids, [3])
        self.assertLessEqual(context.candidate_count, 4)
        self.assertEqual(len(context.request.cost_matrix or []), context.candidate_count)

    def test_optimizer_solves_suffix_from_current_zone(self) -> None:
        route = optimize_open_route(POINTS, [2, 3], start_zone=1, end_zone=9)

        self.assertEqual(route[0]["zone_id"], 1)
        self.assertEqual(route[-1]["zone_id"], 9)
        self.assertEqual({point["zone_id"] for point in route[1:-1]}, {2, 3})


if __name__ == "__main__":
    unittest.main()
