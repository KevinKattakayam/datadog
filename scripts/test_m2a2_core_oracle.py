import base64
import hashlib
import json
import unittest

import m2a2_core_oracle as oracle
import test_m2a2_core_c4 as c4_fixture
from test_m2a2_core_manifest import CoreManifestTests, registration


class CoreOracleMembershipTests(unittest.TestCase):
    def setUp(self):
        self.fixture = c4_fixture.C4MembershipTests()
        self.fixture.setUp()

    def tearDown(self):
        self.fixture.tearDown()

    def test_broker_empty_tags_may_be_omitted_but_nonempty_tags_must_match(self):
        manifest = self.fixture.manifest
        rows = [dict(row) for row in self.fixture.broker]
        event = json.loads(base64.b64decode(rows[0]["payload_base64"]))
        expected = {row["event_id"]: row for row in manifest["records"]}
        source = expected[event["event_id"]]
        submitted = json.loads(source["body"])
        submitted["tags"] = {}
        rows[0]["payload_base64"] = base64.b64encode(
            json.dumps({key: value for key, value in event.items() if key != "tags"}).encode()
        ).decode()
        with self.assertRaisesRegex(oracle.CoreOracleError, "broker_payload_or_tenant_differs"):
            oracle._broker(manifest, expected, rows, c4_fixture.TASK + ".raw", c4_fixture.GEN)

        source["body"] = json.dumps(submitted)
        source["semantic_hash"] = c4_fixture.manifests.semantic_hash(submitted, source["tenant"])
        event["payload_hash"] = source["semantic_hash"]
        del event["tags"]
        rows[0]["payload_base64"] = base64.b64encode(json.dumps(event).encode()).decode()
        broker, _ = oracle._broker(manifest, expected, rows, c4_fixture.TASK + ".raw", c4_fixture.GEN)
        self.assertEqual(set(broker), set(expected))
        event["tags"] = None
        rows[0]["payload_base64"] = base64.b64encode(json.dumps(event).encode()).decode()
        with self.assertRaisesRegex(oracle.CoreOracleError, "broker_payload_or_tenant_differs"):
            oracle._broker(manifest, expected, rows, c4_fixture.TASK + ".raw", c4_fixture.GEN)

    def test_durable_projection_joins_coordinates_without_requiring_wire_fields(self):
        topic = c4_fixture.TASK + ".raw"
        generation = c4_fixture.GEN
        row = {"tenant_id": "tenant-a", "source_topic": topic, "source_generation": generation,
               "generation_known": 1, "source_partition": 0, "source_offset": 3}
        expected = {"observed-id": {"tenant": "tenant-a"}}
        by_offset = {3: "observed-id"}
        self.assertEqual(oracle._durable_source_ids([row], expected, by_offset, topic, generation),
                         {"observed-id"})
        with self.assertRaisesRegex(oracle.CoreOracleError, "missing_or_duplicate"):
            oracle._durable_source_ids([row, row], expected, by_offset, topic, generation)
        with self.assertRaisesRegex(oracle.CoreOracleError, "coordinate_or_tenant_mismatch"):
            oracle._durable_source_ids([dict(row, tenant_id="tenant-other")], expected,
                                       by_offset, topic, generation)

    def test_exact_sender_acknowledgements_join_to_authenticated_broker_membership(self):
        manifest = self.fixture.manifest
        manifest["_retained_sha256"] = "d" * 64
        report = {"status": "SCHEDULE_COMPLETE", "registered_count": 1024,
                  "attempted_offers": 1024, "completed_requests": 1024, "acknowledged_offers": 1024,
                  "manifest_sha256": "d" * 64,
                  "registration_sha256": manifest["registration_sha256"], "receipts": []}
        body = base64.b64encode(b'{"accepted":1,"errors":[]}').decode()
        for row in manifest["records"]:
            scheduled = 1000 + row["scheduled_offset_ns"] / 1e9
            started = scheduled + 0.001
            report["receipts"].append({"event_id": row["event_id"], "payload_sha256": row["payload_sha256"],
                "tenant": row["tenant"], "acknowledgement": "acknowledged", "http_status": 202,
                "response_complete": True, "response_body_base64": body, "index": row["index"],
                "scheduled_monotonic": scheduled, "offered_monotonic": scheduled,
                "request_started_monotonic": started, "completed_monotonic": started + 0.01,
                "lateness_seconds": 0.0, "request_duration_seconds": 0.01})
        expected, offers = oracle._acknowledgements(manifest, report)
        broker, offsets = oracle._broker(manifest, expected, self.fixture.broker,
                                           c4_fixture.TASK + ".raw", c4_fixture.GEN)
        self.assertEqual(len(offers), 1024)
        self.assertEqual(set(broker), set(expected))
        self.assertEqual(len(offsets), 1024)

    def test_missing_ack_cross_tenant_payload_mutation_and_duplicate_offset_fail(self):
        manifest = self.fixture.manifest
        manifest["_retained_sha256"] = "d" * 64
        report = {"status": "SCHEDULE_COMPLETE", "registered_count": 1024,
                  "attempted_offers": 1024, "completed_requests": 1024, "acknowledged_offers": 1024,
                  "manifest_sha256": "d" * 64,
                  "registration_sha256": manifest["registration_sha256"], "receipts": []}
        body = base64.b64encode(b'{"accepted":1,"errors":[]}').decode()
        for row in manifest["records"]:
            scheduled = 1000 + row["scheduled_offset_ns"] / 1e9
            started = scheduled + 0.001
            report["receipts"].append({"event_id": row["event_id"], "payload_sha256": row["payload_sha256"],
                "tenant": row["tenant"], "acknowledgement": "acknowledged", "http_status": 202,
                "response_complete": True, "response_body_base64": body, "index": row["index"],
                "scheduled_monotonic": scheduled, "offered_monotonic": scheduled,
                "request_started_monotonic": started, "completed_monotonic": started + 0.01,
                "lateness_seconds": 0.0, "request_duration_seconds": 0.01})
        report["receipts"].pop()
        with self.assertRaises(oracle.CoreOracleError):
            oracle._acknowledgements(manifest, report)
        expected = {row["event_id"]: row for row in manifest["records"]}
        rows = [dict(row) for row in self.fixture.broker]
        rows[0] = json.loads(json.dumps(rows[0]))
        event = json.loads(base64.b64decode(rows[0]["payload_base64"]))
        event["tenant_id"] = "tenant-other"
        rows[0]["payload_base64"] = base64.b64encode(json.dumps(event).encode()).decode()
        with self.assertRaises(oracle.CoreOracleError):
            oracle._broker(manifest, expected, rows, c4_fixture.TASK + ".raw", c4_fixture.GEN)
        rows = [dict(row) for row in self.fixture.broker]
        rows[1]["offset"] = rows[0]["offset"]
        with self.assertRaises(oracle.CoreOracleError):
            oracle._broker(manifest, expected, rows, c4_fixture.TASK + ".raw", c4_fixture.GEN)

    def test_scenario_pair_evaluators_measure_bytes_and_actual_detector_state(self):
        fixture = CoreManifestTests(); fixture.setUp()
        try:
            c2a_left_reg = registration("c2a", "size-0", {"tag_count": 0, "tag_value_bytes": 0,
                "fixed_detector_keys": 1, "metric_name": "m2a2.core.scalar", "host": "core",
                "unit": "count", "value": 1})
            c2a_right_reg = registration("c2a", "size-8x128", {"tag_count": 8, "tag_value_bytes": 128,
                "fixed_detector_keys": 1, "metric_name": "m2a2.core.scalar", "host": "core",
                "unit": "count", "value": 1})
            left = fixture.generate("c2a", "size-0", c2a_left_reg)
            right = fixture.generate("c2a", "size-8x128", c2a_right_reg)
            digest = lambda x: hashlib.sha256((json.dumps(x, sort_keys=True, separators=(",", ":")) + "\n").encode()).hexdigest()
            base = {"status": "SOURCE_CORRECTNESS_PASS", "scenario": "c2a",
                    "source_membership_sha256": "ids", "schedule_sha256": "schedule"}
            c2a = oracle.compare_c2a_pair(left, right, fixture.registration_paths[("c2a", "size-0")],
                fixture.registration_paths[("c2a", "size-8x128")],
                {**base, "condition": "size-0", "manifest_sha256": digest(left), "broker_serialized_payload_bytes": 1024},
                {**base, "condition": "size-8x128", "manifest_sha256": digest(right), "broker_serialized_payload_bytes": 2048})
            self.assertEqual(c2a["status"], "C2A_SIZE_CONTRAST_PASS")
            left_reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.key", "host": "core",
                "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
            right_reg = registration("c2b", "keys-1024", {"distinct_detector_keys": 1024,
                "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.key", "host": "core",
                "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
            left_b = fixture.generate("c2b", "keys-256", left_reg)
            right_b = fixture.generate("c2b", "keys-1024", right_reg)
            reports = [{**base, "scenario": "c2b", "status": "SOURCE_CORRECTNESS_PASS", "condition": name,
                        "manifest_sha256": digest(manifest), "broker_serialized_payload_bytes": 123456}
                       for name, manifest in (("keys-256", left_b), ("keys-1024", right_b))]
            states = [{"status": "C2B_DETECTOR_STATE_PASS", "expected_keys": n,
                       "tracked_keys": n, "configured_capacity": 100000, "evictions": 0}
                      for n in (256, 1024)]
            c2b = oracle.compare_c2b_pair(left_b, right_b, fixture.registration_paths[("c2b", "keys-256")],
                fixture.registration_paths[("c2b", "keys-1024")], reports[0], reports[1], states[0], states[1])
            self.assertEqual(c2b["status"], "C2B_CARDINALITY_CONTRAST_PASS")
        finally:
            fixture.tearDown()
if __name__ == "__main__":
    unittest.main()
