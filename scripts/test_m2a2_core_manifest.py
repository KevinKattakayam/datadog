import json
import hashlib
import contextlib
import io
import tempfile
import unittest
from pathlib import Path

import m2a2_core_manifest as core


PAIR_SHA = "a" * 64
REHEARSAL_SHA = "b" * 64


def registration(scenario, condition, parameters, *, apply_fault=None):
    population = 1024
    value = {"status": "registered", "approval_status": "approved",
             "approval_record_sha256": "d" * 64, "manifest_format": core.MANIFEST_FORMAT,
             "protocol_revision": "m2a2-test-prereg-v1",
             "scenario": scenario, "condition": condition, "seed": core.SEED,
             "population": population, "partitions": 1, "offered_rate_per_second": 40,
             "duration_seconds": 25.6, "schedule_lateness_ms": 250,
             "drain_timeout_seconds": {"c2a": 120, "c2b": 120, "c3": 180, "c4": 240}[scenario],
             "request_timeout_ms": parameters.get("request_timeout_ms", 2000),
             "tenant_scope": ["tenant-a"],
             "parameters": dict(parameters),
             "runtime_provenance": {key: "e" * 64 for key in core.RUNTIME_DIGESTS},
             "evidence_cap_bytes": 16 << 20,
             "max_record_bytes": 64 << 10, "max_source_bytes": 8 << 20,
             "pair_id": f"test:{scenario}",
             "pair_registration_sha256": PAIR_SHA}
    if scenario in ("c3", "c4"):
        value["rehearsal_sha256"] = REHEARSAL_SHA
    if scenario == "c3":
        value["parameters"]["apply_fault"] = apply_fault
    if scenario == "c4":
        value["parameters"]["apply_fault"] = apply_fault
    return value


class CoreManifestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.registration_paths = {}

    def tearDown(self):
        self.tmp.cleanup()

    def write_registration(self, value, name="registration.json"):
        path = self.root / name
        approval = {"status": "approved", "protocol_revision": value["protocol_revision"],
                    "scenario": value["scenario"], "condition": value["condition"],
                    "pair_registration_sha256": value["pair_registration_sha256"],
                    "registration_subject_sha256": core._approval_subject_sha(value)}
        approval_raw = (json.dumps(approval, sort_keys=True, separators=(",", ":")) + "\n").encode()
        value["approval_record_sha256"] = hashlib.sha256(approval_raw).hexdigest()
        path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
        path.with_suffix(path.suffix + ".approval.json").write_bytes(approval_raw)
        return path

    def generate(self, scenario, condition, value, run="Ab12Cd"):
        path = self.write_registration(value, f"{scenario}-{condition}.json")
        self.registration_paths[(scenario, condition)] = path
        return core.generate(scenario, condition, run, 1_800_000_000, path, "f" * 40)

    def test_c2a_size_strata_preserve_identity_tenant_schedule_and_fixed_detector_key(self):
        levels = [("size-0", 0, 0), ("size-8x128", 8, 128), ("size-20x256", 20, 256)]
        manifests = []
        for condition, count, size in levels:
            reg = registration("c2a", condition, {"tag_count": count,
                               "tag_value_bytes": size, "fixed_detector_keys": 1,
                               "metric_name": "m2a2.core.scalar", "host": "m2-core-host",
                               "unit": "count", "value": 1})
            manifests.append(self.generate("c2a", condition, reg))
            self.assertEqual(len({r["tenant"] for r in manifests[-1]["records"]}), 1)
            detector_keys = {
                (event["name"], event["host"], event["unit"],
                 json.dumps(event["tags"], sort_keys=True, separators=(",", ":")))
                for event in (json.loads(row["body"]) for row in manifests[-1]["records"])
            }
            self.assertEqual(len(detector_keys), 1)
        self.assertTrue(core.validate_matched(manifests[0], manifests[1], self.registration_paths[("c2a", "size-0")], self.registration_paths[("c2a", "size-8x128")]))
        self.assertTrue(core.validate_matched(manifests[1], manifests[2], self.registration_paths[("c2a", "size-8x128")], self.registration_paths[("c2a", "size-20x256")]))
        self.assertEqual(manifests[0]["records"][0]["event_id"], manifests[2]["records"][0]["event_id"])
        self.assertEqual(manifests[2]["records"][0]["bytes"] - manifests[0]["records"][0]["bytes"],
                         max(r["bytes"] for r in manifests[2]["records"]) -
                         max(r["bytes"] for r in manifests[0]["records"]))

    def test_c2a_rejects_wrong_registered_size_level(self):
        reg = registration("c2a", "size-8x128", {"tag_count": 20,
                           "tag_value_bytes": 256, "fixed_detector_keys": 1,
                           "metric_name": "m2a2.core.scalar", "host": "m2-core-host",
                           "unit": "count", "value": 1})
        with self.assertRaises(core.RegistrationError):
            self.generate("c2a", "size-8x128", reg)

    def test_c2a_record_cap_accepts_exact_limit_and_rejects_one_byte_over(self):
        params = {"tag_count": 20, "tag_value_bytes": 256, "fixed_detector_keys": 1,
                  "metric_name": "m2a2.core.scalar", "host": "m2-core-host",
                  "unit": "count", "value": 1}
        reg = registration("c2a", "size-20x256", params)
        manifest = self.generate("c2a", "size-20x256", reg)
        maximum = max(row["bytes"] for row in manifest["records"])
        at_limit = registration("c2a", "size-20x256", params)
        at_limit["max_record_bytes"] = maximum
        self.assertEqual(max(row["bytes"] for row in self.generate("c2a", "size-20x256", at_limit)["records"]), maximum)
        over = registration("c2a", "size-20x256", params)
        over["max_record_bytes"] = maximum - 1
        with self.assertRaises(core.RegistrationError):
            self.generate("c2a", "size-20x256", over)

    def test_c2b_cardinality_changes_only_series_key(self):
        base = {"fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}}
        left_reg = registration("c2b", "keys-256", dict(base, distinct_detector_keys=256))
        right_reg = registration("c2b", "keys-1024", dict(base, distinct_detector_keys=1024))
        left_reg["population"] = right_reg["population"] = 1024
        left_reg["duration_seconds"] = right_reg["duration_seconds"] = 25.6
        left = self.generate("c2b", "keys-256", left_reg)
        right = self.generate("c2b", "keys-1024", right_reg)
        self.assertTrue(core.validate_matched(left, right, self.registration_paths[("c2b", "keys-256")], self.registration_paths[("c2b", "keys-1024")]))
        self.assertEqual(len({json.loads(r["body"])["name"] for r in left["records"]}), 256)
        self.assertEqual(len({json.loads(r["body"])["name"] for r in right["records"]}), 1024)
        self.assertEqual(json.loads(right["records"][1]["body"])["name"], "m2a2.core.series.0001")

    def test_population_must_match_the_approved_schedule(self):
        params = {"distinct_detector_keys": 256, "fixed_payload_shape": True,
                  "metric_name_prefix": "m2a2.core.series", "host": "m2-core-host",
                  "unit": "count", "value": 1, "tags": {"shape": "fixed"}}
        reg = registration("c2b", "keys-256", params)
        reg["population"] = 16
        reg["duration_seconds"] = 25.6
        with self.assertRaises(core.RegistrationError):
            self.generate("c2b", "keys-256", reg)

    def test_unregistered_provisional_config_fails_closed(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        reg["status"] = "provisional"
        with self.assertRaises(core.RegistrationError):
            self.generate("c2b", "keys-256", reg)

    def test_missing_registration_approval_fails_closed(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        reg.pop("approval_status")
        with self.assertRaises(core.RegistrationError):
            self.generate("c2b", "keys-256", reg)

    def test_missing_or_mismatched_approval_record_fails_closed(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        path = self.write_registration(reg, "no-approval.json")
        path.with_suffix(path.suffix + ".approval.json").unlink()
        with self.assertRaises(core.RegistrationError):
            core.generate("c2b", "keys-256", "Ab12Cd", 1_800_000_000, path, "f" * 40)
        path = self.write_registration(reg, "wrong-approval.json")
        path.with_suffix(path.suffix + ".approval.json").write_text("{}\n")
        with self.assertRaises(core.RegistrationError):
            core.generate("c2b", "keys-256", "Ab12Cd", 1_800_000_000, path, "f" * 40)

    def test_nonintegral_offer_count_fails_closed(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        reg["duration_seconds"] = 25.7
        with self.assertRaises(core.RegistrationError):
            self.generate("c2b", "keys-256", reg)

    def test_stale_registration_digest_and_changed_tenant_binding_fail(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        manifest = self.generate("c2b", "keys-256", reg)
        path = self.registration_paths[("c2b", "keys-256")]
        changed = json.loads(path.read_text())
        changed["tenant_scope"] = ["tenant-b"]
        path.write_text(json.dumps(changed, sort_keys=True, separators=(",", ":")) + "\n")
        with self.assertRaises(ValueError):
            core.validate(manifest, path)

    def test_population_and_duration_are_bound_and_schedule_is_deterministic(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        one = self.generate("c2b", "keys-256", reg)
        two = self.generate("c2b", "keys-256", reg)
        path = self.registration_paths[("c2b", "keys-256")]
        self.assertEqual(core.validate(one, path), core.validate(two, path))
        self.assertEqual(one["records"][-1]["scheduled_offset_ns"], 25_575_000_000)
        reg["duration_seconds"] = 26
        with self.assertRaises(core.RegistrationError):
            self.generate("c2b", "keys-256", reg)

    def test_mutated_payload_digest_fails(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        manifest = self.generate("c2b", "keys-256", reg)
        manifest["records"][0]["body"] += " "
        with self.assertRaises(ValueError):
            core.validate(manifest, self.registration_paths[("c2b", "keys-256")])

    def test_unexpected_manifest_fields_and_fault_schedule_mutation_fail(self):
        reg = registration("c2a", "size-0", {"tag_count": 0, "tag_value_bytes": 0,
                           "fixed_detector_keys": 1, "metric_name": "m2a2.core.scalar",
                           "host": "m2-core-host", "unit": "count", "value": 1})
        manifest = self.generate("c2a", "size-0", reg)
        manifest["unregistered"] = True
        with self.assertRaises(ValueError):
            core.validate(manifest, self.registration_paths[("c2a", "size-0")])
        payload = [{"name": "m2a2.core.scalar", "host": "m2-core-host", "unit": "count",
                    "value": 1, "tags": {"shape": "registered"}}]
        params = {"outage_seconds": 10, "durable_source_count": 512,
                  "outstanding_membership_rule": "acknowledged-minus-durable-at-trigger-v1",
                  "frontier_sample_interval_ms": 500, "payload_templates": payload,
                  "payload_template_indices": [0] * 1024}
        c4 = self.generate("c4", "control", registration("c4", "control", params, apply_fault=False))
        c4["fault_schedule"] = {}
        with self.assertRaises(ValueError):
            core.validate(c4, self.registration_paths[("c4", "control")])

    def test_non_string_event_body_fails_closed(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        manifest = self.generate("c2b", "keys-256", reg)
        manifest["records"][0]["body"] = None
        with self.assertRaises(ValueError):
            core.validate(manifest, self.registration_paths[("c2b", "keys-256")])

    def test_c3_requires_registered_bounded_rehearsed_fault(self):
        payload = [{"name": "m2a2.core.scalar", "host": "m2-core-host", "unit": "count",
                    "value": 1, "tags": {"shape": "registered"}}]
        common = {"response_hold_ms": 2000, "clickhouse_timeout_ms": 30000,
                  "hold_after_request_count": 1, "payload_templates": payload,
                  "payload_template_indices": [0] * 1024}
        reg = registration("c3", "control", common, apply_fault=False)
        with self.assertRaises(core.RegistrationError):
            core.generate("c3", "control", "Ab12Cd", 1_800_000_000,
                          self.root / "absent.json", "f" * 40)
        control = self.generate("c3", "control", reg)
        treated_reg = registration("c3", "treatment", common, apply_fault=True)
        treatment = self.generate("c3", "treatment", treated_reg)
        self.assertTrue(core.validate_matched(control, treatment, self.registration_paths[("c3", "control")], self.registration_paths[("c3", "treatment")]))

    def test_c3_rejects_hold_at_or_above_timeout(self):
        common = {"response_hold_ms": 30000, "clickhouse_timeout_ms": 30000,
                  "hold_after_request_count": 1, "payload_templates": [{"name": "m2a2.core.scalar",
                  "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "x"}}],
                  "payload_template_indices": [0] * 1024}
        reg = registration("c3", "treatment", common, apply_fault=True)
        with self.assertRaises(core.RegistrationError):
            self.generate("c3", "treatment", reg)

    def test_c4_binds_frontier_outstanding_set_and_ten_second_outage(self):
        params = {"outage_seconds": 10, "durable_source_count": 512,
                  "outstanding_membership_rule": "acknowledged-minus-durable-at-trigger-v1",
                  "frontier_sample_interval_ms": 500,
                  "payload_templates": [{"name": "m2a2.core.scalar", "host": "m2-core-host",
                                         "unit": "count", "value": 1, "tags": {"shape": "registered"}}],
                  "payload_template_indices": [0] * 1024}
        control = self.generate("c4", "control", registration("c4", "control", params, apply_fault=False))
        treatment = self.generate("c4", "treatment", registration("c4", "treatment", params, apply_fault=True))
        self.assertTrue(core.validate_matched(control, treatment, self.registration_paths[("c4", "control")], self.registration_paths[("c4", "treatment")]))
        bad = dict(params, frontier_sample_interval_ms=2000)
        with self.assertRaises(core.RegistrationError):
            self.generate("c4", "treatment", registration("c4", "treatment", bad, apply_fault=True))

    def test_c4_rejects_non_ten_second_outage(self):
        params = {"outage_seconds": 9, "durable_source_count": 512,
                  "outstanding_membership_rule": "acknowledged-minus-durable-at-trigger-v1",
                  "frontier_sample_interval_ms": 500,
                  "payload_templates": [{"name": "m2a2.core.scalar", "host": "m2-core-host",
                                         "unit": "count", "value": 1, "tags": {"shape": "registered"}}],
                  "payload_template_indices": [0] * 1024}
        with self.assertRaises(core.RegistrationError):
            self.generate("c4", "treatment", registration("c4", "treatment", params, apply_fault=True))

    def test_matched_pair_must_share_pair_registration_digest(self):
        base = {"fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}}
        left = self.generate("c2b", "keys-256", registration(
            "c2b", "keys-256", dict(base, distinct_detector_keys=256)))
        other = registration("c2b", "keys-1024", dict(base, distinct_detector_keys=1024))
        other["population"] = 1024
        other["duration_seconds"] = 25.6
        other["pair_registration_sha256"] = "c" * 64
        right = self.generate("c2b", "keys-1024", other)
        with self.assertRaises(ValueError):
            core.validate_matched(left, right, self.registration_paths[("c2b", "keys-256")], self.registration_paths[("c2b", "keys-1024")])

    def test_matched_pair_must_share_protocol_revision_and_schedule(self):
        base = {"fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}}
        left = self.generate("c2b", "keys-256", registration(
            "c2b", "keys-256", dict(base, distinct_detector_keys=256)))
        right_reg = registration("c2b", "keys-1024", dict(base, distinct_detector_keys=1024))
        right_reg["population"] = 1024
        right_reg["duration_seconds"] = 25.6
        right_reg["protocol_revision"] = "m2a2-test-prereg-v2"
        right = self.generate("c2b", "keys-1024", right_reg)
        with self.assertRaises(ValueError):
            core.validate_matched(left, right, self.registration_paths[("c2b", "keys-256")],
                                  self.registration_paths[("c2b", "keys-1024")])

    def test_cli_will_not_overwrite_existing_manifest(self):
        reg = registration("c2b", "keys-256", {"distinct_detector_keys": 256,
                           "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                           "host": "m2-core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}})
        reg_path = self.write_registration(reg)
        out = self.root / "manifest.json"
        out.write_text("immutable\n")
        with contextlib.redirect_stderr(io.StringIO()):
            result = core.main(["c2b", "keys-256", "--run", "Ab12Cd", "--timestamp",
                                "1800000000", "--registration", str(reg_path),
                                "--source-revision", "f" * 40, "--output", str(out)])
        self.assertEqual(result, 2)
        self.assertEqual(out.read_text(), "immutable\n")


if __name__ == "__main__":
    unittest.main()
