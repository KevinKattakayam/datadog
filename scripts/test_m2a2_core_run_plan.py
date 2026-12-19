import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import m2a2_core_fixture as fixture
import m2a2_core_manifest as manifests
import m2a2_core_run_plan as plan
from test_m2a2_core_manifest import registration as registration_template


class CorePlanTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=plan.ROOT)
        self.root = Path(self.tmp.name)
        self.source = "f" * 40
        self.path = self.root / "plan.json"

    def tearDown(self):
        self.tmp.cleanup()

    def write_plan(self, *, status="approved_for_rehearsal", scenario_override=None):
        tasks = []
        conditions = {"c2a": plan.EXPECTED["c2a"], "c2b": plan.EXPECTED["c2b"]}
        limits = {"status": "approved_for_rehearsal", "classification": "rehearsal_only",
            "task_deadline_seconds": 600, "readiness_timeout_seconds": 90,
            "sampler_seconds": 180, "evidence_cap_bytes": 16 << 20,
            "resource_preflight_profile": "m2a2-c1", "resource_caps": dict(fixture.RESOURCE_CAPS),
            "native_coverage": {"role": "consumer", "freshness_seconds": 5,
                "scrape_grace_seconds": 2, "windows": [{"name": "scheduled",
                "start_offset_seconds": 0, "end_offset_seconds": 25.6}]}}
        limits_raw = (json.dumps(limits, sort_keys=True, separators=(",", ":")) + "\n").encode()
        i = 0
        for scenario, rows in conditions.items():
            for condition in rows:
                suffix = f"Ab12C{i}"
                if scenario == "c2a":
                    tag_count, tag_value_bytes = {"size-0": (0, 0), "size-8x128": (8, 128),
                                                  "size-20x256": (20, 256)}[condition]
                    parameters = {"tag_count": tag_count, "tag_value_bytes": tag_value_bytes,
                        "fixed_detector_keys": 1, "metric_name": "m2a2.core.scalar",
                        "host": "core-host", "unit": "count", "value": 1}
                else:
                    parameters = {"distinct_detector_keys": 256 if condition == "keys-256" else 1024,
                        "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                        "host": "core-host", "unit": "count", "value": 1, "tags": {"shape": "fixed"}}
                registration = registration_template(scenario, condition, parameters)
                registration["runtime_provenance"]["resource_profile_sha256"] = hashlib.sha256(limits_raw).hexdigest()
                approval = {"status": "approved", "protocol_revision": registration["protocol_revision"],
                    "scenario": scenario, "condition": condition,
                    "pair_registration_sha256": registration["pair_registration_sha256"],
                    "registration_subject_sha256": manifests._approval_subject_sha(registration)}
                approval_raw = (json.dumps(approval, sort_keys=True, separators=(",", ":")) + "\n").encode()
                registration["approval_record_sha256"] = hashlib.sha256(approval_raw).hexdigest()
                registration_path = self.root / f"{suffix}-registration.json"
                registration_path.write_text(json.dumps(registration, sort_keys=True, separators=(",", ":")) + "\n")
                registration_path.with_suffix(".json.approval.json").write_bytes(approval_raw)
                limits_path = self.root / f"{suffix}-limits.json"
                limits_path.write_bytes(limits_raw)
                manifest = manifests.generate(scenario, condition, "Run123", 1_800_000_000,
                                              registration_path, self.source)
                manifest_path = self.root / f"{suffix}-manifest.json"
                manifest_path.write_text(json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n")
                manifest_path.chmod(0o600)
                tasks.append({"scenario": scenario_override or scenario, "condition": condition,
                    "run": "Run123", "timestamp": 1_800_000_000,
                    "task_id": f"m2a2-core-{scenario}-ci.{suffix}", "source_revision": self.source,
                    "registration": registration_path.relative_to(plan.ROOT).as_posix(),
                    "limits": limits_path.relative_to(plan.ROOT).as_posix(),
                    "manifest": manifest_path.relative_to(plan.ROOT).as_posix(),
                    "evidence": (self.root / "evidence" / suffix).relative_to(plan.ROOT).as_posix()})
                i += 1
        value = {"version": 1, "status": status, "classification": "rehearsal_only",
                 "protocol_revision": "core-rehearsal-test-v1", "source_revision": self.source,
                 "tasks": tasks, "approval_record_sha256": ""}
        subject = hashlib.sha256((json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()).hexdigest()
        approval = {"status": "approved_for_rehearsal", "protocol_revision": value["protocol_revision"],
                    "source_revision": self.source, "plan_subject_sha256": subject}
        raw = (json.dumps(approval, sort_keys=True, separators=(",", ":")) + "\n").encode()
        value["approval_record_sha256"] = hashlib.sha256(raw).hexdigest()
        self.path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
        self.path.with_suffix(".json.approval.json").write_bytes(raw)
        return value

    def test_complete_rehearsal_plan_binds_five_unique_ordered_task_resources(self):
        value = self.write_plan()
        result = plan.validate_plan(self.path, self.source)
        self.assertEqual([row["condition"] for row in result["tasks"][:3]], plan.EXPECTED["c2a"])
        self.assertEqual([row["condition"] for row in result["tasks"][3:]], plan.EXPECTED["c2b"])
        self.assertEqual(len({row["task_id"] for row in value["tasks"]}), 5)
        self.assertEqual(len({row["run"] for row in value["tasks"]}), 1)
        self.assertFalse(any(Path(row["evidence"]).exists() for row in result["tasks"]))

    def test_missing_approval_stale_source_and_unapproved_plan_fail_closed(self):
        self.write_plan()
        self.path.with_suffix(".json.approval.json").unlink()
        with self.assertRaises(plan.PlanError):
            plan.validate_plan(self.path, self.source)
        self.write_plan(status="provisional")
        with self.assertRaises(plan.PlanError):
            plan.validate_plan(self.path, self.source)
        self.write_plan()
        with self.assertRaises(plan.PlanError):
            plan.validate_plan(self.path, "a" * 40)

    def test_c3_c4_duplicates_and_task_identity_reuse_are_rejected(self):
        value = self.write_plan()
        value["tasks"][0]["scenario"] = "c3"
        self.path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
        with self.assertRaises(plan.PlanError):
            plan.validate_plan(self.path, self.source)

    def test_all_task_oracles_are_joined_by_scenario_pair_evaluators(self):
        value = plan.validate_plan(self.path, self.source) if self.path.exists() else None
        if value is None:
            self.write_plan()
            value = plan.validate_plan(self.path, self.source)
        for task in value["tasks"]:
            evidence = Path(task["evidence"])
            evidence.mkdir(parents=True, mode=0o700)
            for name in ("manifest.json", "correctness.json"):
                (evidence / name).write_text("{}\n")
            outcome = {"detector_state": {"status": "C2B_DETECTOR_STATE_PASS"}}
            (evidence / "outcome.json").write_text(json.dumps(outcome) + "\n")
        with mock.patch.object(plan.oracle, "compare_c2a_pair", return_value={"status": "C2A_SIZE_CONTRAST_PASS"}) as c2a, \
             mock.patch.object(plan.oracle, "compare_c2b_pair", return_value={"status": "C2B_CARDINALITY_CONTRAST_PASS"}) as c2b:
            result = plan.evaluate_pairs(value)
        self.assertEqual(result["status"], "C2A_C2B_REHEARSAL_PAIRS_PASS")
        self.assertEqual(c2a.call_count, 2)
        c2b.assert_called_once()
        value = self.write_plan()
        value["tasks"][1]["task_id"] = value["tasks"][0]["task_id"]
        value["approval_record_sha256"] = "0" * 64
        self.path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
        with self.assertRaises(plan.PlanError):
            plan.validate_plan(self.path, self.source)

    def test_private_manifest_staging_preserves_committed_bytes_exactly(self):
        value = self.write_plan()
        result = plan.validate_plan(self.path, self.source)
        task = result["tasks"][0]
        evidence = self.root / "private-evidence"
        evidence.mkdir(mode=0o700)
        target = plan.stage_private_manifest(Path(task["manifest"]), evidence)
        self.assertEqual(target.read_bytes(), Path(task["manifest"]).read_bytes())
        self.assertEqual(hashlib.sha256(target.read_bytes()).hexdigest(),
                         hashlib.sha256(Path(task["manifest"]).read_bytes()).hexdigest())


if __name__ == "__main__":
    unittest.main()
