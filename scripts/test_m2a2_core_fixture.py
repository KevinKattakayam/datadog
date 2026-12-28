import hashlib
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest import mock

import m2a2_core_fixture as fixture
import m2a2_core_manifest as manifests
from test_m2a2_core_sender import fixture as sender_fixture


def make_case(root):
    registration, _ = sender_fixture(root)
    reg = json.loads(registration.read_text())
    limits = {
        "status": "approved_for_rehearsal", "classification": "rehearsal_only",
        "task_deadline_seconds": 600, "readiness_timeout_seconds": 90,
        "sampler_seconds": 180, "evidence_cap_bytes": 16 << 20,
        "resource_preflight_profile": "m2a2-c1",
        "resource_caps": dict(fixture.RESOURCE_CAPS),
        "native_coverage": {"role": "consumer", "freshness_seconds": 5,
            "scrape_grace_seconds": 2,
            "windows": [{"name": "scheduled", "start_offset_seconds": 0,
                         "end_offset_seconds": 25.6}]}}
    limits_path = root / "limits.json"
    limits_raw = (json.dumps(limits, sort_keys=True, separators=(",", ":")) + "\n").encode()
    limits_path.write_bytes(limits_raw)
    reg["runtime_provenance"]["resource_profile_sha256"] = hashlib.sha256(limits_raw).hexdigest()
    approval = {"status": "approved", "protocol_revision": reg["protocol_revision"],
                "scenario": reg["scenario"], "condition": reg["condition"],
                "pair_registration_sha256": reg["pair_registration_sha256"],
                "registration_subject_sha256": manifests._approval_subject_sha(reg)}
    approval_raw = (json.dumps(approval, sort_keys=True, separators=(",", ":")) + "\n").encode()
    reg["approval_record_sha256"] = hashlib.sha256(approval_raw).hexdigest()
    registration.write_text(json.dumps(reg, sort_keys=True, separators=(",", ":")) + "\n")
    registration.with_suffix(".json.approval.json").write_bytes(approval_raw)
    manifest = manifests.generate("c2b", "keys-256", "Ab12Cd", 1_800_000_000,
                                  registration, "f" * 40)
    return registration, limits_path, manifest


class FakeOps:
    def __init__(self, root, evidence, limits, fail=None):
        self.task_id = "m2a2-core-c2b-ci.Z9x7Qw"
        self.root = root / self.task_id
        self.evidence = evidence
        self.limits = limits
        self.created = False
        self.calls = []
        self.fail = fail

    def _call(self, name):
        self.calls.append(name)
        if self.fail == name:
            raise RuntimeError(name)

    def admit(self):
        self._call("admit")
        return {"admitted": True, "profile": "m2a2-c1"}

    def verify_runtime(self, _manifest): self._call("verify_runtime")

    def create(self):
        self._call("create")
        # Match CoreProductionAdapter.create(): the task deadline starts only
        # after fresh admission and runtime provenance checks have passed.
        self.deadline = time.monotonic() + self.limits["task_deadline_seconds"]
        self.root.parent.mkdir(mode=0o700, exist_ok=True)
        self.root.mkdir(mode=0o700)
        (self.root / "task-id.txt").write_text(self.task_id + "\n")
        (self.root / "topic-generation.txt").write_text("kafka-id:" + "a" * 32 + "\n")
        self.created = True
        return self.root

    def bind_manifest(self, manifest, _registration, _limits):
        self._call("bind_manifest")
        (self.root / "manifest.json").write_text(json.dumps(manifest) + "\n")
        (self.evidence / "manifest.json").write_text(json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n")
        (self.root / "api.header").write_text("Authorization: Bearer " + "x" * 32 + "\n")
        (self.root / "api.header").chmod(0o600)

    def start_services(self): self._call("start_services")
    def start_clients(self): self._call("start_clients")
    def verify_started_config(self, _manifest): self._call("verify_started_config")
    def start_sampler(self): self._call("start_sampler")

    def write_receipts(self, report):
        self._call("write_receipts")
        path = self.root / "core-offer-receipts.json"
        raw = json.dumps(report) + "\n"
        path.write_text(raw)
        (self.evidence / "offer-receipts.json").write_text(raw)
        return path

    def drain(self, _receipts, _timeout):
        self._call("drain")
        (self.evidence / "drain-result.json").write_text(json.dumps({"completed_unix_ns": 1}) + "\n")

    def wait_detector_metrics(self, _expected):
        self._call("wait_detector_metrics")
        return {"status": "C2B_DETECTOR_STATE_PASS"}

    def stop_clients(self): self._call("stop_clients")

    def capture(self, _manifest):
        self._call("capture")
        snapshot = self.root / "snapshot"
        snapshot.mkdir()
        rebuild = self.root / "rebuilds-c1" / ("rebuild-" + "e" * 64)
        rebuild.mkdir(parents=True)
        return snapshot, rebuild

    def call(self, operation, *_args):
        self._call(operation)
        if operation == "core_stop_sampler":
            (self.evidence / "resource-samples.jsonl").write_text("{}\n")
            (self.evidence / "sampler-status.json").write_text(json.dumps({"reason": "stop_file", "samples": 1}) + "\n")

    def cleanup(self):
        self._call("cleanup")
        if self.root.exists():
            import shutil
            shutil.rmtree(self.root)
        self.created = False


class CoreFixtureLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.base.chmod(0o700)
        self.registration, self.limits_path, self.manifest = make_case(self.base)
        self.limits = fixture.validate_limits(self.limits_path, self.manifest)
        self.task_root = self.base / "task-root"
        self.evidence = self.base / "evidence"
        self.evidence.mkdir(mode=0o700)
        self.evidence.chmod(0o700)

    def tearDown(self):
        self.tmp.cleanup()

    def test_binding_releases_only_the_verified_staged_manifest(self):
        staged = self.evidence / "manifest-input.json"
        raw = (json.dumps(self.manifest, sort_keys=True, separators=(",", ":")) + "\n").encode()
        staged.write_bytes(raw + b" ")
        staged.chmod(0o600)
        ops = fixture.CoreProductionAdapter(SimpleNamespace(manifest=staged),
            "m2a2-core-c2b-ci.Z9x7Qw", self.evidence, self.limits)
        ops.root = self.task_root
        ops.root.mkdir(mode=0o700)
        staged.unlink()
        with self.assertRaisesRegex(fixture.CoreFixtureError, "private_manifest_copy_differs"):
            ops.bind_manifest(self.manifest, self.registration, self.limits_path)
        staged.write_bytes(raw[:-1])
        with self.assertRaisesRegex(fixture.CoreFixtureError, "private_manifest_copy_differs"):
            ops.bind_manifest(self.manifest, self.registration, self.limits_path)
        self.assertEqual(staged.read_bytes(), raw[:-1])
        staged.write_bytes(raw.replace(b"keys-256", b"keys-257"))
        with self.assertRaisesRegex(fixture.CoreFixtureError, "private_manifest_copy_differs"):
            ops.bind_manifest(self.manifest, self.registration, self.limits_path)
        self.assertTrue(staged.is_file())
        self.assertFalse((self.evidence / "manifest.json").exists())

        staged.write_bytes(raw)
        ops.bind_manifest(self.manifest, self.registration, self.limits_path)
        self.assertFalse(staged.exists())
        self.assertEqual((ops.root / "manifest.json").read_bytes(), raw)
        self.assertEqual((self.evidence / "manifest.json").read_bytes(), raw)
        self.assertEqual(list(self.evidence.glob("manifest*.json")), [self.evidence / "manifest.json"])
        self.assertEqual(fixture._tree_bytes(self.evidence), len(raw) + sum(
            (self.evidence / name).stat().st_size for name in (
                self.registration.name, self.registration.name + ".approval.json", self.limits_path.name)))

    def run_case(self, ops, *, sender_report=None, oracle_result=None):
        task_id = ops.task_id
        sender_report = sender_report or {"status": "SCHEDULE_COMPLETE", "attempted_offers": 1024,
            "registered_count": 1024, "completed_requests": 1024, "acknowledged_offers": 1024,
            "schedule_start_unix_ns": 1_800_000_000_000_000_000}
        oracle_result = oracle_result or {"status": "SOURCE_CORRECTNESS_PASS"}
        with mock.patch.object(fixture.measure, "evaluate_detector_state", return_value={"status": "PASS"}), \
             mock.patch.object(fixture.measure, "evaluate_native_coverage", return_value={"status": "PASS"}), \
             mock.patch.object(fixture, "evaluate_resources", return_value={"status": "PASS"}), \
             mock.patch.object(fixture, "verify_cleanup_evidence", return_value={"status": "PASS"}):
            return fixture.run_task(self.manifest, self.registration, self.limits_path,
                self.evidence, ops, task_id=task_id,
                sender_execute=lambda *_args: sender_report,
                oracle_reconcile=lambda *_args: oracle_result)

    def test_successful_orchestration_uses_distinct_task_identity_and_retains_oracle(self):
        ops = FakeOps(self.task_root, self.evidence, self.limits)
        result = self.run_case(ops)
        self.assertEqual(result["status"], "PASS", result)
        self.assertEqual(result["classification"], "rehearsal_only")
        self.assertEqual(result["task_id"], ops.task_id)
        self.assertEqual(ops.calls[0:3], ["admit", "verify_runtime", "create"])
        self.assertEqual(ops.calls[-1], "cleanup")
        self.assertFalse(ops.root.exists())
        self.assertEqual(json.loads((self.evidence / "correctness.json").read_text())["status"],
                         "SOURCE_CORRECTNESS_PASS")
        inventory_raw = (self.evidence / "evidence-inventory.json").read_bytes()
        self.assertEqual(result["evidence_inventory_sha256"], hashlib.sha256(inventory_raw).hexdigest())
        self.assertFalse(json.loads(inventory_raw)["includes_outcome"])

    def test_startup_sender_and_oracle_failures_all_attempt_cleanup(self):
        for failed_stage in ("start_services", "write_receipts"):
            with self.subTest(failed_stage=failed_stage):
                self.evidence = self.base / ("evidence-" + failed_stage)
                self.evidence.mkdir(mode=0o700)
                ops = FakeOps(self.task_root, self.evidence, self.limits, fail=failed_stage)
                result = self.run_case(ops)
                self.assertEqual(result["status"], "FAIL")
                self.assertEqual(result["cleanup"], "PASS")
                self.assertIn("cleanup", ops.calls)
        self.evidence = self.base / "evidence-oracle"
        self.evidence.mkdir(mode=0o700)
        ops = FakeOps(self.task_root, self.evidence, self.limits)
        result = self.run_case(ops, oracle_result={"status": "SOURCE_CORRECTNESS_REJECTED"})
        self.assertEqual(result["failed_stage"], "independent_source_ledger_reducer_oracle", result)
        self.assertEqual(result["cleanup"], "PASS")

    def test_partial_sender_schedule_is_retained_and_classified_at_workload_stage(self):
        ops = FakeOps(self.task_root, self.evidence, self.limits)
        partial = {"status": "SCHEDULE_INCOMPLETE", "attempted_offers": 1,
                   "registered_count": 1024, "completed_requests": 1,
                   "acknowledged_offers": 1, "receipts": [{"event_id": "m2a2:core:Run123:0000"}]}
        result = self.run_case(ops, sender_report=partial)
        self.assertEqual(result["failed_stage"], "registered_workload_and_receipt_retention")
        self.assertEqual(result["cleanup"], "PASS")
        retained = json.loads((self.evidence / "offer-receipts.json").read_text())
        self.assertEqual(retained["attempted_offers"], 1)

    def test_sender_interrupt_records_failure_and_cleans_up_before_drain(self):
        ops = FakeOps(self.task_root, self.evidence, self.limits)
        interrupted_sender = mock.Mock(side_effect=KeyboardInterrupt)
        with mock.patch.object(fixture, "verify_cleanup_evidence", return_value={"status": "PASS"}):
            result = fixture.run_task(self.manifest, self.registration, self.limits_path,
                                      self.evidence, ops, task_id=ops.task_id,
                                      sender_execute=interrupted_sender)
        interrupted_sender.assert_called_once()
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["error_type"], "KeyboardInterrupt")
        self.assertEqual(result["failed_stage"], "registered_workload_and_receipt_retention")
        self.assertEqual(result["cleanup"], "PASS")
        self.assertFalse(ops.root.exists())
        self.assertNotIn("drain", ops.calls)

    def test_resource_denial_prevents_mutation_and_cleanup_failure_fails_closed(self):
        ops = FakeOps(self.task_root, self.evidence, self.limits, fail="admit")
        result = self.run_case(ops)
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(ops.calls, ["admit"])
        self.assertFalse(ops.root.exists())

        self.evidence = self.base / "evidence-cleanup"
        self.evidence.mkdir(mode=0o700)
        ops = FakeOps(self.task_root, self.evidence, self.limits, fail="cleanup")
        result = self.run_case(ops)
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["cleanup"], "FAIL")

    def test_bounded_post_drain_detector_failure_still_runs_cleanup(self):
        ops = FakeOps(self.task_root, self.evidence, self.limits,
                      fail="wait_detector_metrics")
        result = self.run_case(ops)
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["failed_stage"], "post_drain_detector_observation")
        self.assertEqual(result["cleanup"], "PASS")
        self.assertEqual(ops.calls[-1], "cleanup")

    def test_original_failure_survives_cleanup_and_evidence_cap_failures(self):
        ops = FakeOps(self.task_root, self.evidence, self.limits, fail="wait_detector_metrics")
        with (self.evidence / "large-fixture.jsonl").open("wb") as stream:
            stream.truncate(self.limits["evidence_cap_bytes"])
        with mock.patch.object(ops, "cleanup", side_effect=OSError("synthetic cleanup failure")) as cleanup:
            result = self.run_case(ops)
        cleanup.assert_called_once_with()
        self.assertEqual(result["failed_stage"], "post_drain_detector_observation")
        self.assertEqual(result["reason"], "task_operation_failed")
        self.assertEqual(result["cleanup"], "FAIL")
        self.assertEqual(result["cleanup_error"], "OSError")
        self.assertEqual(result["evidence_error"], "registered_task_evidence_cap_exceeded_including_outcome")

    def test_detector_wait_is_bounded_before_sampler_deadline_for_orderly_stop(self):
        task_id = "m2a2-core-c2b-ci.Z9x7Qw"
        ops = fixture.CoreProductionAdapter(None, task_id, self.evidence, self.limits)
        (self.evidence / "drain-result.json").write_text(
            json.dumps({"completed_unix_ns": 120_000_000_000}) + "\n")
        (self.evidence / "resource-samples.jsonl").write_text(
            json.dumps({"status": "observed", "metrics_scrape_unix_ns": 120_100_000_000,
                        "observed_unix_ns": 120_200_000_000,
                        "metrics": ["processor_detector_series_tracked 256"]}) + "\n")

        class Clock:
            now = 100.0
            def monotonic(self): return self.now
            def sleep(self, duration): self.now += duration

        clock = Clock()
        ops.deadline = clock.now + 300
        ops.sampler_started_monotonic = clock.now - 30
        with mock.patch.object(fixture.time, "monotonic", side_effect=clock.monotonic), \
             mock.patch.object(fixture.time, "sleep", side_effect=clock.sleep):
            with self.assertRaisesRegex(fixture.CoreFixtureError,
                                        "post_drain_detector_measurement_unavailable:bounded_timeout"):
                ops.wait_detector_metrics(256)
        self.assertLessEqual(clock.now, 100 + fixture.POST_DRAIN_DETECTOR_WAIT_SECONDS + 0.25)
        self.assertLess(clock.now, ops.sampler_started_monotonic + self.limits["sampler_seconds"])

    def test_limits_are_required_before_admission_or_service_creation(self):
        bad = self.base / "missing-limits.json"
        bad.write_text("{}\n")
        ops = FakeOps(self.task_root, self.evidence, self.limits)
        result = fixture.run_task(self.manifest, self.registration, bad, self.evidence, ops,
                                  task_id=ops.task_id)
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(ops.calls, [])

    def test_fault_review_content_must_match_registration(self):
        registration = self.base / "fault.json"
        record = registration.with_suffix(".json.rehearsal.json")
        raw = b'{"reviewed":true}'
        registration.write_text(json.dumps({"rehearsal_sha256": hashlib.sha256(raw).hexdigest()}))
        with self.assertRaisesRegex(fixture.CoreFixtureError, "missing_or_unsafe"):
            fixture.reviewed_fault_record(registration)
        record.write_bytes(raw)
        self.assertEqual(fixture.reviewed_fault_record(registration), raw)
        record.write_bytes(b'{}')
        with self.assertRaisesRegex(fixture.CoreFixtureError, "digest_mismatch"):
            fixture.reviewed_fault_record(registration)

    def test_adapter_routes_registered_c4_lifecycle_functions(self):
        adapter = fixture.CoreProductionAdapter(object(), "m2a2-core-c4-ci.Z9x7Qw",
                                                self.evidence, self.limits)
        process = mock.Mock(returncode=0)
        process.communicate.return_value = ("{}\n", "")
        with mock.patch.object(fixture.subprocess, "Popen", return_value=process):
            for operation in ("core_c4_raw_frontier", "core_capture_c4_trigger", "core_c4_run_outage"):
                self.assertEqual(adapter.call(operation), "{}")
            with self.assertRaisesRegex(fixture.CoreFixtureError, "invalid_core_lifecycle_operation"):
                adapter.call("core_c4_raw_frontier; false")

    def test_capture_passes_the_sealed_reducer_child_and_rejects_links(self):
        args = SimpleNamespace(rawobserver="rawobserver", topicid="topicid", groupoffset="groupoffset",
                               reducer="reducer", source_revision="a" * 40)
        adapter = fixture.CoreProductionAdapter(args, "m2a2-core-c2a-ci.Z9x7Qw",
                                                self.evidence, self.limits)
        adapter.root = self.task_root
        snapshot = self.evidence / "snapshot"
        rebuild_root = self.task_root / "rebuilds-c1"
        rebuild = rebuild_root / ("rebuild-" + "e" * 64)
        rebuild.mkdir(parents=True)
        receipt = self.evidence / "reducer-result-path.txt"
        with mock.patch.object(adapter, "call", return_value=str(snapshot)):
            receipt.write_text(str(rebuild) + "\n")
            self.assertEqual(adapter.capture(self.manifest), (snapshot, rebuild))
            receipt.write_text(str(rebuild_root) + "\n")
            with self.assertRaisesRegex(fixture.CoreFixtureError, "sealed_reducer_output_missing_or_unsafe"):
                adapter.capture(self.manifest)
            linked = rebuild_root / ("rebuild-" + "f" * 64)
            linked.symlink_to(rebuild, target_is_directory=True)
            receipt.write_text(str(linked) + "\n")
            with self.assertRaisesRegex(fixture.CoreFixtureError, "sealed_reducer_output_missing_or_unsafe"):
                adapter.capture(self.manifest)

    def test_cleanup_failure_still_redacts_credentials_from_diagnostics(self):
        task_id = "m2a2-core-c2b-ci.Z9x7Qw"
        adapter = fixture.CoreProductionAdapter(object(), task_id, self.evidence, self.limits)
        adapter.root = self.base / "cleanup-root"
        adapter.root.mkdir(mode=0o700)
        adapter.created = True
        (adapter.root / "admin.password").write_text("CorrectHorseBatteryStaple\n")
        (self.evidence / "cleanup-diagnostic.log").write_text(
            "cleanup failed after password=CorrectHorseBatteryStaple\n")
        with mock.patch.object(adapter, "call", side_effect=RuntimeError("cleanup refused")):
            with self.assertRaisesRegex(RuntimeError, "cleanup refused"):
                adapter.cleanup()
        diagnostic = (self.evidence / "cleanup-diagnostic.log").read_text()
        self.assertNotIn("CorrectHorseBatteryStaple", diagnostic)
        receipt = json.loads((self.evidence / "core-credential-redaction.json").read_text())
        self.assertEqual(receipt["status"], "PASS")
        self.assertTrue(adapter.created)

    def test_cleanup_redaction_allows_owned_directories_created_by_frontier_capture(self):
        task_id = "m2a2-core-c2b-ci.Z9x7Qw"
        adapter = fixture.CoreProductionAdapter(object(), task_id, self.evidence, self.limits)
        adapter.root = self.base / "cleanup-root"
        adapter.root.mkdir(mode=0o700)
        adapter.created = True
        (adapter.root / "admin.password").write_text("secret-value\n")
        (self.evidence / "frontiers").mkdir(mode=0o700)
        (self.evidence / "frontiers" / "receipt.txt").write_text("frontier retained\n")
        def remove_root(_operation, *_args):
            (adapter.root / "admin.password").unlink()
            adapter.root.rmdir()
        with mock.patch.object(adapter, "call", side_effect=remove_root):
            adapter.cleanup()
        receipt = json.loads((self.evidence / "core-credential-redaction.json").read_text())
        self.assertEqual(receipt["status"], "PASS")
        self.assertFalse(adapter.created)

    def test_cleanup_redacts_json_password_not_in_credential_files(self):
        task_id = "m2a2-core-c2b-ci.Z9x7Qw"
        adapter = fixture.CoreProductionAdapter(object(), task_id, self.evidence, self.limits)
        adapter.root = self.base / "cleanup-root"
        adapter.root.mkdir(mode=0o700)
        adapter.created = True
        diagnostic = self.evidence / "diagnostic.json"
        diagnostic.write_text(json.dumps({"password": 'unlisted"secret', "other": 1}))
        with mock.patch.object(adapter, "call"):
            adapter.cleanup()
        self.assertEqual(json.loads(diagnostic.read_text()),
                         {"password": "[REDACTED]", "other": 1})

    def test_unreadable_credential_inventory_still_releases_resources(self):
        adapter = fixture.CoreProductionAdapter(object(), "m2a2-core-c2b-ci.Z9x7Qw",
                                                self.evidence, self.limits)
        adapter.root = self.base / "cleanup-root"
        adapter.root.mkdir(mode=0o700)
        adapter.created = True
        (adapter.root / "admin.password").symlink_to(self.base / "missing")
        with mock.patch.object(adapter, "call") as cleanup:
            with self.assertRaisesRegex(fixture.CoreFixtureError, "task_credential_inventory_unverified"):
                adapter.cleanup()
        cleanup.assert_called_once_with("core_cleanup", adapter.task_id, self.evidence)
        receipt = json.loads((self.evidence / "core-credential-redaction.json").read_text())
        self.assertEqual(receipt["status"], "FAIL")

    def test_cleanup_redaction_failure_retains_bounded_sanitized_reason(self):
        task_id = "m2a2-core-c2b-ci.Z9x7Qw"
        adapter = fixture.CoreProductionAdapter(object(), task_id, self.evidence, self.limits)
        adapter.root = self.base / "cleanup-root"
        adapter.root.mkdir(mode=0o700)
        adapter.created = True
        (adapter.root / "admin.password").write_text("NeverPublishThisSecret\n")
        target = self.base / "secret-target.txt"
        target.write_text("NeverPublishThisSecret\n")
        (self.evidence / "linked.txt").symlink_to(target)
        with mock.patch.object(adapter, "call"):
            with self.assertRaisesRegex(fixture.CoreFixtureError,
                                        "linked_cleanup_evidence_refused"):
                adapter.cleanup()
        receipt = json.loads((self.evidence / "core-credential-redaction.json").read_text())
        self.assertEqual(receipt["status"], "FAIL")
        self.assertEqual(receipt["credential_values_found_after_redaction"], "unknown")
        self.assertEqual(receipt["failure_reason"], "linked_cleanup_evidence_refused")
        self.assertLessEqual(len(receipt["failure_reason"]), 80)
        self.assertNotIn("NeverPublishThisSecret", json.dumps(receipt))
        self.assertTrue(adapter.created)


if __name__ == "__main__":
    unittest.main()
