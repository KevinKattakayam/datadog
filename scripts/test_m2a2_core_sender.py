import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import m2a2_core_manifest as manifests
import m2a2_core_sender as sender


class FakeClock:
    def __init__(self):
        self.now = 10.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def fixture(root):
    reg = {"status": "registered", "approval_status": "approved",
           "approval_record_sha256": "0" * 64, "manifest_format": manifests.MANIFEST_FORMAT,
           "protocol_revision": "m2a2-core-test-v1", "scenario": "c2b",
           "condition": "keys-256", "seed": manifests.SEED, "population": 1024,
           "partitions": 1, "offered_rate_per_second": 40, "duration_seconds": 25.6,
           "schedule_lateness_ms": 250, "drain_timeout_seconds": 120,
           "request_timeout_ms": 2000, "tenant_scope": ["tenant-a"],
           "runtime_provenance": {key: "e" * 64 for key in manifests.RUNTIME_DIGESTS},
           "parameters": {"distinct_detector_keys": 256, "fixed_payload_shape": True,
                          "metric_name_prefix": "m2a2.core.series", "host": "core-host",
                          "unit": "count", "value": 1, "tags": {"shape": "fixed"}},
           "evidence_cap_bytes": 25 << 20, "max_record_bytes": 64 << 10,
           "max_source_bytes": 8 << 20, "pair_id": "test:c2b",
           "pair_registration_sha256": "a" * 64}
    approval = {"status": "approved", "protocol_revision": reg["protocol_revision"],
                "scenario": reg["scenario"], "condition": reg["condition"],
                "pair_registration_sha256": reg["pair_registration_sha256"],
                "registration_subject_sha256": manifests._approval_subject_sha(reg)}
    approval_raw = (json.dumps(approval, sort_keys=True, separators=(",", ":")) + "\n").encode()
    reg["approval_record_sha256"] = hashlib.sha256(approval_raw).hexdigest()
    reg_path = root / "registration.json"
    reg_path.write_text(json.dumps(reg, sort_keys=True, separators=(",", ":")) + "\n")
    reg_path.with_suffix(".json.approval.json").write_bytes(approval_raw)
    manifest = manifests.generate("c2b", "keys-256", "Ab12Cd", 1_800_000_000,
                                  reg_path, "f" * 40)
    return reg_path, manifest


class CoreSenderTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.registration, self.manifest = fixture(self.root)

    def tearDown(self):
        self.temp.cleanup()

    def test_full_schedule_captures_all_acknowledgements_and_exact_identity_set(self):
        clock = FakeClock()
        active = 0
        max_active = 0

        def transport(row):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            clock.now += 0.01
            active -= 1
            return {"status": 202, "body": b'{"accepted":1,"errors":[]}', "response_complete": True}

        report = sender.execute(self.manifest, self.registration, transport,
                                clock=clock, sleep=clock.sleep)
        self.assertEqual(report["status"], "SCHEDULE_COMPLETE")
        self.assertEqual(report["attempted_offers"], 1024)
        self.assertEqual(report["acknowledged_offers"], 1024)
        self.assertEqual(len({r["event_id"] for r in report["receipts"]}), 1024)
        self.assertEqual(max_active, 1)
        for index, (record, receipt) in enumerate(zip(self.manifest["records"], report["receipts"])):
            self.assertEqual(receipt["event_id"], record["event_id"])
            self.assertAlmostEqual(receipt["scheduled_monotonic"], 10 + index / 40)
            self.assertAlmostEqual(receipt["offered_monotonic"], receipt["scheduled_monotonic"])
            self.assertGreaterEqual(receipt["request_started_monotonic"], receipt["scheduled_monotonic"])
            self.assertAlmostEqual(receipt["request_duration_seconds"], 0.01)

    def test_lateness_stops_before_an_unregistered_late_offer_and_retains_tail(self):
        clock = FakeClock()
        submitted = []

        def slow(row):
            submitted.append(row["event_id"])
            clock.now += 0.446917 if len(submitted) == 1 else 0.002
            return {"status": 202, "body": b'{"accepted":1,"errors":[]}', "response_complete": True}

        report = sender.execute(self.manifest, self.registration, slow,
                                clock=clock, sleep=clock.sleep)
        self.assertEqual(report["status"], "SCHEDULE_INCOMPLETE")
        self.assertEqual(report["attempted_offers"], 1)
        self.assertEqual(report["completed_requests"], 1)
        self.assertEqual(report["acknowledged_offers"], 1)
        self.assertEqual(submitted, [self.manifest["records"][0]["event_id"]])
        self.assertAlmostEqual(report["receipts"][0]["request_duration_seconds"], 0.446917)
        self.assertEqual(report["first_missed_deadline"]["event_id"],
                         self.manifest["records"][1]["event_id"])
        self.assertAlmostEqual(report["first_missed_deadline"]["lateness_seconds"], 0.421917)
        self.assertEqual(report["unfinished_event_ids"],
                         [record["event_id"] for record in self.manifest["records"][1:]])

    def test_schedule_wall_clock_anchor_converts_seconds_before_subtraction(self):
        clock = FakeClock()
        wall_ns = 1_800_000_000_000_000_000
        with mock.patch.object(sender.time, "monotonic_ns", side_effect=(10_003_000_000, 10_005_000_000)), \
             mock.patch.object(sender.time, "time_ns", return_value=wall_ns):
            report = sender.execute(self.manifest, self.registration, lambda _row: {},
                                    clock=clock, sleep=clock.sleep)
        self.assertEqual(report["schedule_start_monotonic"], 10.0)
        self.assertEqual(report["schedule_start_unix_ns"], wall_ns - 4_000_000)
        self.assertEqual(report["clock_anchor"]["uncertainty_ns"], 1_000_000)

    def test_ambiguous_and_oversized_responses_never_count_as_acknowledged(self):
        clock = FakeClock()
        index = 0

        def transport(_row):
            nonlocal index
            index += 1
            if index == 1:
                raise TimeoutError("synthetic response timeout")
            return {"status": 202, "body": b"x" * 4097, "response_complete": False}

        report = sender.execute(self.manifest, self.registration, transport,
                                clock=clock, sleep=clock.sleep)
        self.assertEqual(report["acknowledged_offers"], 0)
        self.assertEqual(report["receipts"][0]["acknowledgement"], "ambiguous")
        self.assertEqual(report["receipts"][0]["transport_error_type"], "TimeoutError")
        self.assertEqual(report["receipts"][1]["acknowledgement"], "ambiguous")
        self.assertEqual([row["event_id"] for row in report["receipts"]],
                         [row["event_id"] for row in self.manifest["records"]])

    def test_retain_enforces_the_approved_byte_cap_and_create_only_semantics(self):
        path = self.root / "receipts.json"
        with self.assertRaises(sender.SenderError):
            sender.retain({"data": "x" * 200}, path, 10)
        self.assertFalse(path.exists())
        sender.retain({"status": "SCHEDULE_INCOMPLETE"}, path, 1024)
        with self.assertRaises(FileExistsError):
            sender.retain({"status": "replace"}, path, 1024)

    def test_expired_task_deadline_never_starts_an_http_request(self):
        class NeverOpen:
            def open(self, *_args, **_kwargs):
                raise AssertionError("request started after task deadline")

        transport = sender.HttpTransport.__new__(sender.HttpTransport)
        transport.endpoint = "http://127.0.0.1:18080/ingest"
        transport.header = "Bearer test-only"
        transport.timeout_seconds = 2
        transport.deadline_monotonic = 10
        transport.clock = lambda: 10
        transport.opener = NeverOpen()
        response = transport(self.manifest["records"][0])
        self.assertEqual(response["error_type"], "TaskDeadlineExceeded")
        self.assertIsNone(response["status"])

    def test_progress_callback_observes_each_real_completed_disposition_in_order(self):
        clock = FakeClock()
        observed = []
        report = sender.execute(self.manifest, self.registration,
            lambda _row: {"status": 202, "body": b'{"accepted":1,"errors":[]}',
                          "response_complete": True}, clock=clock, sleep=clock.sleep,
            progress_callback=lambda row: observed.append(row["event_id"]))
        self.assertEqual(observed, [row["event_id"] for row in report["receipts"]])
        self.assertEqual(len(observed), 1024)


if __name__ == "__main__":
    unittest.main()
