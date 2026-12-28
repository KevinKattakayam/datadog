import base64
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import m2a2_core_c4 as c4
import m2a2_core_manifest as manifests


TASK = "m2a2-core-c4-ci.Ab12Cd"
GEN = "kafka-id:" + "a" * 32


class C4MembershipTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        payloads = [{"name": "m2a2.core.scalar", "host": "core-host", "unit": "count",
                     "value": 1, "tags": {"shape": "fixed"}}]
        params = {"outage_seconds": 10, "durable_source_count": 512,
                  "outstanding_membership_rule": "acknowledged-minus-durable-at-trigger-v1",
                  "frontier_sample_interval_ms": 500, "apply_fault": True,
                  "payload_templates": payloads, "payload_template_indices": [0] * 1024}
        reg = {"status": "registered", "approval_status": "approved",
               "approval_record_sha256": "0" * 64, "manifest_format": manifests.MANIFEST_FORMAT,
               "protocol_revision": "m2a2-core-v1.1-test", "scenario": "c4", "condition": "treatment",
               "seed": manifests.SEED, "population": 1024, "partitions": 1,
               "offered_rate_per_second": 40, "duration_seconds": 25.6,
               "schedule_lateness_ms": 250, "drain_timeout_seconds": 240,
               "request_timeout_ms": 2000, "tenant_scope": ["tenant-a"], "parameters": params,
               "runtime_provenance": {key: "e" * 64 for key in manifests.RUNTIME_DIGESTS},
               "evidence_cap_bytes": 25 << 20, "max_record_bytes": 64 << 10,
               "max_source_bytes": 8 << 20, "pair_id": "test:c4",
               "pair_registration_sha256": "b" * 64, "rehearsal_sha256": "c" * 64}
        approval = {"status": "approved", "protocol_revision": reg["protocol_revision"],
                    "scenario": "c4", "condition": "treatment",
                    "pair_registration_sha256": reg["pair_registration_sha256"],
                    "registration_subject_sha256": manifests._approval_subject_sha(reg)}
        approval_raw = (json.dumps(approval, sort_keys=True, separators=(",", ":")) + "\n").encode()
        reg["approval_record_sha256"] = hashlib.sha256(approval_raw).hexdigest()
        self.reg_path = root / "registration.json"
        self.reg_path.write_text(json.dumps(reg, sort_keys=True, separators=(",", ":")) + "\n")
        self.reg_path.with_suffix(".json.approval.json").write_bytes(approval_raw)
        self.manifest = manifests.generate("c4", "treatment", "Ab12Cd", 1_800_000_000,
                                           self.reg_path, "d" * 40)
        self.records = self.manifest["records"]
        # Broker append order is deliberately different from manifest order.
        # The trigger must use observed coordinates, never infer a prefix from
        # source ordinals.
        self.offset_by_id = {}
        self.broker = []
        inverse = sorted(range(1024), key=lambda index: hashlib.sha256(str(index).encode()).digest())
        for offset, index in enumerate(inverse):
            record = self.records[index]
            ident = record["event_id"]
            self.offset_by_id[ident] = offset
            event = json.loads(record["body"])
            wire = dict(event, tenant_id="tenant-a", identity_kind="client",
                        payload_hash=record["semantic_hash"])
            self.broker.append({"topic": TASK + ".raw", "partition": 0, "offset": offset,
                "payload_base64": base64.b64encode(
                    (json.dumps(wire, sort_keys=True, separators=(",", ":")) + "\n").encode()).decode(),
                "headers_base64": {key: base64.b64encode(value.encode()).decode()
                    for key, value in {"tenant_id": "tenant-a", "schema_version": "2",
                                       "source_topic_generation": GEN}.items()}})
        self.trigger_end = 620
        self.receipts = [{"event_id": row["event_id"], "acknowledgement": "acknowledged"}
                         for row in self.records if self.offset_by_id[row["event_id"]] < self.trigger_end]
        self.durable = [self._ledger_row(ident, offset) for ident, offset in self.offset_by_id.items()
                        if offset < 512]
        self.frontier = {"version": 1, "task_id": TASK,
                         "frontiers": [{"topic": TASK + ".raw", "generation": GEN,
                             "partition": 0, "committed_next_offset": 512,
                             "log_end_next_offset": self.trigger_end}]}
        self.trigger = c4.prepare_trigger(self.manifest, self.receipts,
            self.broker[:self.trigger_end], self.durable, self.frontier, TASK)

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def _ledger_row(ident, offset):
        return {"event_id": ident, "source_topic": TASK + ".raw", "source_generation": GEN,
                "source_partition": 0, "source_offset": offset}

    def test_live_trigger_uses_partial_acknowledged_prefix_and_actual_coordinates(self):
        expected = {ident for ident, offset in self.offset_by_id.items()
                    if 512 <= offset < self.trigger_end}
        self.assertEqual(set(self.trigger["outstanding_event_ids"]), expected)
        self.assertEqual(len(self.trigger["manifest_event_ids"]), 1024)
        self.assertEqual(len(self.trigger["acknowledged_event_ids"]), self.trigger_end)
        self.assertEqual(self.trigger["committed_next_offset"], 512)
        self.assertEqual(self.trigger["log_end_next_offset"], self.trigger_end)
        self.assertNotEqual(expected, {row["event_id"] for row in self.records[512:self.trigger_end]})

    def test_durable_uncommitted_attempt_is_distinct_from_missing_durability(self):
        ident = next(ident for ident, offset in self.offset_by_id.items() if offset == 512)
        trigger = c4.prepare_trigger(self.manifest, self.receipts, self.broker[:self.trigger_end],
                                     self.durable + [self._ledger_row(ident, 512)], self.frontier, TASK)
        self.assertEqual(trigger["durable_uncommitted_event_ids"], [ident])
        self.assertNotIn(ident, trigger["outstanding_event_ids"])

    def test_trigger_rejects_wrong_frontier_or_incomplete_prefix(self):
        bad = json.loads(json.dumps(self.frontier))
        bad["frontiers"][0]["committed_next_offset"] = 513
        with self.assertRaises(c4.C4EvidenceError):
            c4.prepare_trigger(self.manifest, self.receipts, self.broker[:self.trigger_end],
                               self.durable, bad, TASK)
        with self.assertRaises(c4.C4EvidenceError):
            c4.prepare_trigger(self.manifest, self.receipts, self.broker[:self.trigger_end - 1],
                               self.durable, self.frontier, TASK)

    def test_duplicate_or_missing_durable_identity_fails_closed(self):
        duplicate = self.durable + [dict(self.durable[0])]
        with self.assertRaises(c4.C4EvidenceError):
            c4.prepare_trigger(self.manifest, self.receipts, self.broker[:self.trigger_end],
                               duplicate, self.frontier, TASK)
        with self.assertRaises(c4.C4EvidenceError):
            c4.prepare_trigger(self.manifest, self.receipts, self.broker[:self.trigger_end],
                               self.durable[:-1], self.frontier, TASK)

    def test_outage_allows_log_end_growth_but_not_commit_advance_and_replays_exact_membership(self):
        start, end = 1_000_000_000, 11_000_000_000
        restart_started = 2_000_000_000_000
        outage = {"task_id": TASK, "container_id": "f" * 64, "status": "OUTAGE_CAPTURED",
                  "removed": False, "same_container_restarted": True, "frontier_sample_interval_ms": 500,
                  "outage_started_monotonic_ns": start, "outage_ended_monotonic_ns": end,
                  "restart_started_unix_ns": restart_started,
                  "restart_ready_unix_ns": restart_started + 1_000_000_000}
        during = [{"task_id": TASK, "observed_monotonic_ns": start + 100_000_000,
                   "frontiers": [{**self.frontier["frontiers"][0], "log_end_next_offset": 700}]},
                  {"task_id": TASK, "observed_monotonic_ns": end - 100_000_000,
                   "frontiers": [{**self.frontier["frontiers"][0], "log_end_next_offset": 800}]}]
        final_durable = [
            {"tenant_id": "tenant-a", "generation_known": 1, "source_topic": TASK + ".raw",
             "source_generation": GEN, "source_partition": 0, "source_offset": offset}
            for offset in self.offset_by_id.values()
        ]
        final_frontier = {"task_id": TASK, "frontiers": [dict(self.frontier["frontiers"][0],
                           committed_next_offset=1024, log_end_next_offset=1024)]}
        physical_attempts = []
        for ident, offset in self.offset_by_id.items():
            row = self._ledger_row(ident, offset)
            row["written_at_ms"] = (restart_started // 1_000_000 + 1
                                    if offset >= 512 else 1_000_000)
            physical_attempts.append(row)
        report = c4.verify_outage_and_recovery(self.trigger, outage, during, final_durable,
            final_frontier, self.broker, physical_attempts, TASK, self.manifest)
        self.assertEqual(report["status"], "REPLAY_MEMBERSHIP_PASS")
        self.assertEqual(report["replayed_outstanding_sources"], 512)
        self.assertEqual(report["restart_readiness_ns"], 1_000_000_000)
        self.assertEqual(report["backlog_sources_at_last_stopped_sample"], 288)
        with self.assertRaises(c4.C4EvidenceError):
            c4.verify_outage_and_recovery(self.trigger, outage, during, final_durable[:-1],
                final_frontier, self.broker, physical_attempts, TASK, self.manifest)
        wrong_tenant = [dict(final_durable[0], tenant_id="tenant-other"), *final_durable[1:]]
        with self.assertRaisesRegex(c4.C4EvidenceError, "recovered_ledger_provenance_invalid"):
            c4.verify_outage_and_recovery(self.trigger, outage, during, wrong_tenant,
                final_frontier, self.broker, physical_attempts, TASK, self.manifest)
        pre_restart = [dict(row, written_at_ms=restart_started // 1_000_000 - 1)
                       for row in physical_attempts]
        with self.assertRaisesRegex(c4.C4EvidenceError, "not_reprocessed_after_restart"):
            c4.verify_outage_and_recovery(self.trigger, outage, during, final_durable,
                final_frontier, self.broker, pre_restart, TASK, self.manifest)


if __name__ == "__main__":
    unittest.main()
