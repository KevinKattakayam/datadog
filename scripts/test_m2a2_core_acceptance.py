import unittest
import hashlib

import m2a2_core_acceptance as acceptance


class CoreAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.registration = {"status": "frozen", "approval_status": "approved",
            "protocol_revision": "m2a2-core-v2-test", "repetitions_per_condition": 3,
            "condition_matrix": {"c2a": ["size-0", "size-8x128", "size-20x256"],
             "c2b": ["keys-256", "keys-1024"], "c3": ["control", "treatment"],
             "c4": ["control", "treatment"]}}
        self.reports = []
        for scenario, conditions in self.registration["condition_matrix"].items():
            for repetition in (1, 2, 3):
                for condition in conditions:
                    self.reports.append({"scenario": scenario, "condition": condition,
                        "repetition": repetition, "status": "PASS",
                        "protocol_revision": self.registration["protocol_revision"],
                        "task_id": f"m2a2-core-{scenario}-ci.{repetition}{hashlib.sha256(condition.encode()).hexdigest()[:5]}",
                        "run_id": hashlib.sha256(f"{scenario}:{repetition}".encode()).hexdigest()[:6],
                        "registration_sha256": "a" * 64, "pair_registration_sha256": "b" * 64,
                        "runtime_provenance_sha256": "c" * 64,
                        "source_membership_sha256": hashlib.sha256(f"sources-{scenario}-{repetition}".encode()).hexdigest(),
                        "schedule_sha256": hashlib.sha256(f"schedule-{scenario}-{repetition}".encode()).hexdigest(),
                        "evidence_sha256": hashlib.sha256(f"{scenario}:{condition}:{repetition}".encode()).hexdigest(),
                        "correctness": "PASS", "measurement": "PASS", "resources": "PASS",
                        "cleanup": "PASS", "provenance": "PASS"})

    def test_complete_three_repetition_matrix_passes_without_claiming_m2a2(self):
        report = acceptance.aggregate(self.registration, self.reports)
        self.assertEqual(report["formal_repetitions"], 27)
        self.assertEqual(report["M2A2_status"], "NOT_ACCEPTED")

    def test_missing_repetition_or_condition_fails_closed(self):
        with self.assertRaises(acceptance.AcceptanceError):
            acceptance.aggregate(self.registration, self.reports[:-1])

    def test_mismatched_pair_membership_or_failed_cleanup_fails(self):
        rows = [dict(row) for row in self.reports]
        rows[1]["source_membership_sha256"] = "unmatched"
        with self.assertRaises(acceptance.AcceptanceError):
            acceptance.aggregate(self.registration, rows)
        rows = [dict(row) for row in self.reports]
        rows[0]["cleanup"] = "FAIL"
        with self.assertRaises(acceptance.AcceptanceError):
            acceptance.aggregate(self.registration, rows)

    def test_unapproved_or_protocol_mismatched_registration_fails(self):
        self.registration["approval_status"] = "proposed"
        with self.assertRaises(acceptance.AcceptanceError):
            acceptance.aggregate(self.registration, self.reports)

    def test_matched_conditions_require_identical_runtime_provenance(self):
        rows = [dict(row) for row in self.reports]
        rows[1]["runtime_provenance_sha256"] = "d" * 64
        with self.assertRaisesRegex(acceptance.AcceptanceError, "matched_pair_runtime_provenance_sha256_mismatch"):
            acceptance.aggregate(self.registration, rows)

    def test_missing_runtime_provenance_fails_closed(self):
        rows = [dict(row) for row in self.reports]
        del rows[0]["runtime_provenance_sha256"]
        with self.assertRaises(acceptance.AcceptanceError):
            acceptance.aggregate(self.registration, rows)


if __name__ == "__main__":
    unittest.main()
