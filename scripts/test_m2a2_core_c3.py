import base64
import hashlib
import unittest

import m2a2_core_c3 as c3


class C3ReceiptTests(unittest.TestCase):
    def fixture(self):
        task = "m2a2-core-c3-ci.Ab12Cd"
        proxies = []
        for sequence, eligible in enumerate((False, True, True), 1):
            request = (b"SELECT 1" if not eligible else
                       b"INSERT INTO observability.metric_event_attempts_v2 FORMAT JSONEachRow")
            response = b"Ok.\\n"
            start = sequence * 1_000_000_000
            upstream = start + 10_000_000
            held = eligible and sequence == 3
            end = upstream + (50_000_000 if held else 0)
            eligible_sequence = 1 if sequence == 2 else (2 if sequence == 3 else None)
            proxies.append({"version": 1, "task_id": task, "sequence": sequence,
                            "result": "forwarded", "request_sha256": hashlib.sha256(request).hexdigest(),
                            "response_sha256": hashlib.sha256(response).hexdigest(),
                            "request_target_sha256": "a" * 64,
                            "response_bytes": len(response), "request_bytes": len(request),
                            "upstream_status": 200, "hold_eligible": eligible,
                            "hold_eligible_sequence": eligible_sequence,
                            "request_started_monotonic_ns": start,
                            "upstream_completed_monotonic_ns": upstream,
                            "hold_started_monotonic_ns": upstream if held else None,
                            "hold_completed_monotonic_ns": end if held else None,
                            "response_completed_monotonic_ns": end,
                            "configured_hold_ms": 50 if held else 0})
        sender_report = {"task_id": task, "status": "SCHEDULE_COMPLETE", "registered_count": 1024,
                         "attempted_offers": 1024, "completed_requests": 1024,
                         "acknowledged_offers": 1024}
        return task, sender_report, proxies

    def test_exact_registered_response_is_held_and_response_bytes_are_preserved(self):
        task, sender_report, proxies = self.fixture()
        report = c3.verify_proxy_run(proxies, sender_report, task,
                                     hold_ms=50, hold_after=2, request_timeout_ms=30000)
        self.assertEqual(report["status"], "C3_RESPONSE_HOLD_PASS")
        self.assertEqual(report["held_requests"], 1)
        self.assertEqual(report["eligible_ledger_requests"], 2)

    def test_corrupt_response_duplicate_hold_or_timeout_fails_closed(self):
        task, sender_report, proxies = self.fixture()
        broken = [dict(row) for row in proxies]
        # A digest-shaped hex string cannot be verified against response bytes
        # that are intentionally not retained. Exercise malformed receipt
        # rejection at the actual schema boundary instead.
        broken[1]["response_sha256"] = "not-a-sha256"
        with self.assertRaises(c3.C3EvidenceError):
            c3.verify_proxy_run(broken, sender_report, task, hold_ms=50, hold_after=2, request_timeout_ms=30000)
        with self.assertRaises(c3.C3EvidenceError):
            c3.verify_proxy_run(proxies, sender_report, task, hold_ms=30000, hold_after=2, request_timeout_ms=30000)
        broken = [dict(row) for row in proxies]
        broken[2]["hold_eligible"] = False
        broken[2]["hold_eligible_sequence"] = None
        with self.assertRaises(c3.C3EvidenceError):
            c3.verify_proxy_run(broken, sender_report, task, hold_ms=50, hold_after=2, request_timeout_ms=30000)

    def test_lost_ack_requires_a_later_matching_insert(self):
        task, sender_report, proxies = self.fixture()
        dropped = proxies[-1]
        dropped["result"] = "ack_dropped"
        args = dict(hold_ms=50, hold_after=2, request_timeout_ms=30000, require_retry=True)
        with self.assertRaisesRegex(c3.C3EvidenceError, "matching_durable_ledger_retry"):
            c3.verify_proxy_run(proxies, sender_report, task, **args)
        retry = dict(dropped, sequence=4, hold_eligible_sequence=3, result="forwarded",
                     request_started_monotonic_ns=4_000_000_000,
                     upstream_completed_monotonic_ns=4_010_000_000,
                     response_completed_monotonic_ns=4_010_000_000,
                     hold_started_monotonic_ns=None, hold_completed_monotonic_ns=None,
                     configured_hold_ms=0)
        with self.assertRaisesRegex(c3.C3EvidenceError, "matching_durable_ledger_retry"):
            c3.verify_proxy_run(proxies + [dict(retry, request_target_sha256="b" * 64)],
                                sender_report, task, **args)
        proxies.append(retry)
        proxies.reverse()
        result = c3.verify_proxy_run(proxies, sender_report, task, **args)
        self.assertEqual(result["status"], "C3_ACK_RETRY_PASS")
        self.assertEqual(result["matching_successful_retries"], 1)

    def test_direct_control_has_no_proxy_path_and_sender_must_be_complete(self):
        task, sender_report, _ = self.fixture()
        control = c3.verify_proxy_run([], sender_report, task, hold_ms=0, hold_after=1,
                                      request_timeout_ms=30000)
        self.assertEqual(control["status"], "C3_CONTROL_STORAGE_PATH_PASS")
        with self.assertRaises(c3.C3EvidenceError):
            c3.verify_proxy_run([], {**sender_report, "acknowledged_offers": 1023}, task,
                                hold_ms=0, hold_after=1, request_timeout_ms=30000)


if __name__ == "__main__":
    unittest.main()
