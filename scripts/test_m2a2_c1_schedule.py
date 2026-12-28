import copy
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from m2a2_c1_schedule import (POPULATION, ScheduleFailure, classify_response, generate, run_schedule,
                              schedule, scheduled_offset, validate_manifest,
                              validate_matched)


class C1ScheduleTests(unittest.TestCase):
    def manifests(self):
        return generate("Ab12Cd", 1_800_000_000, now=1_800_000_000)

    def test_deterministic_regeneration(self):
        self.assertEqual(self.manifests(), self.manifests())

    def test_exact_population_and_matched_semantic_distribution(self):
        m = self.manifests()
        self.assertEqual(len(m["records"]), 1600)
        self.assertEqual(validate_matched(m, copy.deepcopy(m)), True)
        self.assertEqual(len({r["event_id"] for r in m["records"]}), 1600)
        semantic_population = {(r["semantic_hash"], r["payload_sha256"], r["bytes"])
                              for r in m["records"]}
        self.assertEqual(len(semantic_population), POPULATION)
        self.assertEqual({r["tenant"] for r in m["records"]}, {"tenant-a"})
        self.assertEqual({r["partition"] for r in m["records"]}, {0})

    def test_steady_and_burst_arithmetic_and_quiet_intervals(self):
        steady, burst = schedule("steady"), schedule("burst")
        self.assertEqual(len(steady), POPULATION)
        self.assertEqual(len(burst), POPULATION)
        self.assertEqual(steady[-1], 79.95)
        self.assertEqual([sum(i <= t < i+10 for t in burst) for i in (0,20,40,60)],
                         [400,400,400,400])
        self.assertFalse(any(10 <= t < 20 or 30 <= t < 40 or 50 <= t < 60 or 70 <= t < 80
                             for t in burst))
        self.assertEqual([scheduled_offset("burst", i) for i in (0,400,800,1200)],
                         [0.0,20.0,40.0,60.0])
        self.assertEqual([burst[i] for i in (0,400,800,1200)], [0,20,40,60])
        self.assertAlmostEqual(burst[399], 9.975)
        self.assertAlmostEqual(burst[-1], 69.975)

    def test_reject_duplicate_and_missing_identity(self):
        m=self.manifests(); bad=copy.deepcopy(m)
        bad["records"][1]["event_id"]=bad["records"][0]["event_id"]
        with self.assertRaises(ValueError): validate_manifest(bad)
        bad=copy.deepcopy(m);bad["records"].pop()
        with self.assertRaises(ValueError): validate_manifest(bad)

    def test_reject_invalid_schedule(self):
        with self.assertRaises(ValueError): schedule("spike")
        bad=copy.deepcopy(self.manifests());bad["records"][3]["scheduled_offset_ns"]+=1
        with self.assertRaises(ValueError): validate_manifest(bad)

    def test_payload_limits_are_enforced(self):
        bad=copy.deepcopy(self.manifests());bad["records"][0]["body"] += " " * 70000
        bad["records"][0]["bytes"]=len(bad["records"][0]["body"].encode())
        with self.assertRaises(ValueError): validate_manifest(bad)

    def test_sender_delay_that_breaks_registered_schedule_fails_closed(self):
        m=self.manifests(); now=[10.0]; sleeps=[]; seen=[]
        def clock():return now[0]
        def sleep(seconds):sleeps.append(seconds);now[0]+=seconds
        def sender(row):
            seen.append(row["event_id"]);now[0]+=0.1
            return {"status":202,"body":"{\"accepted\":1}"}
        # A one-record slice is intentionally rejected: registered runs require all IDs.
        with self.assertRaises(ValueError):run_schedule({**m,"records":m["records"][:1]},"steady",sender,clock=clock,sleep=sleep)
        with self.assertRaisesRegex(RuntimeError,"250 ms"):
            run_schedule(m,"steady",sender,clock=clock,sleep=sleep)
        self.assertGreater(len(seen),1)

    def test_partial_deadline_receipt_counts_only_real_offers_and_responses(self):
        m=self.manifests(); now=[10.0]
        def clock(): return now[0]
        def sleep(seconds): now[0]+=seconds
        def sender(_row):
            now[0]+=.4
            return {"status":202,"body":"{\"accepted\":1}"}
        with self.assertRaises(ScheduleFailure) as captured:
            run_schedule(m,"steady",sender,clock=clock,sleep=sleep)
        report=captured.exception.partial
        self.assertEqual(report['attempted_offers'],1)
        self.assertEqual(report['completed_requests'],1)
        self.assertEqual(report['last_completed_receipt']['event_id'],m['records'][0]['event_id'])
        self.assertEqual(report['first_missed_deadline']['event_id'],m['records'][1]['event_id'])
        self.assertGreater(report['first_missed_deadline']['lateness_seconds'],.250)
        self.assertEqual(report['unfinished_registered_count'],1599)
        self.assertEqual(report['sender_error_category'],'deadline_late')
        self.assertEqual(report['receipts'][0]['acknowledgement'],'acknowledged')

    def test_sender_exception_retains_ambiguous_inflight_identity(self):
        m=self.manifests(); now=[10.0]; calls=[0]
        def clock(): return now[0]
        def sleep(seconds): now[0]+=seconds
        def sender(_row):
            calls[0]+=1
            if calls[0]==2: raise TimeoutError('response missing')
            return {"status":202,"body":"{\"accepted\":1}"}
        with self.assertRaises(ScheduleFailure) as captured:
            run_schedule(m,'steady',sender,clock=clock,sleep=sleep)
        report=captured.exception.partial
        self.assertEqual((report['attempted_offers'],report['completed_requests']),(2,1))
        self.assertEqual(report['in_flight'][0]['event_id'],m['records'][1]['event_id'])
        self.assertEqual(report['in_flight'][0]['acknowledgement'],'ambiguous')

    def test_ack_dispositions_partial_and_ambiguous(self):
        self.assertEqual(classify_response({"status":202,"body":"{\"accepted\":1}"}),"acknowledged")
        self.assertEqual(classify_response({"status":207,"body":"{\"accepted\":0,\"errors\":[{\"index\":0,\"retryable\":true}]}"}),"retryable")
        self.assertEqual(classify_response({"status":207,"body":"{\"accepted\":0,\"errors\":[{\"index\":0}]}"}),"rejected")
        self.assertEqual(classify_response({"status":202,"body":"not-json"}),"ambiguous")
        self.assertEqual(classify_response({"status":None,"body":None}),"ambiguous")


if __name__ == "__main__":
    unittest.main()
