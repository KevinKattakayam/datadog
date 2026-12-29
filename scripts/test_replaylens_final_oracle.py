import copy
import unittest

from replaylens_final_oracle import EvidenceError, reconcile


class ReplayEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.generation = "kafka-id:" + "a" * 32
        self.requests = [dict(tenant="a", name="fixture", timestamp_ms=1700000000000 + 1000 * i,
                              value=i, host="h", unit="count", tags={"source": "a"}, acknowledged=True) for i in range(1, 11)]
        self.requests.append(dict(tenant="b", name="control", timestamp_ms=1700000000000,
                                  value=100, host="h", unit="count", tags={"source": "b"}, acknowledged=True))
        self.requests.append(dict(tenant="a", name="fixture", timestamp_ms=1700000011000,
                                  value=11, host="h", unit="count", tags={"source": "a"}, acknowledged=True))
        # Use two partitions to ensure a partition-zero-only observer cannot pass.
        self.broker = [dict(r, topic="raw", topic_uuid=self.generation, partition=i % 2, offset=i // 2)
                       for i, r in enumerate(self.requests)]
        self.baseline = copy.deepcopy(self.broker[:11])
        self.replay = copy.deepcopy(self.baseline + self.broker[:10])
        self.after = copy.deepcopy(self.replay + self.broker[11:])
        def frontier(p, end, committed):
            return dict(topic="raw", topic_uuid=self.generation, partition=p, committed_next=committed,
                        start_offset=0, end_offset=end)
        initial = [frontier(0, 6, 6), frontier(1, 5, 5), frontier(2, 0, None)]
        final = [frontier(0, 6, 6), frontier(1, 6, 6), frontier(2, 0, None)]
        self.frontiers = {"baseline": initial, "replay": copy.deepcopy(initial), "after_new": final}

    def check(self):
        return reconcile(self.requests, self.broker, self.baseline, self.replay, self.after,
                         self.frontiers, topic="raw", topic_uuid=self.generation, tenant_a="a", tenant_b="b")

    def test_membership_and_replay(self):
        result = self.check()
        self.assertEqual(result["baseline"], {"count": 10, "sum": 55, "average": 5.5,
                                             "minimum": 1, "maximum": 10})
        self.assertEqual(result["after_replay"], result["baseline"])
        self.assertEqual(result["after_new"], {"count": 11, "sum": 66, "average": 6,
                                              "minimum": 1, "maximum": 11})
        self.assertEqual(result["physical_rows"], {"baseline": 11, "after_replay": 21, "after_new": 22})

    def test_missing_broker_source(self):
        self.broker.pop()
        with self.assertRaises(EvidenceError):
            self.check()

    def test_no_proven_replay(self):
        self.replay = self.baseline
        with self.assertRaises(EvidenceError):
            self.check()

    def test_conflict_or_wrong_generation(self):
        self.replay[0]["value"] = 999
        with self.assertRaises(EvidenceError):
            self.check()
        self.replay[0]["value"] = 1
        self.broker[0]["topic_uuid"] = "other"
        with self.assertRaises(EvidenceError):
            self.check()

    def test_duplicate_broker_coordinate_or_lagging_frontier(self):
        self.broker[1]["partition"] = self.broker[0]["partition"]
        self.broker[1]["offset"] = self.broker[0]["offset"]
        with self.assertRaises(EvidenceError):
            self.check()
        self.setUp()
        self.frontiers["after_new"][0]["committed_next"] = 5
        with self.assertRaises(EvidenceError):
            self.check()

    def test_unacknowledged_or_wrong_tenant(self):
        self.requests[0]["acknowledged"] = False
        with self.assertRaises(EvidenceError):
            self.check()
        self.setUp()
        self.after[-1]["tenant"] = "b"
        with self.assertRaises(EvidenceError):
            self.check()

    def test_missing_catalog_and_unexpected_record(self):
        self.frontiers["replay"].pop()
        with self.assertRaises(EvidenceError):
            self.check()
        self.setUp()
        self.after.append(dict(self.after[0], offset=99))
        with self.assertRaises(EvidenceError):
            self.check()

    def test_incomplete_frontiers_and_oversized_interval(self):
        del self.frontiers["baseline"]
        with self.assertRaises(EvidenceError):
            self.check()
        self.setUp()
        self.frontiers["baseline"][2]["end_offset"] = 10**12
        with self.assertRaises(EvidenceError):
            self.check()

    def test_metric_dimensions_and_control_replay(self):
        self.replay[0]["host"] = "other"
        with self.assertRaises(EvidenceError):
            self.check()
        self.setUp()
        # A control record in a reset partition may also be reprocessed.
        self.replay.append(copy.deepcopy(self.broker[10]))
        self.after.append(copy.deepcopy(self.broker[10]))
        self.assertEqual(self.check()["after_new"]["sum"], 66)


if __name__ == "__main__":
    unittest.main()
