import copy
import unittest

from replaylens_final_dashboard import DashboardEvidenceError, rows, verify


TOTAL = "Total Metrics Stored (ClickHouse)"
VOLUME = "Metrics Volume — 90 Day Trend (Hourly)"
CARD = "Top metric series by tenant (24h estimate)"
ALERT = "Alerts Timeline"


def response(data):
    if not data:
        return {"results": {"A": {"status": 200, "frames": []}}}
    fields = list(data[0])
    return {"results": {"A": {"status": 200, "frames": [{"schema": {"fields": [{"name": f} for f in fields]},
                         "data": {"values": [[row[f] for row in data] for f in fields]}}]}}}


def stage(tenant, count, total, avg, minimum, maximum):
    return {"summary": response([dict(count=count, sum=total, average=avg, minimum=minimum, maximum=maximum)]),
            "hourly": response([dict(count=count, sum=total)]), "daily": response([dict(count=count, sum=total)]),
            "panels": {TOTAL: response([dict(total=count)]), VOLUME: response([dict(time=1, volume=count)]),
                       CARD: response([dict(tenant_id=tenant, name="metric", approx_hosts=1,
                                            approx_tag_combinations=1, estimated_payload_bytes=count * 10)]),
                       ALERT: response([])}}


class DashboardTest(unittest.TestCase):
    def setUp(self):
        first = stage("a", 10, 55, 5.5, 1, 10)
        self.a = {"baseline": first, "replay": copy.deepcopy(first),
                  "after_new": stage("a", 11, 66, 6, 1, 11)}
        b = stage("b", 1, 100, 100, 100, 100)
        self.b = {"baseline": b, "replay": copy.deepcopy(b), "after_new": copy.deepcopy(b)}

    def test_valid_frames(self):
        self.assertTrue(verify(self.a, self.b)["replay_panels_unchanged"])

    def test_missing_or_failed_query(self):
        del self.a["replay"]["hourly"]
        with self.assertRaises(DashboardEvidenceError):
            verify(self.a, self.b)
        self.setUp()
        self.a["replay"]["panels"][ALERT] = {"results": {"A": {"status": 500, "error": "failed"}}}
        with self.assertRaises(DashboardEvidenceError):
            verify(self.a, self.b)

    def test_inflation_and_tenant_change_rejected(self):
        self.a["replay"]["panels"][TOTAL] = response([dict(total=20)])
        with self.assertRaises(DashboardEvidenceError):
            verify(self.a, self.b)
        self.setUp()
        self.b["after_new"]["panels"][TOTAL] = response([dict(total=2)])
        with self.assertRaises(DashboardEvidenceError):
            verify(self.a, self.b)

    def test_bad_frames(self):
        with self.assertRaises(DashboardEvidenceError):
            rows({"results": {"A": {"status": 200, "frames": [{"schema": {"fields": [{"name": "a"}]},
                                               "data": {"values": []}}]}}})
        with self.assertRaises(DashboardEvidenceError):
            rows({"results": {"A": {"status": 200}}})


if __name__ == "__main__":
    unittest.main()
