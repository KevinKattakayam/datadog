#!/usr/bin/env python3
"""Run against one freshly initialized, disposable ClickHouse container."""
import json
import os
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[3]
CONTAINER = os.environ["DASHBOARD_TEST_CLICKHOUSE"]


def query(sql, user="default"):
    command = ["docker", "exec", "-i", CONTAINER, "clickhouse-client", "--user", user,
               "--multiquery", "--format", "JSONEachRow",
               "--output_format_json_quote_64bit_integers=0"]
    result = subprocess.run(command, input=sql, text=True, capture_output=True,
                            timeout=60)
    if result.returncode:
        raise RuntimeError(f"ClickHouse returned {result.returncode}: {result.stderr}")
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def panel_queries():
    paths = [ROOT / "infra/grafana/dashboards/historical.json",
             ROOT / "infra/grafana/dashboards/cardinality.json"]
    for path in paths:
        dashboard = json.loads(path.read_text())
        for panel in dashboard["panels"]:
            for target in panel.get("targets", []):
                if "rawSql" in target and "system.parts" not in target["rawSql"]:
                    yield panel["title"], target["rawSql"]


class DashboardReplayTest(unittest.TestCase):
    def test_source_replay_and_live_queries(self):
        query("SYSTEM STOP MERGES observability.metrics")
        query("""
          CREATE USER dashboard_a;
          CREATE USER dashboard_b;
          GRANT SELECT ON observability.metrics TO dashboard_a, dashboard_b;
          GRANT SELECT ON observability.alerts TO dashboard_a, dashboard_b;
          CREATE ROW POLICY da_metrics ON observability.metrics FOR SELECT
            USING tenant_id = 'tenant-a' TO dashboard_a;
          CREATE ROW POLICY db_metrics ON observability.metrics FOR SELECT
            USING tenant_id = 'tenant-b' TO dashboard_b;
          CREATE ROW POLICY da_alerts ON observability.alerts FOR SELECT
            USING tenant_id = 'tenant-a' TO dashboard_a;
          CREATE ROW POLICY db_alerts ON observability.alerts FOR SELECT
            USING tenant_id = 'tenant-b' TO dashboard_b;
          INSERT INTO observability.metrics
            (ts,tenant_id,name,host,value,unit,tags,kafka_partition,kafka_offset)
          SELECT now64(3),'tenant-a','dashboard.fixture','host-a',number+1,
            'count',map('fixture','yes'),0,number FROM numbers(10);
          INSERT INTO observability.metrics
            (ts,tenant_id,name,host,value,unit,tags,kafka_partition,kafka_offset)
          SELECT now64(3),'tenant-b','dashboard.fixture','host-b',100,
            'count',map('fixture','other'),0,0;
          INSERT INTO observability.alerts
            (ts,tenant_id,metric_name,host,value,anomaly_score,detector_type,
             severity,tags,kafka_partition,kafka_offset)
          SELECT now64(3),'tenant-a','dashboard.fixture','host-a',1,1,'test',
                 'warning',map('fixture','yes'),0,0;
        """)

        def scalar(sql, user="dashboard_a"):
            return next(iter(query(sql, user)[0].values()))

        def totals():
            return query("SELECT count() AS n, sum(value) AS s FROM observability.metrics FINAL",
                         "dashboard_a")[0]

        def grouped(grain):
            return query(f"SELECT toStartOf{grain}(ts) AS period, count() AS n, "
                         f"sum(value) AS s FROM observability.metrics FINAL GROUP BY period",
                         "dashboard_a")

        def panels(user):
            return {title: query(sql, user) for title, sql in panel_queries()}

        self.assertEqual(totals(), {"n": 10, "s": 55})
        self.assertEqual(query("SELECT count() AS n FROM observability.metrics")[0]["n"], 11)
        self.assertEqual(scalar("SELECT sum(value) AS s FROM observability.metrics FINAL", "dashboard_b"), 100)
        self.assertEqual(scalar("SELECT count() AS n FROM observability.metrics FINAL WHERE tenant_id='tenant-b'"), 0)
        self.assertEqual(scalar("SELECT count() AS n FROM observability.metrics FINAL WHERE tenant_id='tenant-a'", "dashboard_b"), 0)
        before_a, before_b = panels("dashboard_a"), panels("dashboard_b")
        hour_before, day_before = grouped("Hour"), grouped("Day")
        self.assertEqual(sum(row["n"] for row in hour_before), 10)
        self.assertEqual(sum(row["s"] for row in hour_before), 55)
        self.assertEqual(sum(row["n"] for row in day_before), 10)
        self.assertEqual(sum(row["s"] for row in day_before), 55)
        self.assertEqual(sum(row["alert_count"] for row in before_a["Alerts Timeline"]), 1)
        self.assertEqual(before_b["Alerts Timeline"], [])

        query("INSERT INTO observability.metrics SELECT * FROM observability.metrics FINAL "
              "WHERE tenant_id='tenant-a' AND name='dashboard.fixture'")
        self.assertEqual(query("SELECT count() AS n FROM observability.metrics")[0]["n"], 21)
        self.assertEqual(totals(), {"n": 10, "s": 55})
        self.assertEqual(grouped("Hour"), hour_before)
        self.assertEqual(grouped("Day"), day_before)
        self.assertEqual(panels("dashboard_a"), before_a)
        self.assertEqual(panels("dashboard_b"), before_b)
        # The old insertion-triggered rollup remains inflated and is not a
        # source for the corrected dashboards.
        self.assertEqual(scalar("SELECT countMerge(sample_count) AS n FROM observability.metrics_hourly "
                                "WHERE tenant_id='tenant-a'", "default"), 20)

        query("INSERT INTO observability.metrics "
              "(ts,tenant_id,name,host,value,unit,tags,kafka_partition,kafka_offset) "
              "SELECT now64(3),'tenant-a','dashboard.fixture','host-a',11,'count',"
              "map('fixture','yes'),0,10")
        self.assertEqual(query("SELECT count() AS n FROM observability.metrics")[0]["n"], 22)
        self.assertEqual(totals(), {"n": 11, "s": 66})
        self.assertEqual(sum(row["n"] for row in grouped("Hour")), 11)
        self.assertEqual(sum(row["s"] for row in grouped("Hour")), 66)
        self.assertEqual(sum(row["n"] for row in grouped("Day")), 11)
        self.assertEqual(sum(row["s"] for row in grouped("Day")), 66)
        self.assertEqual(panels("dashboard_b"), before_b)
        self.assertEqual(panels("dashboard_a")["Total Metrics Stored (ClickHouse)"][0]["total"], 11)
        print("tenant-a logical count/sum: 10/55 -> 10/55 -> 11/66; "
              "physical rows across both tenants: 11 -> 21 -> 22")


if __name__ == "__main__":
    unittest.main(verbosity=2)
