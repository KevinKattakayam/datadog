import unittest

import m2a2_core_measure as measure


def sample(generated, *, scrape=None, queue=0, available=1, observed=None):
    scrape = (generated + 1) * 1_000_000_000 + 100_000_000 if scrape is None else scrape
    observed = scrape + 10_000_000 if observed is None else observed
    label = '{role="consumer"}'
    return {"status": "observed", "observed_unix_ns": observed,
            "metrics_scrape_unix_ns": scrape,
            "metrics": [f"processor_native_queue_sample_available{label} {available}",
                        f"processor_native_queue_sample_unix_seconds{label} {generated}",
                        f"processor_native_queue_callback_unix_seconds{label} {generated+1}",
                        f"processor_native_queue_callback_delay_seconds{label} 1",
                        f"processor_native_queue_bytes{label} {queue}",
                        f"processor_native_queue_records{label} 0"]}


class CoreNativeCoverageTests(unittest.TestCase):
    def setUp(self):
        self.windows = [{"name": "active", "start_unix_ns": 100_000_000_000,
                         "end_unix_ns": 110_000_000_000}]

    def test_fresh_zero_is_valid_and_duplicate_scrapes_are_one_generation(self):
        rows = [sample(102, queue=0), sample(102, scrape=103_200_000_000,
                  observed=103_210_000_000, queue=0)]
        result = measure.evaluate_native_coverage(rows, self.windows)
        self.assertEqual(result["windows"][0]["distinct_generations"], 1)
        self.assertEqual(result["windows"][0]["observations"][0]["queue_bytes"], 0)
        self.assertEqual(result["windows"][0]["observations"][0]["scrapes"], 2)

    def test_fresh_positive_generation_and_final_window_delayed_scrape(self):
        final = sample(109, scrape=111_500_000_000, observed=111_510_000_000, queue=4096)
        result = measure.evaluate_native_coverage([final], self.windows)
        self.assertEqual(result["windows"][0]["observations"][0]["queue_bytes"], 4096)
        self.assertEqual(result["status"], "NATIVE_COVERAGE_PASS")

    def test_missing_scrapes_do_not_supply_coverage_or_invalidate_fresh_generations(self):
        missing = {"status": "waiting_for_processor", "observed_unix_ns": 104_000_000_000,
                   "metrics_scrape_unix_ns": None, "metrics": None}
        after_stop = dict(missing, observed_unix_ns=123_000_000_000)
        result = measure.evaluate_native_coverage([sample(102), missing, after_stop], self.windows)
        self.assertEqual(result["windows"][0]["distinct_generations"], 1)
        self.assertEqual(result["windows"][0]["invalid_or_unavailable_samples"], 1)
        with self.assertRaisesRegex(measure.CoreMeasurementError, "native_generation_missing"):
            measure.evaluate_native_coverage([missing], self.windows)
        invalid_clock = sample(102, observed=103_000_000_000)
        with self.assertRaisesRegex(measure.CoreMeasurementError, "resource_sample_clock_invalid"):
            measure.evaluate_native_coverage([invalid_clock], self.windows)

    def test_end_boundary_stale_unavailable_and_missing_generation_fail_coverage(self):
        for row in (sample(110), sample(101, scrape=140_000_000_000,
                        observed=140_100_000_000), sample(101, available=0)):
            with self.subTest(row=row["metrics"][1]):
                with self.assertRaises(measure.CoreMeasurementError):
                    measure.evaluate_native_coverage([row], self.windows)

    def test_malformed_metrics_clock_and_overlapping_windows_fail_closed(self):
        bad = sample(102)
        bad["metrics"].append(bad["metrics"][-1])
        with self.assertRaises(measure.CoreMeasurementError):
            measure.evaluate_native_coverage([bad], self.windows)
        with self.assertRaises(measure.CoreMeasurementError):
            measure.evaluate_native_coverage([sample(102)], [
                self.windows[0], {"name": "quiet", "start_unix_ns": 109_000_000_000,
                                  "end_unix_ns": 120_000_000_000}])

    def test_c2b_processor_tracks_registered_keys_after_drain_with_fixed_capacity(self):
        rows = [{"status": "observed", "metrics_scrape_unix_ns": 120_000_000_000,
                 "observed_unix_ns": 120_100_000_000,
                 "metrics": ["processor_detector_series_tracked 1024",
                             "processor_detector_series_capacity 100000",
                             "processor_detector_evictions_total 0"]}]
        report = measure.evaluate_detector_state(rows, 1024, drain_unix_ns=119_000_000_000)
        self.assertEqual(report["tracked_keys"], 1024)
        self.assertEqual(report["configured_capacity"], 100000)
        with self.assertRaises(measure.CoreMeasurementError):
            measure.evaluate_detector_state(rows, 1024, drain_unix_ns=121_000_000_000)
        bad = [{**rows[0], "metrics": ["processor_detector_series_tracked 1000",
                    "processor_detector_series_capacity 100000", "processor_detector_evictions_total 24"]}]
        with self.assertRaises(measure.CoreMeasurementError):
            measure.evaluate_detector_state(bad, 1024, drain_unix_ns=119_000_000_000)

    def test_post_drain_detector_state_rejects_missing_capacity_or_eviction_metrics(self):
        complete = {"status": "observed", "metrics_scrape_unix_ns": 120_000_000_000,
                    "observed_unix_ns": 120_100_000_000,
                    "metrics": ["processor_detector_series_tracked 1024",
                                "processor_detector_series_capacity 100000",
                                "processor_detector_evictions_total 0"]}
        for missing in ("processor_detector_series_capacity",
                        "processor_detector_evictions_total"):
            with self.subTest(missing=missing):
                row = {**complete, "metrics": [line for line in complete["metrics"]
                                                if not line.startswith(missing)]}
                with self.assertRaisesRegex(measure.CoreMeasurementError,
                                            "fresh_post_drain_detector_state_missing"):
                    measure.evaluate_detector_state([row], 1024, drain_unix_ns=119_000_000_000)


if __name__ == "__main__":
    unittest.main()
