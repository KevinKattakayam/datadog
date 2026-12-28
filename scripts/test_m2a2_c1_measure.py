"""Focused deterministic tests for C1 measurement invariants.

All inputs in this module are synthetic test data and are never runtime evidence.
"""
import unittest
import base64
import copy
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from m2a2_c1_measure import (_outcome, _offer_window_counts,
                             _validate_host_sample, InvalidEvidence)
from m2a2_c1_schedule import generate, schedule
from m2a2_c1_oracle import reconcile
from m2a2_c1_process_cleanup import verify_task_process_cleanup
from test_m2a2_c1_oracle import build_fixture, compact, REV

ROOT = Path(__file__).resolve().parents[1]
START_UNIX = 1_800_000_000
START_MONO = 1000.0


def digest(data):
    return hashlib.sha256(data).hexdigest()


def write_json(path, value):
    path.write_bytes(compact(value) + b"\n")


def _metric_rows(second, arm):
    generated = START_UNIX + (second // 2) * 2
    active_burst = any(start <= second < start + 10 for start in (0, 20, 40, 60))
    queue = 4096 if arm == "burst" and active_burst else 0
    lines = []
    for role in ("consumer", "alerts", "dlq"):
        label = f'{{role="{role}"}}'
        for name, value in (("sample_available", 1), ("sample_unix_seconds", generated),
                            ("callback_unix_seconds", generated), ("callback_delay_seconds", 0),
                            ("bytes", queue if role == "consumer" else 0),
                            ("records", 4 if queue and role == "consumer" else 0)):
            lines.append(f"processor_native_queue_{name}{label} {value}")
    for category in ("batch", "detector", "flush_clones"):
        label = f'{{category="{category}"}}'
        for name, value in (("available", 1), ("bytes", 64), ("peak_bytes", 96), ("samples_total", 1)):
            lines.append(f"processor_owned_estimate_{name}{label} {value}")
    for name, value in (("processor_logical_buffered_payload_bytes", 128),
                        ("processor_logical_buffered_payload_peak_bytes", 256),
                        ("processor_detector_series_tracked", 4),
                        ("processor_clickhouse_requests_started_total", second + 1),
                        ("processor_clickhouse_request_failures_total", 0),
                        ("processor_clickhouse_timeouts_total", 0),
                        ("processor_clickhouse_inflight_requests", 0),
                        ("processor_clickhouse_peak_inflight_requests", 1),
                        ("processor_clickhouse_write_duration_seconds_sum", (second + 1) * .01),
                        ("processor_clickhouse_write_duration_seconds_count", second + 1)):
        lines.append(f"{name} {value}")
    return lines


def build_measurement_arm(root, arm):
    """Build full retained synthetic C1 evidence. Test data only."""
    build_fixture(root, arm=arm)
    manifest = json.loads((root / "manifest.json").read_text())
    task = manifest["task_id"]
    run_id = manifest["run"]
    # Existing independent correctness fixture is evaluated as its own oracle.
    write_json(root / "reconciliation.json", reconcile(root))
    harness_names = ("scripts/m2a2_c1_fixture.py", "scripts/m2a2_c1_schedule.py",
                     "scripts/m2a2_c1_infra.sh", "scripts/m2_resource_sample.py",
                     "ingestor/cmd/kafkaready/main.go",
                     "scripts/m2_resource_evidence.py", "scripts/run_bounded.py",
                     "scripts/resource_preflight.py", "scripts/m2a2_c1_workflow_gate.py",
                     "scripts/m2a2_c1_process_cleanup.py",
                     "scripts/m2a2_c1_container_cleanup.py",
                     "scripts/m2a2_c1_manifest_config.json")
    harness = {name: digest((ROOT / name).read_bytes()) for name in harness_names}
    anchor_unix = START_UNIX * 1_000_000_000
    anchor_mono = int(START_MONO * 1_000_000_000)
    outcome = json.loads((root / "outcome.json").read_text())
    outcome.update(status="FIXTURE_COMPLETE_UNRECONCILED", cleanup="PASS",
                   schedule_elapsed_seconds=80.0,
                   schedule_clock_anchor={"unix_ns": anchor_unix,
                                          "monotonic_ns": anchor_mono,
                                          "uncertainty_ns": 1000},
                   harness_sha256=harness,
                   stages=[{"name": name, "status": "PASS"} for name in
                           ("admission", "manifest", "task", "services", "readiness",
                            "clients", "sampler", "offer", "drain", "capture", "sampler_shutdown")])
    write_json(root / "outcome.json", outcome)
    write_json(root / "resource-admission.json", {"profile": "m2a2-c1", "admitted": True,
                                                    "exit_code": 0})
    offers = json.loads((root / "offer-receipts.json").read_text())
    offers["start_monotonic"] = START_MONO
    for index, row in enumerate(offers["receipts"]):
        scheduled = START_MONO + schedule(arm)[index]
        row.update(scheduled_monotonic=scheduled, offered_monotonic=scheduled,
                   completed_monotonic=scheduled + .001)
    write_json(root / "offer-receipts.json", offers)
    binary_path = str(Path(sys.executable).resolve())
    binary_sha = digest(Path(binary_path).read_bytes())
    for role, cap in (("ingestor", 128), ("processor", 384), ("sampler", 64)):
        launch = {"task_id": task, "role": role, "binary": binary_path,
                  "binary_sha256": binary_sha, "timeout_seconds": 910 if role == "sampler" else 420,
                  "address_space_gib": 1 if role == "sampler" else 2,
                  "process_group_rss_ceiling_mib": cap, "reserve_gib": 2}
        if role == "processor":
            fixed = {"ledger_v2": True, "trusted_writer_acl_verified": True,
                     "expected_generation_fence": True, "native_statistics_interval_ms": 2000,
                     "clickhouse_max_inflight_requests": 1, "batch_size_records": 1000,
                     "batch_max_bytes": 8388608, "flush_interval_ms": 500, "metrics_port": 19194}
            launch.update(fixed_config=fixed,
                          fixed_config_sha256=digest(json.dumps(fixed, sort_keys=True,
                                                                separators=(",", ":")).encode()),
                          task_topic=task + ".raw", task_group=task + ".group",
                          expected_topic_generation="kafka-id:" + "0" * 32)
        if role == "sampler":
            sampler_source = ROOT / "scripts/m2_resource_sample.py"
            launch["sampling_config"] = {"interval_seconds": 1.0,
                "maximum_observation_seconds": 900,
                "metrics_endpoint": "http://127.0.0.1:19194/metrics",
                "host_resource_scope": "host-wide", "sampler_source": str(sampler_source),
                "sampler_source_sha256": digest(sampler_source.read_bytes())}
        write_json(root / f"{role}-launch.json", launch)
        runner = {"command": [binary_path], "peak_process_group_rss_bytes": 20 << 20,
                  "exit_code": 0 if role == "sampler" else -15,
                  "stop_reason": None if role == "sampler" else "signal 15"}
        (root / f"{role}.log").write_text(json.dumps(runner) + "\n")
    processor_identity = json.loads((root / "processor-identity.json").read_text())
    processor_status = json.loads((root / "processor-runner-status.json").read_text())
    sampler_status_lifecycle = {"monitor_pid": 321, "group_id": 654, "group_stopped": True}
    write_json(root / "sampler-identity.json", {"task_id": task, "role": "sampler",
        "monitor_pid": 321, "monitor_start_ticks": "10", "status_file": "/tmp/"+task+"/sampler-runner-status.json"})
    write_json(root / "sampler-runner-status.json", sampler_status_lifecycle)
    synthetic_proc = root / "synthetic-proc-table"
    synthetic_proc.mkdir()
    cleanup_receipt = verify_task_process_cleanup(root, root, task, proc_root=synthetic_proc)
    if cleanup_receipt["verified"] is not True:
        raise AssertionError(f"synthetic cleanup evidence failed verification: {cleanup_receipt['reasons']}")
    samples = []
    for second in range(81):
        observed = anchor_unix + second * 1_000_000_000
        group = {"monitor_pid": processor_identity["monitor_pid"],
                 "group_id": processor_status["group_id"], "members": 1,
                 "rss_bytes": 32 << 20, "cpu_seconds": 1.0 + second * .01,
                 "rss_unavailable_reason": None,
                 "cgroup": {"memory_current": 64 << 20, "memory_peak": 80 << 20,
                            "shared_with_sampler": True,
                            "memory_events": {"max": 0, "oom": 0, "oom_kill": 0}}}
        samples.append({"observed_unix_ns": observed, "status": "observed", "groups": [group],
                        "metrics": _metric_rows(second, arm), "metrics_scrape_unix_ns": observed,
                        "host_resources": {"mem_available_bytes": 4 << 30, "swap_total_bytes": 0,
                          "swap_free_bytes": 0, "swap_used_bytes": 0,
                          "memory_pressure": {"some": {"avg10": 0.0, "total_us": second},
                                              "full": {"avg10": 0.0, "total_us": 0}}}})
    (root / "resource-samples.jsonl").write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in samples))
    write_json(root / "sampler-status.json", {"reason": "stop_file", "samples": len(samples),
        "ended_unix_ns": anchor_unix + 82_000_000_000, "error_type": None})
    drain = json.loads((root / "drain-result.json").read_text())
    drain.update(drain_started_unix_ns=anchor_unix + 81_000_000_000,
                 completed_unix_ns=anchor_unix + 82_000_000_000, drained=True)
    write_json(root / "drain-result.json", drain)
    drain_rows = [
        {"monotonic": 2000.0, "committed_next_offset": 0, "log_end_next_offset": 1600,
         "physical_attempts": 1600, "distinct_sources": 0, "processor": processor_status},
        {"monotonic": 2001.0, "committed_next_offset": 1600, "log_end_next_offset": 1600,
         "physical_attempts": 1600, "distinct_sources": 1600, "processor": processor_status},
    ]
    (root / "drain-observations.jsonl").write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in drain_rows))
    cap = 768 * 1024 * 1024
    for suffix in ("kafka", "ch"):
        name=f"{task}-{suffix}"
        before={"id":"a"*64,"name":"/"+name,"task":task,"status":"running",
                "exit_code":0,"oom_killed":False,"memory":cap,
                "memory_swap":cap,"pids_limit":256}
        after={**before,"status":"exited","exit_code":143}
        write_json(root / f"{name}-cleanup.json",{"version":1,"task_id":task,
            "container_name":name,"before":before,"after":after,"stop_attempted":True,
            "stop_exit_code":0,"remove_exit_code":0,"memory_capture":"observed",
            "removed_verified":True,"error_category":None})
        (root / f"{name}-last-live-memory.txt").write_text(
            f"{64 << 20}\nmax 0\noom 0\noom_kill 0\n0\n")
    (root / "synthetic-test-data.json").write_text(json.dumps({"synthetic": True, "arm": arm}) + "\n")
    return root


class C1MeasurementPrimitiveTests(unittest.TestCase):
    def test_failure_precedes_missing_coverage_and_admission(self):
        self.assertEqual("FAIL", _outcome({}, hard_fail=["resource cap"],
                                            gaps=["sample coverage"], blocked=True))

    def test_admission_block_is_distinct_from_incomplete_measurement(self):
        self.assertEqual("BLOCKED", _outcome({}, hard_fail=[], gaps=[], blocked=True))
        self.assertEqual("INCONCLUSIVE", _outcome({}, hard_fail=[], gaps=["coverage"]))

    def test_registered_schedules_have_exact_window_counts(self):
        steady = schedule("steady")
        burst = schedule("burst")
        self.assertEqual([200] * 8, _offer_window_counts("steady", steady))
        self.assertEqual([400, 0, 400, 0, 400, 0, 400, 0],
                         _offer_window_counts("burst", burst))

    def test_registered_synthetic_population_is_full_size_and_matched(self):
        # Explicit synthetic test data: this asserts population generation, not
        # runtime feasibility or a production measurement.
        steady = generate("Ab12Cd", 1_800_000_000, now=1_800_000_000)
        burst = generate("Ab12Cd", 1_800_000_000, now=1_800_000_000)
        self.assertEqual(1600, len(steady["records"]))
        self.assertEqual(steady["records"], burst["records"])
        self.assertLess(max(schedule("steady")), 80)
        self.assertLess(max(schedule("burst")), 80)

    def test_host_resource_schema_and_shared_host_scope(self):
        sample = {"mem_available_bytes": 3 << 30, "swap_total_bytes": 0,
                  "swap_free_bytes": 0, "swap_used_bytes": 0,
                  "memory_pressure": {"some": {"avg10": 0.0, "total_us": 0},
                                      "full": {"avg10": 0.0, "total_us": 0}}}
        self.assertEqual(3 << 30, _validate_host_sample(sample)["mem_available_bytes"])
        sample["swap_used_bytes"] = 1
        with self.assertRaises(InvalidEvidence):
            _validate_host_sample(sample)


class C1FullMeasurementEvidenceTests(unittest.TestCase):
    """End-to-end evaluator tests over full-size synthetic evidence packages."""
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="c1-measurement-synthetic-")
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_full_size_steady_and_burst_arms_pass_real_evaluator(self):
        from m2a2_c1_measure import evaluate_arm
        for arm in ("steady", "burst"):
            package = build_measurement_arm(self.root / arm, arm)
            result = evaluate_arm(package)
            self.assertEqual("PASS", result["measurement_outcome"], result["reasons"])
            self.assertEqual(1600, result["stimulus"]["offered_count"])
            self.assertEqual(1600, result["measurements"]["durable_membership_count"])
            self.assertEqual(81, result["coverage"]["qualifying_process_samples"])
            self.assertEqual([True], result["measurements"]["cgroup"]["scope_shared_with_sampler"])

    def test_registered_workflow_gate_digest_is_required_by_measurement_provenance(self):
        from m2a2_c1_measure import evaluate_arm
        package = build_measurement_arm(self.root / "steady", "steady")
        outcome_path = package / "outcome.json"
        outcome = json.loads(outcome_path.read_text())
        outcome["harness_sha256"].pop("scripts/m2a2_c1_workflow_gate.py")
        write_json(outcome_path, outcome)
        result = evaluate_arm(package)
        self.assertEqual("FAIL", result["measurement_outcome"])
        self.assertIn("harness provenance inventory", result["reasons"][0])

    def test_production_recorder_and_synthetic_inventory_match_independent_evaluator(self):
        from m2a2_c1_fixture import ProductionAdapter
        from m2a2_c1_measure import REQUIRED_HARNESS
        args = type("Args", (), {"manifest_config": ROOT / "scripts/m2a2_c1_manifest_config.json"})()
        recorder = ProductionAdapter(args)
        recorded = self.root / "recorded"
        recorded.mkdir()
        recorder.write_outcome(recorded, {"task_id": "m2a2-c1-steady-ci.Abc123", "arm": "steady"})
        actual = json.loads((recorded / "outcome.json").read_text())["harness_sha256"]
        synthetic = build_measurement_arm(self.root / "synthetic", "steady")
        synthetic_hashes = json.loads((synthetic / "outcome.json").read_text())["harness_sha256"]
        self.assertEqual(REQUIRED_HARNESS, set(actual))
        self.assertEqual(actual, synthetic_hashes)
        self.assertEqual(digest((ROOT / "ingestor/cmd/kafkaready/main.go").read_bytes()),
                         actual["ingestor/cmd/kafkaready/main.go"])

    def test_readiness_source_provenance_rejects_missing_stale_and_extra_entries(self):
        from m2a2_c1_measure import evaluate_arm
        source = "ingestor/cmd/kafkaready/main.go"
        for case in ("missing", "stale", "extra"):
            with self.subTest(case=case):
                package = build_measurement_arm(self.root / case, "steady")
                path = package / "outcome.json"
                outcome = json.loads(path.read_text())
                if case == "missing":
                    del outcome["harness_sha256"][source]
                elif case == "stale":
                    outcome["harness_sha256"][source] = "0" * 64
                else:
                    outcome["harness_sha256"]["scripts/unregistered.py"] = "0" * 64
                write_json(path, outcome)
                result = evaluate_arm(package)
                self.assertEqual("FAIL", result["measurement_outcome"])
                self.assertIn("harness", result["reasons"][0])

    def test_full_size_matched_pair_cli_and_repeated_reports_are_deterministic(self):
        steady = build_measurement_arm(self.root / "steady", "steady")
        burst = build_measurement_arm(self.root / "burst", "burst")
        arm_report = self.root / "arm-report.json"
        arm_cmd = [sys.executable, str(ROOT / "scripts/m2a2_c1_measure.py"), "arm",
                   str(steady), "--output", str(arm_report)]
        first = subprocess.run(arm_cmd, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(0, first.returncode, first.stderr + first.stdout)
        one = arm_report.read_bytes()
        second = subprocess.run(arm_cmd, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(0, second.returncode, second.stderr + second.stdout)
        self.assertEqual(one, arm_report.read_bytes())
        pair_report = self.root / "pair-report.json"
        pair_cmd = [sys.executable, str(ROOT / "scripts/m2a2_c1_measure.py"), "pair",
                    str(steady), str(burst), "--output", str(pair_report)]
        pair_run = subprocess.run(pair_cmd, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(0, pair_run.returncode, pair_run.stderr + pair_run.stdout)
        pair = json.loads(pair_report.read_text())
        self.assertEqual("FEASIBLE", pair["calibration_outcome"], pair["reasons"])
        self.assertEqual("NOT_ACCEPTED", pair["overall_m2a2_acceptance"])
        self.assertEqual(0, pair["comparison"]["formal_repetitions_contributed"])
        pair_bytes = pair_report.read_bytes()
        pair_again = subprocess.run(pair_cmd, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(0, pair_again.returncode, pair_again.stderr + pair_again.stdout)
        self.assertEqual(pair_bytes, pair_report.read_bytes())

    def test_genuine_zero_native_queue_is_valid_in_steady(self):
        from m2a2_c1_measure import evaluate_arm
        package = build_measurement_arm(self.root / "steady", "steady")
        result = evaluate_arm(package)
        self.assertEqual("PASS", result["measurement_outcome"], result["reasons"])
        self.assertEqual(81, result["measurements"]["native_queue"]["consumer"]["fresh_zero_observations"])


class C1MeasurementNegativeMatrix(unittest.TestCase):
    """Mutation regressions start from complete synthetic 1,600-ID packages."""
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="c1-measurement-matrix-")
        cls.base = Path(cls.temp.name)
        cls.steady = build_measurement_arm(cls.base / "steady-base", "steady")
        cls.burst = build_measurement_arm(cls.base / "burst-base", "burst")

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def package(self, arm="steady"):
        source = self.steady if arm == "steady" else self.burst
        target = self.base / f"case-{arm}-{len(list(self.base.glob('case-*')))}"
        shutil.copytree(source, target)
        return target

    @staticmethod
    def rows(path):
        return [json.loads(line) for line in path.read_text().splitlines()]

    @staticmethod
    def save_rows(path, rows):
        path.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in rows))

    def test_cleanup_receipt_is_bound_to_registered_process_and_status_records(self):
        from m2a2_c1_measure import evaluate_arm
        cases = []
        p = self.package()
        receipt = json.loads((p / "host-process-cleanup.json").read_text())
        receipt["verified"] = False
        write_json(p / "host-process-cleanup.json", receipt)
        cases.append(("verification false", p))

        p = self.package()
        receipt = json.loads((p / "host-process-cleanup.json").read_text())
        receipt["processes"] = receipt["processes"][:-1]
        write_json(p / "host-process-cleanup.json", receipt)
        cases.append(("missing role result", p))

        p = self.package()
        registrations = (p / "host-process-registered.tsv")
        registrations.write_text("".join(registrations.read_text().splitlines(keepends=True)[1:]))
        cases.append(("missing registration line", p))

        p = self.package()
        (p / "sampler-runner-status.json").unlink()
        cases.append(("missing sampler status", p))

        p = self.package()
        (p / "host-process-cleanup.json").unlink()
        cases.append(("missing cleanup receipt", p))

        p = self.package()
        (p / "host-process-cleanup.json").write_text("{not-json\n")
        cases.append(("malformed cleanup receipt", p))

        for label, package in cases:
            with self.subTest(case=label):
                result = evaluate_arm(package)
                self.assertEqual("FAIL", result["measurement_outcome"], result["reasons"])

    def test_measurement_and_stimulus_mutation_matrix(self):
        from m2a2_c1_measure import evaluate_arm
        cases = []

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        for row in rows:
            for line_index, line in enumerate(row["metrics"]):
                if line.startswith('processor_native_queue_sample_unix_seconds{role="consumer"}'):
                    row["metrics"][line_index] = f'processor_native_queue_sample_unix_seconds{{role="consumer"}} {START_UNIX-60}'
                elif line.startswith('processor_native_queue_callback_unix_seconds{role="consumer"}'):
                    row["metrics"][line_index] = f'processor_native_queue_callback_unix_seconds{{role="consumer"}} {START_UNIX-60}'
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("stale native statistics", p, "INCONCLUSIVE"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        for row in rows:
            updated = []
            for line in row["metrics"]:
                if 'role="consumer"' in line and any(part in line for part in
                    ("sample_unix_seconds", "callback_unix_seconds")):
                    line = line.rsplit(" ", 1)[0] + f" {START_UNIX}"
                if 'role="consumer"' in line and "callback_delay_seconds" in line:
                    line = line.rsplit(" ", 1)[0] + " 0"
                updated.append(line)
            row["metrics"] = updated
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("repeated native generation", p, "INCONCLUSIVE"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")[30:]
        self.save_rows(p / "resource-samples.jsonl", rows)
        status = json.loads((p / "sampler-status.json").read_text()); status["samples"] = len(rows)
        write_json(p / "sampler-status.json", status)
        cases.append(("missing qualifying samples", p, "INCONCLUSIVE"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        rows[1]["groups"][0]["group_id"] += 1
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("unverified process identity", p, "FAIL"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        group = rows[1]["groups"][0]
        group.update(rss_bytes=None, cpu_seconds=None, rss_unavailable_reason="group_disappeared",
                     ownership_verified=True, members=0)
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("verified process disappearance", p, "PASS"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl"); rows[1], rows[2] = rows[2], rows[1]
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("invalid timestamp ordering", p, "FAIL"))

        p = self.package(); outcome = json.loads((p / "outcome.json").read_text()); outcome.pop("schedule_clock_anchor")
        write_json(p / "outcome.json", outcome)
        # Harness hashes in outcome are unchanged; absent alignment is a gap.
        cases.append(("missing observation window", p, "INCONCLUSIVE"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        for row in rows:
            row["metrics"] = [line.replace("processor_logical_buffered_payload_bytes 128",
                                            "processor_logical_buffered_payload_bytes 0") for line in row["metrics"]]
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("zero amplification denominator", p, "PASS"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        # The categories deliberately overlap at the same value; the evaluator
        # reports each category independently and never sums them.
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("overlapping accounting categories", p, "PASS"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        rows[0]["groups"][0]["cgroup"]["shared_with_sampler"] = True
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("shared cgroup scope", p, "PASS"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        rows[-1]["metrics"] = [line.replace("processor_clickhouse_write_duration_seconds_sum 0.81",
                                             "processor_clickhouse_write_duration_seconds_sum 0.001")
                                for line in rows[-1]["metrics"]]
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("invalid ClickHouse duration counter", p, "FAIL"))

        p = self.package("burst"); rows = self.rows(p / "resource-samples.jsonl")
        rows = [{**row, "metrics": [line.rsplit(" ", 1)[0] + " 0"
                 if line.startswith('processor_native_queue_bytes{role="consumer"}') else line
                 for line in row["metrics"]]} for row in rows]
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("burst has valid zero native occupancy", p, "PASS"))

        for window_start, label in ((20, "missing active window"), (30, "missing quiet window")):
            p = self.package("burst"); rows = self.rows(p / "resource-samples.jsonl")
            for second in range(window_start, window_start + 10):
                rows[second]["metrics"] = [line.rsplit(" ", 1)[0] + " 0"
                    if line.startswith('processor_native_queue_sample_available{role="consumer"}') else line
                    for line in rows[second]["metrics"]]
            self.save_rows(p / "resource-samples.jsonl", rows)
            cases.append((label, p, "INCONCLUSIVE"))

        p = self.package("burst"); offers = json.loads((p / "offer-receipts.json").read_text())
        offers["receipts"][0]["offered_monotonic"] = offers["receipts"][0]["scheduled_monotonic"] + .3
        write_json(p / "offer-receipts.json", offers)
        cases.append(("sender lateness exceeds threshold", p, "FAIL"))

        p = self.package("burst"); offers = json.loads((p / "offer-receipts.json").read_text())
        offers["receipts"][400]["scheduled_offset_seconds"] = 10.0
        offers["receipts"][400]["scheduled_monotonic"] = offers["start_monotonic"] + 10.0
        offers["receipts"][400]["offered_monotonic"] = offers["start_monotonic"] + 10.0
        offers["receipts"][400]["completed_monotonic"] = offers["start_monotonic"] + 10.001
        write_json(p / "offer-receipts.json", offers)
        cases.append(("offer in prohibited quiet interval", p, "FAIL"))

        p = self.package("steady"); offers = json.loads((p / "offer-receipts.json").read_text())
        for row in offers["receipts"][:10]:
            row["offered_monotonic"] += 10.0
            row["completed_monotonic"] += 10.0
        write_json(p / "offer-receipts.json", offers)
        cases.append(("incorrect observed offer-window counts", p, "FAIL"))

        p = self.package(); offers = json.loads((p / "offer-receipts.json").read_text())
        offers["receipts"][0]["response_complete"] = False
        write_json(p / "offer-receipts.json", offers)
        cases.append(("acknowledgement accounting contradicts response", p, "FAIL"))

        p = self.package(); drain = self.rows(p / "drain-observations.jsonl")
        drain[1]["distinct_sources"] = 1599
        self.save_rows(p / "drain-observations.jsonl", drain)
        cases.append(("durable frontier accounting is incomplete", p, "FAIL"))

        p = self.package(); offers = json.loads((p / "offer-receipts.json").read_text())
        offers["receipts"] = offers["receipts"][:-1]
        write_json(p / "offer-receipts.json", offers)
        cases.append(("incomplete registered identity population", p, "FAIL"))

        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        rows[0]["groups"][0]["cgroup"]["memory_events"]["max"] = 1
        self.save_rows(p / "resource-samples.jsonl", rows)
        cases.append(("resource limit event", p, "FAIL"))

        p = self.package(); outcome = json.loads((p / "outcome.json").read_text()); outcome["cleanup"] = "FAIL"
        write_json(p / "outcome.json", outcome)
        cases.append(("cleanup failure", p, "FAIL"))

        p = self.package(); (p / "extra.bin").write_bytes(b"x" * ((32 << 20) + 1))
        cases.append(("evidence cap exceeded", p, "FAIL"))

        p = self.package(); correctness = json.loads((p / "reconciliation.json").read_text())
        correctness["correctness_outcome"] = "INCOMPLETE"
        write_json(p / "reconciliation.json", correctness)
        cases.append(("correctness incomplete", p, "INCONCLUSIVE"))

        p = self.package(); correctness = json.loads((p / "reconciliation.json").read_text())
        correctness["correctness_outcome"] = "FAIL"
        write_json(p / "reconciliation.json", correctness)
        cases.append(("correctness fail", p, "FAIL"))

        p = self.package(); (p / "sampler-status.json").unlink()
        cases.append(("missing required evidence", p, "INCONCLUSIVE"))

        p = self.package(); (p / "sampler-status.json").write_text("{")
        cases.append(("malformed evidence", p, "FAIL"))

        for label, package, expected in cases:
            with self.subTest(case=label):
                result = evaluate_arm(package)
                self.assertEqual(expected, result["measurement_outcome"], result["reasons"])
                if expected != "PASS":
                    self.assertTrue(result["reasons"], label)
                if label == "zero amplification denominator":
                    self.assertNotIn("batch", result["measurements"]["amplification_ratios"])
                if label == "overlapping accounting categories":
                    owned = result["measurements"]["owned_estimates"]
                    self.assertEqual(64, owned["batch"]["current_bytes_max"])
                    self.assertEqual(64, owned["detector"]["current_bytes_max"])

        # Admission is an explicit pre-execution terminal result.
        blocked = self.base / "blocked"
        blocked.mkdir()
        write_json(blocked / "resource-admission.json", {"admitted": False, "exit_code": 2})
        write_json(blocked / "outcome.json", {"status": "BLOCKED", "task_id": "m2a2-c1-steady-ci.Ab12Cd",
                                               "arm": "steady", "stages": []})
        self.assertEqual("BLOCKED", evaluate_arm(blocked)["measurement_outcome"])

        # Hard resource failure dominates a simultaneous coverage gap.
        p = self.package(); rows = self.rows(p / "resource-samples.jsonl")
        rows = rows[20:]
        rows[0]["groups"][0]["cgroup"]["memory_events"]["max"] = 1
        self.save_rows(p / "resource-samples.jsonl", rows)
        status = json.loads((p / "sampler-status.json").read_text()); status["samples"] = len(rows)
        write_json(p / "sampler-status.json", status)
        self.assertEqual("FAIL", evaluate_arm(p)["measurement_outcome"])

    def test_inconclusive_and_fail_have_cli_exit_one_with_serialized_reports(self):
        p = self.package()
        (p / "sampler-status.json").unlink()
        output = self.base / "inconclusive-cli.json"
        command = [sys.executable, str(ROOT / "scripts/m2a2_c1_measure.py"), "arm",
                   str(p), "--output", str(output)]
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(1, result.returncode)
        self.assertEqual("INCONCLUSIVE", json.loads(output.read_text())["measurement_outcome"])
        (p / "sampler-status.json").write_text("{")
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(1, result.returncode)
        self.assertEqual("FAIL", json.loads(output.read_text())["measurement_outcome"])

    def test_matched_condition_negative_matrix(self):
        from m2a2_c1_measure import compare_pair
        cases = []
        def pair_copy():
            return self.package("steady"), self.package("burst")

        s, b = pair_copy(); manifest = json.loads((b / "manifest.json").read_text())
        manifest["records"][0]["body"] += " "
        write_json(b / "manifest.json", manifest)
        cases.append(("unmatched semantic population", s, b, "FAIL"))

        s, b = pair_copy(); manifest = json.loads((b / "manifest.json").read_text())
        manifest["records"][0]["value"] = 987
        write_json(b / "manifest.json", manifest)
        cases.append(("different payload distribution", s, b, "FAIL"))

        s, b = pair_copy(); launch = json.loads((b / "ingestor-launch.json").read_text())
        launch["binary_sha256"] = "f" * 64
        write_json(b / "ingestor-launch.json", launch)
        cases.append(("different binary digest", s, b, "FAIL"))

        s, b = pair_copy(); manifest = json.loads((b / "manifest.json").read_text())
        manifest["source_revision"] = "b" * 40
        manifest_bytes = compact(manifest) + b"\n"
        (b / "manifest.json").write_bytes(manifest_bytes)
        correctness = json.loads((b / "reconciliation.json").read_text())
        correctness["fixture"]["source_revision"] = "b" * 40
        correctness["fixture"]["manifest_sha256"] = digest(manifest_bytes)
        write_json(b / "reconciliation.json", correctness)
        cases.append(("different source revision", s, b, "FAIL"))

        s, b = pair_copy(); launch = json.loads((b / "processor-launch.json").read_text())
        launch["fixed_config"]["batch_size_records"] = 999
        launch["fixed_config_sha256"] = digest(json.dumps(launch["fixed_config"], sort_keys=True,
                                                            separators=(",", ":")).encode())
        write_json(b / "processor-launch.json", launch)
        cases.append(("different fixed configuration", s, b, "FAIL"))

        s, b = pair_copy(); launch = json.loads((b / "processor-launch.json").read_text())
        launch["expected_topic_generation"] = "kafka-id:" + "9" * 32
        write_json(b / "processor-launch.json", launch)
        cases.append(("topic generation launch binding mismatch", s, b, "FAIL"))

        s, b = pair_copy(); launch = json.loads((b / "sampler-launch.json").read_text())
        launch["binary_sha256"] = "e" * 64
        write_json(b / "sampler-launch.json", launch)
        cases.append(("different sampler identity", s, b, "FAIL"))

        s, b = pair_copy(); outcome = json.loads((b / "outcome.json").read_text())
        outcome["harness_sha256"]["scripts/m2a2_c1_fixture.py"] = "d" * 64
        write_json(b / "outcome.json", outcome)
        cases.append(("different harness identity", s, b, "FAIL"))

        s, b = pair_copy(); (b / "resource-admission.json").unlink()
        cases.append(("missing independent admission", s, b, "INCONCLUSIVE"))

        for label, steady, burst, expected in cases:
            with self.subTest(case=label):
                result = compare_pair(steady, burst)
                self.assertEqual(expected, result["calibration_outcome"], result["reasons"])


if __name__ == "__main__":
    unittest.main()
