import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import m2a2_core_c4_outage as outage


class Clock:
    def __init__(self): self.now = 1_000_000_000
    def __call__(self): return self.now
    def sleep(self, seconds): self.now += int(seconds * 1_000_000_000)


class C4OutageControllerTests(unittest.TestCase):
    def setup_controller(self, changed=False, log_end_growth=False):
        task, ident = "m2a2-core-c4-ci.Ab12Cd", "a" * 64
        state = {"running": True}
        commands = []
        clock = Clock()
        frontier = {"task_id": task, "frontiers": [{"topic": task + ".raw", "generation": "kafka-id:" + "b" * 32,
                    "partition": 0, "committed_next_offset": 512, "log_end_next_offset": 1024}]}
        def run(argv, **_kwargs):
            commands.append(argv)
            if argv[1] == "inspect":
                row = {"Id": ident, "Name": "/" + task + "-ch",
                       "Config": {"Labels": {"m1c.task": task}},
                       "State": {"Running": state["running"], "OOMKilled": False}}
                return subprocess.CompletedProcess(argv, 0, json.dumps([row]), "")
            if argv[1] == "stop": state["running"] = False
            if argv[1] == "start": state["running"] = True
            return subprocess.CompletedProcess(argv, 0, ident, "")
        calls = {"frontier": 0}
        def observe():
            calls["frontier"] += 1
            if changed and calls["frontier"] == 2:
                return {"task_id": task, "frontiers": [{**frontier["frontiers"][0],
                        "committed_next_offset": 513}]}
            if log_end_growth and calls["frontier"] > 1:
                return {"task_id": task, "frontiers": [{**frontier["frontiers"][0],
                        "log_end_next_offset": 1024 + calls["frontier"]}]}
            return frontier
        return task, ident, state, commands, clock, frontier, run, observe

    def test_stops_and_restarts_same_task_container_with_unchanged_frontier(self):
        task, ident, state, commands, clock, frontier, run, observe = self.setup_controller()
        report = outage.run_outage(task, ident, frontier, observe, wait_ready=lambda *_: True,
                                   run=run, clock=clock, sleep=clock.sleep)
        self.assertEqual(report["container_id"], ident)
        self.assertIs(report["removed"], False)
        self.assertIs(report["same_container_restarted"], True)
        self.assertGreaterEqual(report["outage_ended_monotonic_ns"] - report["outage_started_monotonic_ns"],
                                10_000_000_000)
        self.assertTrue(state["running"])
        self.assertEqual(commands.count(["docker", "stop", "--time", "1", ident]), 1)
        self.assertEqual(commands.count(["docker", "start", ident]), 1)

    def test_readiness_delay_does_not_extend_stopped_interval(self):
        task, ident, _state, _commands, clock, frontier, run, observe = self.setup_controller()

        def slow_ready(*_):
            clock.sleep(7)
            return True

        report = outage.run_outage(task, ident, frontier, observe, wait_ready=slow_ready,
                                   run=run, clock=clock, sleep=clock.sleep, sample_interval_seconds=0.5)
        self.assertEqual(report["frontier_sample_interval_ms"], 500)
        self.assertEqual(report["outage_ended_monotonic_ns"] -
                         report["outage_started_monotonic_ns"], 10_000_000_000)
        self.assertEqual(clock() - report["outage_ended_monotonic_ns"], 7_000_000_000)

    def test_frontier_change_fails_but_still_restarts_container(self):
        task, ident, state, _commands, clock, frontier, run, observe = self.setup_controller(changed=True)
        with self.assertRaises(outage.OutageError) as caught:
            outage.run_outage(task, ident, frontier, observe, wait_ready=lambda *_: True,
                              run=run, clock=clock, sleep=clock.sleep)
        self.assertTrue(state["running"])
        self.assertEqual(caught.exception.evidence["status"], "FAIL")
        self.assertEqual(caught.exception.evidence["frontiers_during_outage"][1]["frontiers"][0]
                         ["committed_next_offset"], 513)

    def test_log_end_may_grow_while_committed_frontier_stays_fixed(self):
        task, ident, state, _commands, clock, frontier, run, observe = self.setup_controller(
            log_end_growth=True)
        report = outage.run_outage(task, ident, frontier, observe, wait_ready=lambda *_: True,
                                   run=run, clock=clock, sleep=clock.sleep)
        ends = [row["frontiers"][0]["log_end_next_offset"]
                for row in report["frontiers_during_outage"]]
        self.assertGreaterEqual(ends[-1], ends[0])
        self.assertTrue(state["running"])

    def test_stop_command_failure_after_container_stops_still_attempts_recovery(self):
        task, ident, state, _commands, clock, frontier, run, observe = self.setup_controller()
        def failed_stop(argv, **kwargs):
            result = run(argv, **kwargs)
            if argv[1] == "stop":
                return subprocess.CompletedProcess(argv, 1, "", "interrupted stop")
            return result
        with self.assertRaises(outage.OutageError):
            outage.run_outage(task, ident, frontier, observe, wait_ready=lambda *_: True,
                              run=failed_stop, clock=clock, sleep=clock.sleep)
        self.assertTrue(state["running"])

    def test_outage_receipt_is_private_bounded_and_create_only(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            root.chmod(0o700)
            output = root / "outage.json"
            digest = outage.retain_receipt({"task_id": "m2a2-core-c4-ci.Ab12Cd", "x": 1},
                                           root, output, cap_bytes=256)
            self.assertEqual(len(digest), 64)
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                outage.retain_receipt({"x": 2}, root, output, cap_bytes=256)
            with self.assertRaises(outage.OutageError):
                outage.retain_receipt({"x": "z" * 1000}, root, root / "large.json", cap_bytes=128)


if __name__ == "__main__":
    unittest.main()
