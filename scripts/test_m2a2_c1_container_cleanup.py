"""Synthetic command responses for the real task-scoped C1 Docker cleanup helper."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
import m2a2_c1_container_cleanup as cleanup
from m2a2_c1_measure import InvalidEvidence, _container_receipt

TASK = "m2a2-c1-steady-ci.Abc123"
MEMORY = "67108864\nmax 0\noom 0\noom_kill 0\n0\n"


class DockerFixture:
    def __init__(self):
        self.present = True
        self.identity = "a" * 64
        self.status = "running"
        self.exit_code = 0
        self.oom = False
        self.replace_on_stop = False
        self.stay_running = False
        self.stop_failure = False
        self.remove_failure = False
        self.calls = []

    def __call__(self, argv, **_kwargs):
        self.calls.append(tuple(argv))
        action = argv[1]
        if action == "ps":
            return subprocess.CompletedProcess(argv, 0, self.identity[:12] + "\n" if self.present else "", "")
        if action == "inspect":
            if not self.present or (len(argv[-1]) == 64 and argv[-1] != self.identity):
                return subprocess.CompletedProcess(argv, 1, "", "No such object")
            row = {"id": self.identity, "name": "/" + TASK + "-kafka", "task": TASK,
                   "status": self.status, "exit_code": self.exit_code,
                   "oom_killed": self.oom, "memory": 768 * 1024 * 1024,
                   "memory_swap": 768 * 1024 * 1024, "pids_limit": 256}
            return subprocess.CompletedProcess(argv, 0, json.dumps(row), "")
        if action == "exec":
            assert argv[2] == self.identity
            return subprocess.CompletedProcess(argv, 0, MEMORY, "")
        if action == "stop":
            assert argv[-1] == self.identity
            if self.stop_failure:
                return subprocess.CompletedProcess(argv, 1, "", "stop failed")
            if self.replace_on_stop:
                self.identity = "b" * 64
            if not self.stay_running:
                self.status = "exited"
                self.exit_code = 143
            return subprocess.CompletedProcess(argv, 0, TASK + "-kafka\n", "")
        if action == "rm":
            assert argv[-1] == self.identity
            if self.remove_failure:
                return subprocess.CompletedProcess(argv, 1, "", "remove failed")
            self.present = False
            return subprocess.CompletedProcess(argv, 0, TASK + "-kafka\n", "")
        raise AssertionError(argv)


class C1ContainerCleanupTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def test_running_container_is_stopped_removed_and_reconciled(self):
        docker = DockerFixture()
        receipt = cleanup.cleanup_one(TASK, "kafka", self.root, run=docker)
        self.assertTrue(receipt["removed_verified"])
        self.assertEqual(receipt["before"]["status"], "running")
        self.assertEqual(receipt["after"]["status"], "exited")
        self.assertEqual(receipt["after"]["exit_code"], 143)
        self.assertEqual(_container_receipt(self.root, TASK, "kafka")["removed_verified"], True)
        self.assertEqual(cleanup.cleanup_one(TASK, "kafka", self.root, run=docker), receipt)
        self.assertEqual(sum(command[1] == "rm" for command in docker.calls), 1)

    def test_live_or_replaced_container_cannot_be_accepted(self):
        for mutation, reason in (("stay_running", "container_still_running_after_stop"),
                                 ("replace_on_stop", "container_inspect_failed"),
                                 ("stop_failure", "container_stop_failed"),
                                 ("remove_failure", "container_remove_failed")):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                docker = DockerFixture(); setattr(docker, mutation, True)
                receipt = cleanup.cleanup_one(TASK, "kafka", Path(directory), run=docker)
                self.assertFalse(receipt["removed_verified"])
                self.assertEqual(receipt["error_category"], reason)
                self.assertTrue(docker.present)
                with self.assertRaises(cleanup.CleanupError):
                    cleanup.cleanup_one(TASK, "kafka", Path(directory), run=docker)

    def test_oom_and_unexpected_exit_fail_measurement(self):
        for status, exit_code, oom in (("exited", 137, True), ("exited", 2, False)):
            with self.subTest(exit_code=exit_code), tempfile.TemporaryDirectory() as directory:
                docker = DockerFixture(); docker.status = status
                docker.exit_code = exit_code; docker.oom = oom
                receipt = cleanup.cleanup_one(TASK, "kafka", Path(directory), run=docker)
                self.assertTrue(receipt["removed_verified"])
                with self.assertRaises(InvalidEvidence):
                    _container_receipt(Path(directory), TASK, "kafka")

    def test_missing_or_contradictory_receipt_cannot_pass(self):
        self.assertIsNone(_container_receipt(self.root, TASK, "kafka"))
        docker = DockerFixture(); cleanup.cleanup_one(TASK, "kafka", self.root, run=docker)
        path = self.root / f"{TASK}-kafka-cleanup.json"
        original = json.loads(path.read_text())
        for change in ({"removed_verified": False}, {"after": {**original["after"], "id": "b" * 64}},
                       {"after": {**original["after"], "oom_killed": True}},
                       {"stop_exit_code": None}, {"remove_exit_code": 1}):
            path.write_text(json.dumps({**original, **change}))
            with self.assertRaises(InvalidEvidence):
                _container_receipt(self.root, TASK, "kafka")

    def test_interrupted_stop_and_retention_failure_are_explicit(self):
        docker = DockerFixture()
        def interrupted(argv, **kwargs):
            if argv[1] == "stop":
                raise subprocess.TimeoutExpired(argv, 15)
            return docker(argv, **kwargs)
        receipt = cleanup.cleanup_one(TASK, "kafka", self.root, run=interrupted)
        self.assertFalse(receipt["removed_verified"])
        self.assertEqual(receipt["error_category"], "stop_TimeoutExpired")
        self.assertTrue(docker.present)
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(cleanup, "atomic_json", side_effect=OSError("retention failed")):
                with self.assertRaises(OSError):
                    cleanup.cleanup_one(TASK, "kafka", Path(directory), run=DockerFixture())


if __name__ == "__main__":
    unittest.main()
