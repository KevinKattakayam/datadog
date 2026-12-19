import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import m2a2_core_cleanup_evidence as cleanup


class DockerStub:
    def __init__(self, *, owner="m2a2-core-c2a-ci.Abc123", remain=False):
        self.owner = owner
        self.remain = remain
        self.removed = False

    def __call__(self, argv, **_kwargs):
        if argv[:3] == ["docker", "info", "--format"]:
            return subprocess.CompletedProcess(argv, 0, "27.0\n", "")
        if argv[:3] == ["docker", "volume", "ls"]:
            name = argv[4].removeprefix("name=")
            exists = (not self.removed or self.remain) and name.endswith("-ch-data")
            return subprocess.CompletedProcess(argv, 0, name + "\n" if exists else "", "")
        if argv[:3] == ["docker", "volume", "inspect"]:
            name = argv[-1]
            return subprocess.CompletedProcess(argv, 0,
                json.dumps({"Name": name, "Labels": {"m1c.task": self.owner}}), "")
        if argv[:3] == ["docker", "network", "ls"]:
            return subprocess.CompletedProcess(argv, 0,
                "abcdef012345\tm2a2-core-c2a-ci.Abc123-net\n"
                if not self.removed or self.remain else "", "")
        if argv[:3] == ["docker", "network", "inspect"]:
            return subprocess.CompletedProcess(argv, 0, json.dumps({
                "Id": "abcdef012345", "Name": "m2a2-core-c2a-ci.Abc123-net",
                "Labels": {"m1c.task": self.owner}}), "")
        raise AssertionError(argv)


class CoreCleanupEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.evidence = Path(self.tmp.name)
        self.task = "m2a2-core-c2a-ci.Abc123"

    def tearDown(self):
        self.tmp.cleanup()

    def test_task_owned_volumes_and_network_are_verified_absent_after_cleanup(self):
        docker = DockerStub()
        before = cleanup.capture(self.task, self.evidence, run=docker)
        self.assertEqual(before["volumes"][self.task + "-ch-data"]["owner_label"], self.task)
        docker.removed = True
        result = cleanup.verify(self.task, self.evidence, 0, run=docker)
        self.assertEqual(result["status"], "PASS")
        self.assertTrue(all(value is None for value in result["after"]["volumes"].values()))
        self.assertIsNone(result["after"]["network"])

    def test_foreign_volume_and_remaining_network_fail_closed(self):
        with self.assertRaises(cleanup.CleanupEvidenceError):
            cleanup.capture(self.task, self.evidence, run=DockerStub(owner="another-task"))
        other = self.evidence / "remaining"
        other.mkdir(mode=0o700)
        docker = DockerStub()
        cleanup.capture(self.task, other, run=docker)
        docker.removed = True
        docker.remain = True
        with self.assertRaises(cleanup.CleanupEvidenceError):
            cleanup.verify(self.task, other, 0, run=docker)
        self.assertEqual(json.loads((other / "core-resource-cleanup.json").read_text())["status"], "FAIL")

    def test_cleanup_exit_failure_is_retained_as_explicit_failure(self):
        docker = DockerStub()
        cleanup.capture(self.task, self.evidence, run=docker)
        docker.removed = True
        with self.assertRaises(cleanup.CleanupEvidenceError):
            cleanup.verify(self.task, self.evidence, 1, run=docker)
        receipt = json.loads((self.evidence / "core-resource-cleanup.json").read_text())
        self.assertEqual(receipt["error"], "existing_task_cleanup_failed")


if __name__ == "__main__":
    unittest.main()
