import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import m2a2_core_cleanup_evidence as cleanup


class DockerStub:
    FULL_NETWORK_ID = "a" * 64

    def __init__(self, *, owner="m2a2-core-c2a-ci.Abc123", network_owner=None,
                 listed_network_id=None, inspected_network_id=None, remain=False):
        self.owner = owner
        self.network_owner = network_owner or owner
        self.listed_network_id = listed_network_id or self.FULL_NETWORK_ID
        self.inspected_network_id = inspected_network_id or self.FULL_NETWORK_ID
        self.remain = remain
        self.removed = False
        self.calls = []

    def __call__(self, argv, **_kwargs):
        self.calls.append(argv)
        if argv[:3] == ["docker", "info", "--format"]:
            return subprocess.CompletedProcess(argv, 0, "27.0\n", "")
        if argv[:3] == ["docker", "ps", "-aq"]:
            return subprocess.CompletedProcess(argv, 0, "b" * 12 + "\n" if self.remain else "", "")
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
                self.listed_network_id + "\tm2a2-core-c2a-ci.Abc123-net\n"
                if not self.removed or self.remain else "", "")
        if argv[:3] == ["docker", "network", "inspect"]:
            return subprocess.CompletedProcess(argv, 0, json.dumps({
                "Id": self.inspected_network_id, "Name": "m2a2-core-c2a-ci.Abc123-net",
                "Labels": {"m1c.task": self.network_owner}}), "")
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

    def test_network_identity_uses_full_list_id_and_matches_inspection(self):
        docker = DockerStub()
        before = cleanup.capture(self.task, self.evidence, run=docker)
        self.assertEqual(before["network"]["id"], DockerStub.FULL_NETWORK_ID)
        network_list = next(call for call in docker.calls if call[:3] == ["docker", "network", "ls"])
        self.assertIn("--no-trunc", network_list)

    def test_short_list_id_and_mismatched_inspected_id_fail_closed(self):
        with self.subTest("short docker list id"):
            with self.assertRaisesRegex(cleanup.CleanupEvidenceError, "task_network_listing_id_invalid"):
                cleanup.capture(self.task, self.evidence,
                                run=DockerStub(listed_network_id="a" * 12))
        with self.subTest("inspect id differs from full list id"):
            with self.assertRaisesRegex(cleanup.CleanupEvidenceError, "task_network_ownership_mismatch"):
                cleanup.capture(self.task, self.evidence,
                                run=DockerStub(inspected_network_id="b" * 64))

    def test_network_owner_mismatch_fails_closed(self):
        docker = DockerStub(network_owner="m2a2-core-c2b-ci.Xyz987")
        with self.assertRaisesRegex(cleanup.CleanupEvidenceError, "task_network_ownership_mismatch"):
            cleanup.capture(self.task, self.evidence, run=docker)

    def test_cleanup_exit_failure_is_retained_as_explicit_failure(self):
        docker = DockerStub()
        cleanup.capture(self.task, self.evidence, run=docker)
        docker.removed = True
        with self.assertRaises(cleanup.CleanupEvidenceError):
            cleanup.verify(self.task, self.evidence, 1, run=docker)
        receipt = json.loads((self.evidence / "core-resource-cleanup.json").read_text())
        self.assertEqual(receipt["error"], "existing_task_cleanup_failed")

    def test_repeated_verification_keeps_receipt_and_detects_residuals(self):
        docker = DockerStub()
        cleanup.capture(self.task, self.evidence, run=docker)
        docker.removed = True
        result = cleanup.verify(self.task, self.evidence, 0, run=docker)
        receipt = self.evidence / "core-resource-cleanup.json"
        original = receipt.read_bytes()
        self.assertEqual(cleanup.verify(self.task, self.evidence, 0, run=docker), result)
        docker.remain = True
        with self.assertRaisesRegex(cleanup.CleanupEvidenceError, "task_owned_docker_resources_remain"):
            cleanup.verify(self.task, self.evidence, 0, run=docker)
        self.assertEqual(receipt.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
