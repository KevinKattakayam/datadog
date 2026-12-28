import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import m2a2_core_registration as registration
import m2a2_core_run_plan as run_plan


class CoreRegistrationBuilderTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=registration.ROOT)
        self.root = Path(self.tmp.name)
        # Fake hosted binaries must have executable mode; the shared checkout
        # can be mounted noexec, so keep these test-only inputs under /tmp.
        self.binary_tmp = tempfile.TemporaryDirectory()
        self.binary_dir = Path(self.binary_tmp.name) / "bin"
        self.binary_dir.mkdir(mode=0o700)
        for name in ("ingestor", "processor", "kafkaready", "topicid",
                     "groupoffset", "rawobserver", "reducer"):
            path = self.binary_dir / name
            path.write_bytes(("test-binary:" + name).encode())
            path.chmod(0o700)
        self.source_revision = "f" * 40

    def tearDown(self):
        self.binary_tmp.cleanup()
        self.tmp.cleanup()

    def test_builds_five_private_content_bound_manifests_from_exact_runtime(self):
        with mock.patch.object(registration, "image_id", side_effect=lambda name:
                               hashlib.sha256(name.encode()).hexdigest()):
            plan_path = registration.build(self.root / "registration",
                self.binary_dir, self.source_revision, "12345", "1")
        plan = run_plan.validate_plan(plan_path, self.source_revision)
        self.assertEqual([(row["scenario"], row["condition"]) for row in plan["tasks"]],
                         list(registration.CONDITIONS))
        for task in plan["tasks"]:
            reg = run_plan._json(Path(task["registration"]))
            manifest = run_plan._json(Path(task["manifest"]))
            self.assertEqual(reg["runtime_provenance"]["kafkaready_binary_sha256"],
                             hashlib.sha256((self.binary_dir / "kafkaready").read_bytes()).hexdigest())
            self.assertEqual(manifest["source_revision"], self.source_revision)
            self.assertEqual(manifest["approval_record_sha256"], reg["approval_record_sha256"])
            self.assertTrue(Path(task["registration"]).with_suffix(".json.approval.json").is_file())

    def test_compares_two_registered_policies_on_the_same_offer_schedule(self):
        with mock.patch.object(registration, "image_id", return_value="a" * 64):
            path = registration.build(self.root / "comparison", self.binary_dir,
                                      self.source_revision, "12345", "1", comparison=True)
        tasks = run_plan.validate_comparison(path, self.source_revision)["tasks"]
        self.assertEqual([task["comparison_policy"] for task in tasks], ["fixed", "adaptive"])
        self.assertNotEqual(tasks[0]["task_id"], tasks[1]["task_id"])
        inputs = [run_plan._json(Path(task["manifest"])) for task in tasks]
        self.assertEqual(inputs[0]["records"], inputs[1]["records"])

    def test_refuses_existing_output_and_missing_binary(self):
        target = self.root / "already-there"
        target.mkdir(mode=0o700)
        with self.assertRaises(registration.RegistrationBuildError):
            registration.build(target, self.binary_dir, self.source_revision, "12345", "1")
        (self.binary_dir / "reducer").unlink()
        with mock.patch.object(registration, "image_id", return_value="a" * 64):
            with self.assertRaises(registration.RegistrationBuildError):
                registration.build(self.root / "new", self.binary_dir,
                                   self.source_revision, "12345", "1")


if __name__ == "__main__":
    unittest.main()
