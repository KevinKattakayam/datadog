import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github/workflows/m2a2-c1-calibration.yml"


class C1WorkflowGoModulePathTests(unittest.TestCase):
    def test_every_go_test_and_build_starts_in_a_module_directory(self):
        workflow = WORKFLOW.read_text()
        directories = re.findall(r"\(cd ([^ )]+) && go (?:test|build)\b", workflow)
        self.assertTrue(directories, "workflow should declare Go test/build commands")
        self.assertEqual(set(directories), {"ingestor", "sdk/go", "tools/m1c-reducer"})
        for directory in directories:
            with self.subTest(directory=directory):
                self.assertTrue(
                    (ROOT / directory / "go.mod").is_file(),
                    f"Go command directory {directory!r} must contain go.mod",
                )

    def test_reducer_build_output_is_reused_by_production_build_and_fixtures(self):
        workflow = WORKFLOW.read_text()
        reducer_build = '(cd tools/m1c-reducer && go build -p 1 -o "$GITHUB_WORKSPACE/c1-build/reducer" .)'
        reducer_check = 'test -x "$GITHUB_WORKSPACE/c1-build/reducer"'
        self.assertIn(reducer_build, workflow)
        self.assertIn(reducer_check, workflow)
        self.assertNotRegex(workflow, r"(?m)^\s*cp\s+\S*c1-build/reducer\s+\S*c1-build/reducer\s*$")
        self.assertIn('M1C_REDUCER_BIN="$GITHUB_WORKSPACE/c1-build/reducer"', workflow)
        self.assertIn('--reducer "$GITHUB_WORKSPACE/c1-build/reducer"', workflow)
        self.assertGreaterEqual(workflow.count('"$GITHUB_WORKSPACE/c1-build/reducer"'), 4)

    def test_missing_reducer_binary_fails_at_actual_workflow_prerequisite(self):
        workflow = WORKFLOW.read_text()
        command = 'test -x "$GITHUB_WORKSPACE/c1-build/reducer"'
        self.assertIn(command, workflow)
        with tempfile.TemporaryDirectory() as temporary:
            env = os.environ.copy()
            env["GITHUB_WORKSPACE"] = temporary
            missing = subprocess.run(["bash", "-e", "-c", command], env=env)
            self.assertNotEqual(missing.returncode, 0)
            reducer = Path(temporary) / "c1-build/reducer"
            reducer.parent.mkdir()
            reducer.write_text("#!/bin/sh\nexit 0\n")
            reducer.chmod(0o755)
            present = subprocess.run(["bash", "-e", "-c", command], env=env)
            self.assertEqual(present.returncode, 0)

    def test_production_binary_paths_are_executable_checked_hashed_and_consumed(self):
        workflow = WORKFLOW.read_text()
        checks = 'for binary in ingestor processor topicid kafkaready groupoffset rawobserver reducer; do test -x "c1-build/$binary"; done'
        self.assertIn(checks, workflow)
        self.assertIn("sha256sum c1-build/* > c1-artifacts/build/binary-sha256.txt", workflow)
        def step_body(name):
            start = workflow.index(f"      - name: {name}")
            end = workflow.find("      - name:", start + 1)
            return workflow[start:] if end < 0 else workflow[start:end]

        downstream = (
            step_body("C5 authenticated broker and snapshot compatibility fixture"),
            step_body("S0 and S1 sampler and smoke compatibility fixtures"),
            step_body("Fresh per-arm admission and sequential C1 calibration"),
        )
        for binary in ("ingestor", "processor", "topicid", "kafkaready", "groupoffset", "rawobserver", "reducer"):
            with self.subTest(binary=binary):
                self.assertIn(f'"$GITHUB_WORKSPACE/c1-build/{binary}"', workflow)
                consumers = downstream if binary != "kafkaready" else (downstream[2],)
                for fixture in consumers:
                    self.assertIn(f'"$GITHUB_WORKSPACE/c1-build/{binary}"', fixture)
        for binary in ("ingestor", "topicid", "kafkaready", "groupoffset", "rawobserver"):
            self.assertIn(f"-o ../c1-build/{binary}", workflow)
        self.assertIn("test -x processor/target/debug/processor", workflow)
        self.assertIn("cp processor/target/debug/processor c1-build/processor", workflow)


if __name__ == "__main__":
    unittest.main()
