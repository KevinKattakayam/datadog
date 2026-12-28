import hashlib
import json
from pathlib import Path
import os
import subprocess
import tempfile
import unittest
from zipfile import ZipFile

from m2a2_core_archive import seal
import m2a2_core_run_plan as plan


class CoreWorkflowPathTests(unittest.TestCase):
    def test_archive_keeps_failed_scan_and_checks_task_inventory(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "rehearsal"
            task = root / "tasks" / "m2a2-core-c2a-ci.Ab12Cd"
            failure = task / "snapshots" / (".failed-" + "a" * 32)
            failure.mkdir(parents=True)
            (root / "plan-outcome.json").write_text(json.dumps({
                "status": "FAIL", "completed_tasks": 1,
                "tasks": [{"task_id": task.name, "status": "FAIL"}]}))
            (failure / "failure.json").write_text('{"status":"failed"}')
            scan = failure / "scan-1.jsonl"
            scan.write_bytes(b'{"source_offset":0}\n')
            (task / "core-credential-redaction.json").write_text(json.dumps({
                "task_id": task.name, "status": "PASS", "credential_values_found_after_redaction": 0}))
            inventory = task / "evidence-inventory.json"
            inventory.write_text(json.dumps({
                "version": 1, "task_id": task.name, "includes_outcome": False,
                "files": [{"path": f.relative_to(task).as_posix(), "bytes": f.stat().st_size,
                           "sha256": hashlib.sha256(f.read_bytes()).hexdigest()}
                          for f in sorted(task.rglob("*")) if f.is_file()]}))
            (task / "outcome.json").write_text(json.dumps({
                "task_id": task.name, "status": "FAIL",
                "evidence_inventory_sha256": hashlib.sha256(inventory.read_bytes()).hexdigest()}))
            archive = base / "evidence.zip"
            seal(root, archive)
            name = scan.relative_to(root).as_posix()
            with ZipFile(archive) as zipped:
                self.assertEqual(zipped.read(name), scan.read_bytes())
                archived_inventory = json.loads(zipped.read("archive-manifest.json"))["entries"]
                self.assertEqual(archived_inventory[name]["sha256"],
                                 hashlib.sha256(scan.read_bytes()).hexdigest())
            private = failure / ".env"
            private.write_text("unrelated")
            with self.assertRaisesRegex(ValueError, "unsafe rehearsal evidence"):
                seal(root, base / "unsafe.zip")
            private.unlink()
            scan.write_bytes(b'{"source_offset":1}\n')
            with self.assertRaisesRegex(ValueError, "inventory mismatch"):
                seal(root, base / "corrupt.zip")
            scan.unlink()
            with self.assertRaisesRegex(ValueError, "inventory mismatch"):
                seal(root, base / "incomplete.zip")

    def test_workflow_is_branch_scoped_and_requires_explicit_rehearsal_input(self):
        path = plan.ROOT / ".github/workflows/m2a2-core-rehearsal.yml"
        text = path.read_text()
        self.assertIn("branches: [validation/m2a2-core-harness-prep]", text)
        self.assertIn("github.ref == 'refs/heads/validation/m2a2-core-harness-prep'", text)
        self.assertIn("inputs.execute_rehearsals", text)
        self.assertIn("registration/m2a2-core-rehearsal/plan.json", text)
        self.assertIn("scripts/m2a2_core_registration.py", text)
        self.assertIn("m2a2_core_run_plan.py", text)
        self.assertIn("retention-days: 14", text)

    def test_runner_fails_closed_for_missing_approval_and_disallows_c3_c4(self):
        source = (plan.ROOT / "scripts/m2a2_core_run_plan.py").read_text()
        self.assertIn("only_C2a_C2b_rehearsals_are_enabled", source)
        self.assertIn("approved_for_rehearsal", source)
        self.assertIn("complete_matched_C2a_C2b_condition_sets_required", source)
        self.assertEqual(set(plan.EXPECTED), {"c2a", "c2b"})

    def test_core_lifecycle_accepts_c2a_and_c2b_scenarios_without_services(self):
        with tempfile.TemporaryDirectory() as tmp:
            trace = Path(tmp) / "calls.txt"
            command = r'''
source scripts/m2a2_core_infra.sh
c1_start_ingestor() { printf 'ingestor:%s:%s:%s\n' "$1" "$2" "$3" >> "$TRACE"; }
c1_start_processor() { printf 'processor:%s:%s:%s:%s:%s:%s\n' "$1" "$2" "$3" "$4" "$5" "$6" >> "$TRACE"; }
c1_wait_http_ready() { printf 'ready:%s\n' "$3"; }
core_start_clients m2a2-core-c2a-ci.Ab12Cd /tmp/m2a2-core-c2a-ci.Ab12Cd /tmp/e /tmp/i /tmp/p 90 c2a 0 0 1 30000
core_start_clients m2a2-core-c2b-ci.Cd34Ef /tmp/m2a2-core-c2b-ci.Cd34Ef /tmp/e /tmp/i /tmp/p 90 c2b 0 0 1 30000
'''
            result = subprocess.run(["bash", "-c", command], capture_output=True, text=True,
                                    env={**os.environ, "TRACE": str(trace)})
            self.assertEqual(result.returncode, 0, result.stderr)
            calls = trace.read_text().splitlines()
            self.assertIn("ingestor:m2a2-core-c2a-ci.Ab12Cd:/tmp/m2a2-core-c2a-ci.Ab12Cd:/tmp/i", calls)
            self.assertIn("processor:m2a2-core-c2b-ci.Cd34Ef:/tmp/m2a2-core-c2b-ci.Cd34Ef:/tmp/p:/tmp/e:http://127.0.0.1:18126:30000", calls)
            self.assertIn("ready:ingestor", result.stdout)
            self.assertIn("ready:processor", result.stdout)


if __name__ == "__main__":
    unittest.main()
