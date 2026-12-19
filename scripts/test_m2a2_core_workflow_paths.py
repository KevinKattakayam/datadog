from pathlib import Path
import os
import subprocess
import tempfile
import unittest

import m2a2_core_run_plan as plan


class CoreWorkflowPathTests(unittest.TestCase):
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
