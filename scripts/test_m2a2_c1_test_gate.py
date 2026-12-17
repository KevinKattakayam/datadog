import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
GATE = ROOT / "scripts/m2a2_c1_test_gate.py"
MODULES = ("scripts.test_alpha", "scripts.test_beta")


def unittest_log(count=216, *, result="ok", summary="OK", include_modules=True):
    rows = []
    modules = MODULES if include_modules else MODULES[:1]
    for index in range(count):
        module = modules[index % len(modules)]
        rows.append(f"test_case_{index} ({module}.Suite.test_case_{index}) ... {result}")
    return "\n".join(rows + [f"Ran {count} tests in 0.123s", summary, ""])


class C1UnittestGateTests(unittest.TestCase):
    def run_gate(self, text, *, exit_code=0, minimum=216, modules=MODULES):
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "unittest.log"
            log.write_text(text)
            command = [sys.executable, str(GATE), "--log", str(log),
                       "--exit-code", str(exit_code), "--minimum-tests", str(minimum)]
            for module in modules:
                command += ["--required-module", module]
            return subprocess.run(command, capture_output=True, text=True)

    def test_accepts_minimum_216_successful_tests(self):
        self.assertEqual(self.run_gate(unittest_log()).returncode, 0)

    def test_accepts_larger_successful_test_population(self):
        self.assertEqual(self.run_gate(unittest_log(230)).returncode, 0)

    def test_rejects_fewer_than_minimum_tests(self):
        self.assertNotEqual(self.run_gate(unittest_log(215)).returncode, 0)

    def test_rejects_failures_and_errors(self):
        for result, summary in (("FAIL", "FAILED (failures=1)"),
                                ("ERROR", "FAILED (errors=1)")):
            with self.subTest(result=result):
                self.assertNotEqual(
                    self.run_gate(unittest_log(result=result, summary=summary)).returncode, 0)

    def test_rejects_unexpected_skips(self):
        log = unittest_log(result="skipped 'not available'", summary="OK (skipped=1)")
        self.assertNotEqual(self.run_gate(log).returncode, 0)

    def test_rejects_missing_or_malformed_completion_summary(self):
        valid = unittest_log()
        for log in (valid.replace("Ran 216 tests in 0.123s\n", ""),
                    valid.replace("Ran 216 tests in 0.123s", "Ran 216 tests"),
                    valid.replace("OK\n", "")):
            with self.subTest(log=log[-60:]):
                self.assertNotEqual(self.run_gate(log).returncode, 0)

    def test_rejects_missing_required_module(self):
        self.assertNotEqual(
            self.run_gate(unittest_log(include_modules=False)).returncode, 0)

    def test_rejects_nonzero_test_process_exit(self):
        self.assertNotEqual(self.run_gate(unittest_log(), exit_code=1).returncode, 0)


if __name__ == "__main__":
    unittest.main()
