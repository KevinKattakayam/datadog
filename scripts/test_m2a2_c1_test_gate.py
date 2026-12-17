import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
GATE = ROOT / "scripts/m2a2_c1_test_gate.py"
MODULES = ("scripts.test_alpha", "scripts.test_beta")


def result_line(index, module, *, diagnostics=(), marker="ok", inline_result=False):
    identity = f"{module}.Suite.test_case_{index}"
    prefix = f"test_case_{index} ({identity}) ..."
    diagnostics = list(diagnostics)
    if diagnostics:
        lines = [prefix + " " + diagnostics[0], *diagnostics[1:], marker]
    elif inline_result:
        lines = [prefix + " " + marker]
    else:
        lines = [prefix, marker]
    return lines


def unittest_log(count=1, *, rows=None, summary="OK"):
    if rows is None:
        rows = []
        for index in range(count):
            rows.extend(result_line(index, MODULES[index % len(MODULES)], inline_result=True))
    unit = "test" if count == 1 else "tests"
    return "\n".join([*rows, f"Ran {count} {unit} in 0.123s", summary, ""])


class C1UnittestGateTests(unittest.TestCase):
    def run_gate(self, text, *, exit_code=0, minimum=1, modules=(MODULES[0],)):
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "unittest.log"
            log.write_text(text)
            command = [sys.executable, str(GATE), "--log", str(log),
                       "--exit-code", str(exit_code), "--minimum-tests", str(minimum)]
            for module in modules:
                command += ["--required-module", module]
            return subprocess.run(command, capture_output=True, text=True)

    def assert_passes(self, text, **kwargs):
        result = self.run_gate(text, **kwargs)
        self.assertEqual(result.returncode, 0, result.stderr)

    def assert_rejected(self, text, **kwargs):
        self.assertNotEqual(self.run_gate(text, **kwargs).returncode, 0)

    def test_accepts_minimum_216_successful_tests(self):
        rows = []
        for index in range(216):
            rows.extend(result_line(index, MODULES[index % 2], inline_result=True))
        self.assert_passes(unittest_log(216, rows=rows), minimum=216)

    def test_accepts_larger_successful_test_population(self):
        rows = []
        for index in range(230):
            rows.extend(result_line(index, MODULES[index % 2], inline_result=True))
        self.assert_passes(unittest_log(230, rows=rows), minimum=216)

    def test_accepts_sampler_json_before_final_ok(self):
        rows = result_line(0, MODULES[0], diagnostics=(
            '{"ended_unix_ns": 1797512111390023586, "error_type": null,',
            ' "reason": "stop_file", "samples": 1}',
        ))
        self.assert_passes(unittest_log(rows=rows))

    def test_accepts_m1c_read_disabled_before_final_ok(self):
        self.assert_passes(unittest_log(rows=result_line(
            0, MODULES[0], diagnostics=("M1C_READ_DISABLED",))))

    def test_accepts_tls_oracle_diagnostic_before_final_ok(self):
        self.assert_passes(unittest_log(rows=result_line(
            0, MODULES[0], diagnostics=(
                "PASS exact TLS source, tenant, payload, semantic hash and canonical identity",
            ))))

    def test_accepts_multiple_diagnostic_lines_and_misleading_words(self):
        rows = result_line(0, MODULES[0], diagnostics=(
            "diagnostic says FAIL and ERROR but describes no unittest failure",
            "the words skipped, ok, and unexpected success appear as ordinary prose",
            "additional sampler diagnostic: {\"status\": \"ok\"}",
        ))
        self.assert_passes(unittest_log(rows=rows))

    def test_accepts_diagnostics_free_test(self):
        self.assert_passes(unittest_log(rows=result_line(
            0, MODULES[0], inline_result=True)))

    def test_rejects_genuine_fail_error_and_skip_results(self):
        for marker, summary in (("FAIL", "FAILED (failures=1)"),
                                ("ERROR", "FAILED (errors=1)"),
                                ("skipped 'not available'", "OK (skipped=1)"),
                                ("unexpected success", "FAILED (unexpected successes=1)")):
            with self.subTest(marker=marker):
                self.assert_rejected(unittest_log(
                    rows=result_line(0, MODULES[0], marker=marker, inline_result=True),
                    summary=summary))

    def test_rejects_missing_final_result_marker(self):
        rows = result_line(0, MODULES[0], diagnostics=("diagnostic without completion",))[:-1]
        self.assert_rejected(unittest_log(rows=rows))

    def test_rejects_duplicate_result_markers(self):
        rows = result_line(0, MODULES[0], inline_result=True) + ["ok"]
        self.assert_rejected(unittest_log(rows=rows))

    def test_rejects_malformed_and_duplicate_test_records(self):
        malformed = ["test_broken (scripts.test_alpha.Suite.test_broken) ..."]
        self.assert_rejected(unittest_log(rows=malformed))
        repeated = result_line(0, MODULES[0], inline_result=True) * 2
        self.assert_rejected(unittest_log(count=2, rows=repeated))

    def test_rejects_incorrect_summary_counts(self):
        rows = result_line(0, MODULES[0], inline_result=True)
        self.assert_rejected(unittest_log(count=2, rows=rows))

    def test_rejects_missing_or_malformed_completion_summary(self):
        valid = unittest_log(rows=result_line(0, MODULES[0], inline_result=True))
        for log in (valid.replace("Ran 1 test in 0.123s\n", ""),
                    valid.replace("Ran 1 test in 0.123s", "Ran 1 test"),
                    valid.replace("OK\n", "")):
            with self.subTest(log=log[-60:]):
                self.assert_rejected(log)

    def test_rejects_missing_required_module(self):
        rows = result_line(0, MODULES[0], inline_result=True)
        self.assert_rejected(unittest_log(rows=rows), modules=(MODULES[1],))

    def test_rejects_nonzero_unittest_process_exit(self):
        self.assert_rejected(unittest_log(rows=result_line(
            0, MODULES[0], inline_result=True)), exit_code=1)

    def test_accepts_reducer_integration_verbose_format(self):
        module = "scripts.test_m1c_reducer"
        rows = []
        for index in range(8):
            rows.extend(result_line(index, module, inline_result=True))
        self.assert_passes(
            unittest_log(8, rows=rows), minimum=8, modules=(module,))


if __name__ == "__main__":
    unittest.main()
