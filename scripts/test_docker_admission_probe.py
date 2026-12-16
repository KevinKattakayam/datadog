import contextlib
import io
import json
import runpy
import shutil
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from docker_admission_probe import probe_docker


class DockerAdmissionProbeTests(unittest.TestCase):
    def probe(self, *outcomes):
        calls = []
        times = iter(range(0, 2 * len(outcomes)))

        def run(argv, **kwargs):
            calls.append((argv, kwargs))
            outcome = outcomes[len(calls) - 1]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        diagnostics, reason = probe_docker(run=run, clock=lambda: next(times))
        self.assertTrue(all(call[1] == {"capture_output": True, "text": True,
                                        "timeout": 5} for call in calls))
        self.assertTrue(all(row["elapsed_seconds"] == 1 for row in diagnostics["commands"]))
        return diagnostics, reason, calls

    @staticmethod
    def result(code=0, stderr="", stdout=""):
        return subprocess.CompletedProcess([], code, stdout, stderr)

    def test_success_attempts_both_and_bounds_workload_inventory(self):
        data, reason, calls = self.probe(self.result(stdout='{"large":"ignored"}'),
                                         self.result(stdout="\n".join(str(i) for i in range(70))))
        self.assertIsNone(reason)
        self.assertEqual([x["stage"] for x in data["commands"]], ["info", "ps"])
        self.assertEqual([x["exit_code"] for x in data["commands"]], [0, 0])
        self.assertTrue(data["commands"][0]["next_command_attempted"])
        self.assertTrue(data["ps_attempted"])
        self.assertEqual(len(data["workloads"]), 64)
        self.assertTrue(data["workloads_truncated"])
        self.assertEqual(calls[0][0], ["docker", "info", "--format", "{{json .}}"])
        self.assertEqual(calls[1][0], ["docker", "ps", "--format", "{{.Names}} {{.Status}}"])
        self.assertNotIn("large", json.dumps(data))

    def test_info_timeout_never_attempts_ps(self):
        data, reason, calls = self.probe(subprocess.TimeoutExpired("docker", 5, stderr=b"slow"))
        self.assertEqual((reason, data["failure_stage"], data["ps_attempted"]),
                         ("Docker unavailable", "info", False))
        self.assertEqual((data["commands"][0]["failure_kind"], data["commands"][0]["stderr"]),
                         ("timeout", "slow"))
        self.assertEqual(len(calls), 1)

    def test_ps_timeout_after_info(self):
        data, reason, calls = self.probe(self.result(), subprocess.TimeoutExpired("docker", 5))
        self.assertEqual((reason, data["failure_stage"], data["ps_attempted"]),
                         ("Docker unavailable", "ps", True))
        self.assertEqual(data["commands"][1]["failure_kind"], "timeout")
        self.assertEqual(len(calls), 2)

    def test_info_nonzero_denies_before_ps(self):
        data, reason, calls = self.probe(self.result(1, "daemon denied"))
        self.assertEqual((reason, data["failure_stage"], data["ps_attempted"]),
                         ("container inventory unavailable", "info", False))
        self.assertEqual(data["commands"][0]["exit_code"], 1)
        self.assertEqual(data["commands"][0]["failure_kind"], "nonzero_exit")
        self.assertEqual(len(calls), 1)

    def test_ps_nonzero_denies(self):
        data, reason, _ = self.probe(self.result(), self.result(13, "access denied"))
        self.assertEqual((reason, data["failure_stage"]),
                         ("container workload inventory failed", "ps"))
        self.assertEqual(data["commands"][1]["exit_code"], 13)

    def test_missing_executable(self):
        data, reason, _ = self.probe(FileNotFoundError(2, "No such file or directory", "docker"))
        self.assertEqual(reason, "Docker unavailable")
        self.assertEqual(data["commands"][0]["exception_type"], "FileNotFoundError")
        self.assertEqual(data["commands"][0]["errno"], 2)
        self.assertNotIn("docker'", data["commands"][0]["stderr"])

    def test_permission_denied_oserror(self):
        data, reason, _ = self.probe(PermissionError(13, "Permission denied", "docker"))
        self.assertEqual(reason, "Docker unavailable")
        self.assertEqual(data["commands"][0]["exception_type"], "PermissionError")
        self.assertEqual(data["commands"][0]["errno"], 13)

    def test_stderr_is_sanitized_bounded_and_json_safe(self):
        raw = "password=bad token: hidden Authorization: Bearer xyz https://user:pass@host " + "x" * 700
        data, _, _ = self.probe(self.result(1, raw))
        row = data["commands"][0]
        self.assertLessEqual(len(row["stderr"]), 512)
        self.assertTrue(row["stderr_truncated"])
        for value in ("bad", "hidden", "xyz", "user:pass"):
            self.assertNotIn(value, json.dumps(data))

    def test_denial_remains_structured_json(self):
        output = io.StringIO()
        fake = {"commands": [{"stage": "info", "failure_kind": "timeout"}],
                "failure_stage": "info", "ps_attempted": False}
        with patch.object(sys, "argv", ["resource_preflight.py", "m1b-distributed-small"]), \
             patch("docker_admission_probe.probe_docker", return_value=(fake, "Docker unavailable")), \
             contextlib.redirect_stdout(output):
            with self.assertRaises(SystemExit) as caught:
                runpy.run_path(str(Path(__file__).resolve().parent / "resource_preflight.py"),
                               run_name="__main__")
        self.assertEqual(caught.exception.code, 2)
        report = json.loads(output.getvalue())
        self.assertEqual(report["docker"], fake)
        self.assertFalse(report["admitted"])
        self.assertIn("Docker unavailable", report["reasons"])

    def test_existing_memory_cpu_disk_swap_and_cgroup_gates_remain_fail_closed(self):
        script = str(Path(__file__).resolve().parent / "resource_preflight.py")
        original_read = Path.read_text

        def check(mem_available=5, disk_free=10, load=0, swap_used=0,
                  cgroup_reasons=()):
            meminfo = (f"MemAvailable: {mem_available * 1024**2} kB\n"
                       f"SwapTotal: {2 * 1024**2} kB\n"
                       f"SwapFree: {(2 - swap_used) * 1024**2} kB\n")

            def read(path, *args, **kwargs):
                if str(path) == "/proc/meminfo":
                    return meminfo
                if str(path) in ("/proc/self/cgroup", "/proc/self/mountinfo"):
                    return ""
                return original_read(path, *args, **kwargs)

            output = io.StringIO()
            with patch.object(sys, "argv", ["resource_preflight.py", "go"]), \
                 patch.object(Path, "read_text", read), \
                 patch("cgroup_preflight.inspect", return_value=([], [], list(cgroup_reasons))), \
                 patch("shutil.disk_usage", return_value=shutil._ntuple_diskusage(0, 0, disk_free * 1024**3)), \
                 patch("os.getloadavg", return_value=(load, 0, 0)), \
                 patch("os.sched_getaffinity", return_value=set(range(4))), \
                 patch("subprocess.run", return_value=self.result()), \
                 contextlib.redirect_stdout(output):
                with self.assertRaises(SystemExit) as caught:
                    runpy.run_path(script, run_name="__main__")
            return caught.exception.code, json.loads(output.getvalue())

        for kwargs, expected in (
            ({"mem_available": 3}, "insufficient memory including 2 GiB reserve"),
            ({"disk_free": 3}, "insufficient disk including 2 GiB reserve"),
            ({"load": 4}, "host CPU load exceeds conservative threshold"),
            ({"swap_used": 2}, "more than 1 GiB swap already occupied"),
            ({"cgroup_reasons": ("cgroup visibility unknown",)}, "cgroup visibility unknown"),
        ):
            with self.subTest(expected=expected):
                code, report = check(**kwargs)
                self.assertEqual(code, 2)
                self.assertFalse(report["admitted"])
                self.assertIn(expected, report["reasons"])
        code, report = check()
        self.assertEqual(code, 0)
        self.assertTrue(report["admitted"])


if __name__ == "__main__":
    unittest.main()
