"""Bounded, fail-closed diagnostics for the preflight Docker inventory."""

import re
import subprocess
import time


_COMMANDS = (
    ("info", ["docker", "info", "--format", "{{json .}}"]),
    ("ps", ["docker", "ps", "--format", "{{.Names}} {{.Status}}"]),
)
_REASONS = {"info": "container inventory unavailable",
            "ps": "container workload inventory failed"}
_STDERR_LIMIT = 512
_WORKLOAD_LIMIT = 64
_WORKLOAD_LINE_LIMIT = 256


def _sanitized_stderr(value):
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    value = re.sub(r"[\x00-\x1f\x7f]", " ", value or "")
    value = re.sub(r"(?i)(https?://)[^\s/@]+@", r"\1[REDACTED]@", value)
    value = re.sub(r"(?i)\b(bearer)\s+\S+", r"\1 [REDACTED]", value)
    value = re.sub(r"(?i)\b(password|passwd|token|secret|authorization|api[_-]?key)\s*[:=]\s*\S+",
                   r"\1=[REDACTED]", value)
    return value[:_STDERR_LIMIT], len(value) > _STDERR_LIMIT


def probe_docker(run=subprocess.run, clock=time.monotonic):
    """Return (JSON-safe diagnostics, denial reason); never retry a command."""
    diagnostics = {"commands": [], "failure_stage": None, "ps_attempted": False}
    for stage, argv in _COMMANDS:
        if stage == "ps":
            diagnostics["ps_attempted"] = True
        entry = {"stage": stage, "argv": argv.copy(), "exit_code": None,
                 "stderr": "", "stderr_truncated": False,
                 "elapsed_seconds": None, "failure_kind": None,
                 "exception_type": None, "next_command_attempted": False}
        diagnostics["commands"].append(entry)
        start = clock()
        try:
            result = run(argv, capture_output=True, text=True, timeout=5)
            entry["exit_code"] = result.returncode
            entry["stderr"], entry["stderr_truncated"] = _sanitized_stderr(result.stderr)
            if result.returncode != 0:
                entry["failure_kind"] = "nonzero_exit"
                diagnostics["failure_stage"] = stage
                return diagnostics, _REASONS[stage]
            if stage == "ps":
                lines = result.stdout.splitlines()
                workloads = [_sanitized_stderr(line)[0][:_WORKLOAD_LINE_LIMIT]
                             for line in lines[:_WORKLOAD_LIMIT]]
                diagnostics["workloads"] = workloads
                diagnostics["workloads_truncated"] = (len(lines) > _WORKLOAD_LIMIT or
                                                      any(len(line) > _WORKLOAD_LINE_LIMIT
                                                          for line in lines[:_WORKLOAD_LIMIT]))
            else:
                entry["next_command_attempted"] = True
        except subprocess.TimeoutExpired as exc:
            entry["failure_kind"] = "timeout"
            entry["exception_type"] = type(exc).__name__
            entry["stderr"], entry["stderr_truncated"] = _sanitized_stderr(exc.stderr)
            diagnostics["failure_stage"] = stage
            return diagnostics, "Docker unavailable"
        except OSError as exc:
            entry["failure_kind"] = "os_error"
            entry["exception_type"] = type(exc).__name__
            entry["errno"] = exc.errno
            entry["stderr"], entry["stderr_truncated"] = _sanitized_stderr(exc.strerror)
            diagnostics["failure_stage"] = stage
            return diagnostics, "Docker unavailable"
        finally:
            entry["elapsed_seconds"] = round(max(0.0, clock() - start), 6)
    return diagnostics, None
