#!/usr/bin/env python3
"""Stop and remove exact task-owned C1 containers with durable lifecycle evidence."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

TASK = re.compile(r"m2a2-(?:c1-(?:steady|burst)|core-(?:c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}\Z")
HEX_ID = re.compile(r"[0-9a-f]{64}\Z")
INSPECT_FORMAT = ('{"id":{{json .Id}},"name":{{json .Name}},'
                  '"task":{{json (index .Config.Labels "m1c.task")}},'
                  '"status":{{json .State.Status}},"exit_code":{{json .State.ExitCode}},'
                  '"oom_killed":{{json .State.OOMKilled}},'
                  '"memory":{{json .HostConfig.Memory}},'
                  '"memory_swap":{{json .HostConfig.MemorySwap}},'
                  '"pids_limit":{{json .HostConfig.PidsLimit}}}')
MEMORY_COMMAND = ('cat /sys/fs/cgroup/memory.peak; '
                  'cat /sys/fs/cgroup/memory.events; '
                  'cat /sys/fs/cgroup/memory.swap.current')


class CleanupError(ValueError):
    pass


def command(argv, *, run=subprocess.run, timeout=15, limit=100_000):
    try:
        result = run(argv, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CleanupError(f"{argv[1]}_{type(exc).__name__}") from exc
    if len(result.stdout.encode()) > limit or len(result.stderr.encode()) > limit:
        raise CleanupError(f"{argv[1]}_output_cap")
    return result


def atomic_json(path: Path, value: dict):
    fd, temporary = tempfile.mkstemp(prefix="." + path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as out:
            json.dump(value, out, sort_keys=True, separators=(",", ":"))
            out.write("\n")
            out.flush()
            os.fsync(out.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def inspect(name, task, *, selector=None, run=subprocess.run):
    result = command(["docker", "inspect", "--type", "container", "--format",
                      INSPECT_FORMAT, selector or name], run=run, timeout=3)
    if result.returncode:
        raise CleanupError("container_inspect_failed")
    try:
        row = json.loads(result.stdout)
    except ValueError as exc:
        raise CleanupError("container_inspect_malformed") from exc
    if (not isinstance(row, dict) or not isinstance(row.get("id"), str) or
            not HEX_ID.fullmatch(row["id"]) or row.get("name") != "/" + name or
            row.get("task") != task or row.get("status") not in
            ("created", "running", "exited", "dead") or
            type(row.get("exit_code")) is not int or
            type(row.get("oom_killed")) is not bool or
            type(row.get("memory")) is not int or
            type(row.get("memory_swap")) is not int or
            type(row.get("pids_limit")) is not int):
        raise CleanupError("container_identity_or_state_invalid")
    return row


def listed(name, task, *, run=subprocess.run):
    result = command(["docker", "ps", "-aq", "--filter", f"name=^/{name}$",
                      "--filter", f"label=m1c.task={task}"], run=run, timeout=3)
    if result.returncode:
        raise CleanupError("container_list_failed")
    ids = result.stdout.splitlines()
    if len(ids) > 1 or any(not re.fullmatch(r"[0-9a-f]{12,64}", value) for value in ids):
        raise CleanupError("container_list_ambiguous")
    return ids[0] if ids else None


def cleanup_one(task: str, suffix: str, evidence: Path, *, run=subprocess.run):
    if not TASK.fullmatch(task) or suffix not in ("kafka", "ch"):
        raise ValueError("invalid C1 cleanup identity")
    name = f"{task}-{suffix}"
    receipt_path = evidence / f"{name}-cleanup.json"
    if receipt_path.exists() or receipt_path.is_symlink():
        existing = json.loads(receipt_path.read_text())
        if (existing.get("task_id") != task or existing.get("container_name") != name or
                existing.get("removed_verified") is not True):
            raise CleanupError("previous_cleanup_receipt_unverified")
        if listed(name, task, run=run) is not None:
            raise CleanupError("removed_container_reappeared")
        return existing
    receipt = {"version": 1, "task_id": task, "container_name": name,
               "before": None, "after": None, "stop_attempted": False,
               "stop_exit_code": None, "remove_exit_code": None,
               "memory_capture": "not_available", "removed_verified": False,
               "error_category": None}
    try:
        listed_id = listed(name, task, run=run)
        if listed_id is None:
            receipt["removed_verified"] = True
            receipt["error_category"] = "container_absent_before_cleanup"
            return receipt
        before = inspect(name, task, run=run)
        if not before["id"].startswith(listed_id):
            raise CleanupError("listed_container_identity_mismatch")
        receipt["before"] = before
        if before["status"] == "running":
            memory = command(["docker", "exec", before["id"], "sh", "-c", MEMORY_COMMAND],
                             run=run, timeout=3, limit=10_000)
            if memory.returncode == 0:
                path = evidence / f"{name}-last-live-memory.txt"
                if path.exists() or path.is_symlink():
                    raise CleanupError("duplicate_memory_evidence")
                path.write_text(memory.stdout)
                path.chmod(0o600)
                receipt["memory_capture"] = "observed"
            else:
                receipt["memory_capture"] = "unavailable"
            receipt["stop_attempted"] = True
            stopped = command(["docker", "stop", "--time", "10", before["id"]], run=run,
                              timeout=15)
            receipt["stop_exit_code"] = stopped.returncode
            if stopped.returncode:
                raise CleanupError("container_stop_failed")
        after = inspect(name, task, selector=before["id"], run=run)
        receipt["after"] = after
        if (after["id"] != before["id"] or after["memory"] != before["memory"] or
                after["memory_swap"] != before["memory_swap"] or
                after["pids_limit"] != before["pids_limit"]):
            raise CleanupError("container_identity_or_limits_changed")
        if after["status"] not in ("exited", "dead", "created"):
            raise CleanupError("container_still_running_after_stop")
        removed = command(["docker", "rm", before["id"]], run=run, timeout=10)
        receipt["remove_exit_code"] = removed.returncode
        if removed.returncode:
            raise CleanupError("container_remove_failed")
        if listed(name, task, run=run) is not None:
            raise CleanupError("container_still_listed_after_remove")
        gone = command(["docker", "inspect", "--type", "container", name],
                       run=run, timeout=3)
        if gone.returncode == 0:
            raise CleanupError("container_still_inspectable_after_remove")
        receipt["removed_verified"] = True
        return receipt
    except CleanupError as exc:
        receipt["error_category"] = str(exc)
        return receipt
    finally:
        atomic_json(receipt_path, receipt)


def cleanup_task(task: str, evidence: Path, *, run=subprocess.run):
    if not TASK.fullmatch(task) or evidence.is_symlink() or not evidence.is_dir():
        raise ValueError("invalid C1 task or evidence directory")
    results = [cleanup_one(task, suffix, evidence, run=run) for suffix in ("kafka", "ch")]
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task")
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    rows = cleanup_task(args.task, args.evidence)
    print(json.dumps({"removed_verified": all(row["removed_verified"] for row in rows),
                      "errors": [row["error_category"] for row in rows
                                 if not row["removed_verified"]]}, sort_keys=True))
    raise SystemExit(0 if all(row["removed_verified"] for row in rows) else 1)


if __name__ == "__main__":
    main()
