#!/usr/bin/env python3
"""Verify removal of exact core rehearsal volumes and network after cleanup."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

TASK = re.compile(r"m2a2-core-(?:c2a|c2b|c3|c4)-ci\.[A-Za-z0-9]{6}\Z")
LABEL = "m1c.task"
MAX_OUTPUT = 100_000


class CleanupEvidenceError(ValueError):
    pass


def _run(argv, run=subprocess.run):
    try:
        result = run(argv, capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CleanupEvidenceError("docker_cleanup_evidence_command_failed") from exc
    if len(result.stdout.encode()) > MAX_OUTPUT or len(result.stderr.encode()) > MAX_OUTPUT:
        raise CleanupEvidenceError("docker_cleanup_evidence_output_capped")
    return result


def _docker_ready(run):
    result = _run(["docker", "info", "--format", "{{.ServerVersion}}"], run)
    if result.returncode or not result.stdout.strip():
        raise CleanupEvidenceError("docker_daemon_unavailable_for_cleanup_verification")
    return result.stdout.strip()


def _volume(task, name, run):
    listed = _run(["docker", "volume", "ls", "--filter", "name=" + name,
                   "--format", "{{.Name}}"], run)
    if listed.returncode:
        raise CleanupEvidenceError("volume_list_failed")
    names = [value for value in listed.stdout.splitlines() if value == name]
    if len(names) > 1:
        raise CleanupEvidenceError("duplicate_task_volume_name")
    if not names:
        return None
    inspected = _run(["docker", "volume", "inspect", "--format", "{{json .}}", name], run)
    if inspected.returncode:
        raise CleanupEvidenceError("listed_task_volume_could_not_be_inspected")
    try:
        row = json.loads(inspected.stdout)
    except ValueError as exc:
        raise CleanupEvidenceError("task_volume_inspection_malformed") from exc
    labels = row.get("Labels") or {}
    if row.get("Name") != name or labels.get(LABEL) != task:
        raise CleanupEvidenceError("task_volume_ownership_mismatch")
    return {"name": name, "owner_label": labels[LABEL]}


def _network(task, name, run):
    listed = _run(["docker", "network", "ls", "--no-trunc", "--filter", "name=^" + name + "$",
                   "--format", "{{.ID}}\t{{.Name}}"], run)
    if listed.returncode:
        raise CleanupEvidenceError("network_list_failed")
    rows = [line.split("\t") for line in listed.stdout.splitlines() if line]
    if len(rows) > 1 or any(len(row) != 2 for row in rows):
        raise CleanupEvidenceError("duplicate_or_malformed_task_network_listing")
    if not rows:
        return None
    ident, listed_name = rows[0]
    if not re.fullmatch(r"[0-9a-f]{64}", ident):
        raise CleanupEvidenceError("task_network_listing_id_invalid")
    inspected = _run(["docker", "network", "inspect", "--format", "{{json .}}", ident], run)
    if inspected.returncode:
        raise CleanupEvidenceError("listed_task_network_could_not_be_inspected")
    try:
        row = json.loads(inspected.stdout)
    except ValueError as exc:
        raise CleanupEvidenceError("task_network_inspection_malformed") from exc
    labels = row.get("Labels") or {}
    inspected_id = row.get("Id")
    if (listed_name != name or row.get("Name") != name or inspected_id != ident or
            not isinstance(inspected_id, str) or not re.fullmatch(r"[0-9a-f]{64}", inspected_id) or
            labels.get(LABEL) != task):
        raise CleanupEvidenceError("task_network_ownership_mismatch")
    return {"id": ident, "name": name, "owner_label": labels[LABEL]}


def _snapshot(task, run):
    _docker_ready(run)
    containers = _run(["docker", "ps", "-aq", "--filter", f"label={LABEL}={task}"], run)
    if containers.returncode:
        raise CleanupEvidenceError("task_container_list_failed")
    return {"task_id": task,
            "container_ids": containers.stdout.splitlines(),
            "volumes": {name: _volume(task, name, run) for name in
                        (task + "-kafka-data", task + "-ch-data")},
            "network": _network(task, task + "-net", run)}


def _atomic_create(path, value):
    if path.exists() or path.is_symlink():
        raise CleanupEvidenceError("cleanup_receipt_already_exists")
    raw = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw); stream.flush(); os.fsync(stream.fileno())


def capture(task: str, evidence: Path, *, run=subprocess.run):
    if (not TASK.fullmatch(task) or evidence.is_symlink() or not evidence.is_dir() or
            evidence.stat().st_uid != os.getuid() or evidence.stat().st_mode & 0o077):
        raise CleanupEvidenceError("invalid_task_or_evidence_path")
    before = _snapshot(task, run)
    _atomic_create(evidence / "core-resource-cleanup-before.json", before)
    return before


def verify(task: str, evidence: Path, cleanup_exit_code: int, *, run=subprocess.run):
    if (not TASK.fullmatch(task) or evidence.is_symlink() or not evidence.is_dir() or
            evidence.stat().st_uid != os.getuid() or evidence.stat().st_mode & 0o077):
        raise CleanupEvidenceError("invalid_task_or_evidence_path")
    before_path = evidence / "core-resource-cleanup-before.json"
    status, error, after = "PASS", None, None
    try:
        if type(cleanup_exit_code) is not int or cleanup_exit_code != 0:
            raise CleanupEvidenceError("existing_task_cleanup_failed")
        if before_path.is_symlink() or not before_path.is_file():
            raise CleanupEvidenceError("pre_cleanup_resource_identity_missing")
        before = json.loads(before_path.read_bytes())
        if before.get("task_id") != task:
            raise CleanupEvidenceError("pre_cleanup_resource_task_binding_invalid")
        after = _snapshot(task, run)
        if (after["container_ids"] or any(value is not None for value in after["volumes"].values()) or
                after["network"] is not None):
            raise CleanupEvidenceError("task_owned_docker_resources_remain")
    except (CleanupEvidenceError, OSError, ValueError) as exc:
        status, error = "FAIL", str(exc)[:200]
        try:
            after = _snapshot(task, run)
        except CleanupEvidenceError:
            after = None
    receipt = {"version": 1, "task_id": task, "status": status,
               "cleanup_exit_code": cleanup_exit_code, "before": None,
               "after": after, "error": error}
    if before_path.is_file() and not before_path.is_symlink():
        try:
            receipt["before"] = json.loads(before_path.read_bytes())
        except ValueError:
            pass
    path = evidence / "core-resource-cleanup.json"
    if path.exists() or path.is_symlink():
        if path.is_symlink() or not path.is_file():
            raise CleanupEvidenceError("unsafe_existing_cleanup_receipt")
        previous = json.loads(path.read_bytes())
        if (status != "PASS" or previous.get("status") != "PASS" or
                previous.get("task_id") != task or previous.get("after") != after):
            raise CleanupEvidenceError(error or "previous_task_cleanup_unverified")
        return previous
    _atomic_create(path, receipt)
    if status != "PASS":
        raise CleanupEvidenceError(error or "resource_cleanup_unverified")
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("capture", "verify"))
    parser.add_argument("task_id")
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--cleanup-exit-code", type=int)
    args = parser.parse_args(argv)
    try:
        result = capture(args.task_id, args.evidence) if args.mode == "capture" else verify(
            args.task_id, args.evidence, args.cleanup_exit_code)
    except CleanupEvidenceError as exc:
        parser.exit(1, "core cleanup evidence rejected: " + str(exc) + "\n")
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
