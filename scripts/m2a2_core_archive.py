#!/usr/bin/env python3
"""Seal the redacted rehearsal tree and verify every extracted archive entry."""

import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys
from zipfile import ZIP_DEFLATED, ZipFile

from m2a2_core_fixture import MAX_TASK_EVIDENCE, TASK_RE
from m2a2_core_run_plan import MAX_REHEARSAL_ARTIFACT_BYTES


FAILED_SNAPSHOT = re.compile(
    r"tasks/[^/]+/snapshots/\.failed-[0-9a-f]{32}"
    r"(?:/(?:failure\.json|scan-[12]\.jsonl|sources\.json|canonical\.json|"
    r"conflicts\.json|manifest\.json|chunks(?:/[0-9]{4}\.jsonl)?))?\Z"
)
NONRUNTIME = {"manifest.json", "manifest-input.json", "outcome.json", "evidence-inventory.json"}
PRIVATE_NAMES = {"api.header", "api-keys", "creds"}
PRIVATE_SUFFIXES = {".password", ".properties", ".conf", ".env", ".key", ".pem"}


def identity(stream, size):
    digest = hashlib.sha256()
    remaining = size
    while remaining:
        chunk = stream.read(min(remaining, 1024 * 1024))
        if not chunk:
            raise ValueError("truncated evidence")
        digest.update(chunk)
        remaining -= len(chunk)
    if stream.read(1):
        raise ValueError("evidence exceeds declared size")
    return {"bytes": size, "sha256": digest.hexdigest()}


def seal(root, destination):
    if root.is_symlink() or not root.is_dir() or destination.resolve().is_relative_to(root.resolve()):
        raise ValueError("unsafe rehearsal archive location")
    entries = {}
    total = 0
    for path in sorted(root.rglob("*")):
        name = path.relative_to(root).as_posix()
        parts = PurePosixPath(name).parts
        if (path.is_symlink() or "\\" in name or any(part in PRIVATE_NAMES for part in parts)
                or path.suffix in PRIVATE_SUFFIXES
                or (any(part.startswith(".") for part in parts) and not FAILED_SNAPSHOT.fullmatch(name))):
            raise ValueError("unsafe rehearsal evidence path")
        if path.is_dir():
            continue
        if not path.is_file() or path.stat().st_nlink != 1:
            raise ValueError("nonregular rehearsal evidence")
        size = path.stat().st_size
        total += size
        if total > MAX_REHEARSAL_ARTIFACT_BYTES:
            raise ValueError("aggregate evidence exceeds archive cap")
        with path.open("rb") as stream:
            entries[name] = identity(stream, size)
    if entries.get("plan-outcome.json", {}).get("bytes", 65537) > 65536:
        raise ValueError("missing rehearsal plan outcome")
    plan = json.loads((root / "plan-outcome.json").read_bytes())
    task_results = plan["tasks"]
    task_paths = sorted((root / "tasks").glob("*"))
    task_statuses = {result["task_id"]: result["status"] for result in task_results}
    if (plan["completed_tasks"] != len(task_results) or len(task_statuses) != len(task_results)
            or set(task_statuses) != {task.name for task in task_paths}):
        raise ValueError("rehearsal plan task inventory mismatch")
    for task in task_paths:
        if not task.is_dir() or not TASK_RE.fullmatch(task.name):
            raise ValueError("invalid rehearsal task directory")
        prefix = f"tasks/{task.name}/"
        task_files = {name.removeprefix(prefix): value for name, value in entries.items()
                      if name.startswith(prefix)}
        if sum(x["bytes"] for x in task_files.values()) > MAX_TASK_EVIDENCE:
            raise ValueError("task evidence exceeds archive cap")
        if set(task_files) - NONRUNTIME:
            if task_files.get("core-credential-redaction.json", {}).get("bytes", 8193) > 8192:
                raise ValueError("missing or oversized credential redaction receipt")
            receipt = json.loads((task / "core-credential-redaction.json").read_bytes())
            if (receipt.get("status") != "PASS" or receipt.get("task_id") != task.name
                    or receipt.get("credential_values_found_after_redaction") != 0):
                raise ValueError("credential redaction gate failed")
        inventory_ref = task_files.pop("evidence-inventory.json")
        task_files.pop("outcome.json")
        outcome = json.loads((task / "outcome.json").read_bytes())
        inventory = json.loads((task / "evidence-inventory.json").read_bytes())
        expected = [{"path": name, **task_files[name]}
                    for name in sorted(task_files, key=PurePosixPath)]
        if (outcome.get("task_id") != task.name or outcome.get("status") != task_statuses[task.name]
                or outcome.get("evidence_inventory_sha256") != inventory_ref["sha256"]
                or inventory != {"version": 1, "task_id": task.name,
                                 "includes_outcome": False, "files": expected}):
            raise ValueError("task evidence inventory mismatch")

    manifest = (json.dumps({"version": 1, "entries": entries},
                           sort_keys=True, separators=(",", ":")) + "\n").encode()
    if "archive-manifest.json" in entries:
        raise ValueError("reserved archive manifest path")
    with ZipFile(destination, "x", compression=ZIP_DEFLATED, compresslevel=1) as archive:
        for name in entries:
            archive.write(root / name, name)
        archive.writestr("archive-manifest.json", manifest)
    with ZipFile(destination) as archive:
        if archive.namelist() != [*entries, "archive-manifest.json"]:
            raise ValueError("archive entry inventory mismatch")
        if archive.read("archive-manifest.json") != manifest:
            raise ValueError("archive manifest changed")
        for name, record in entries.items():
            if archive.getinfo(name).file_size != record["bytes"]:
                raise ValueError("archive entry size changed")
            with archive.open(name) as stream:
                if identity(stream, record["bytes"]) != record:
                    raise ValueError("extracted archive entry differs from inventory")
    print(f"rehearsal_archive_files={len(entries)} uncompressed_bytes={total}")


if __name__ == "__main__":
    seal(Path(sys.argv[1]), Path(sys.argv[2]))
