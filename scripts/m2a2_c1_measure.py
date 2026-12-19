#!/usr/bin/env python3
"""Independent C1 per-arm measurement and matched calibration evaluator.

This tool validates retained evidence only. It does not run a workload and does
not derive production resource budgets or adaptive-policy thresholds.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
from pathlib import Path
import re
import statistics
import sys

from m2_resource_evidence import (CATEGORIES, ROLES, integer, metric,
                                  native_observation, owned_observation,
                                  process_and_cgroup, series)
from m2a2_c1_schedule import POPULATION, TENANT, generate, schedule
from m2a2_c1_schedule import classify_response

VERSION = 1
EVALUATOR = "m2a2-c1-independent-measurement-v1"
MAX_EVIDENCE = 32 << 20
MIN_COVERAGE_FRACTION = 0.80
MAX_SAMPLE_GAP_NS = 2_500_000_000
TASK_RE = re.compile(r"m2a2-c1-(steady|burst)-ci\.([A-Za-z0-9]{6})\Z")
REVISION = re.compile(r"[0-9a-f]{40}\Z")
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
CONFIG = Path(__file__).with_name("m2a2_c1_manifest_config.json")
PROTOCOL_REVISION = "c1-native-coverage-v3"
REQUIRED_HARNESS = frozenset({
    "scripts/m2a2_c1_fixture.py", "scripts/m2a2_c1_schedule.py",
    "scripts/m2a2_c1_infra.sh", "scripts/m2_resource_sample.py",
    "ingestor/cmd/kafkaready/main.go",
    "scripts/m2_resource_evidence.py", "scripts/run_bounded.py",
    "scripts/resource_preflight.py", "scripts/m2a2_c1_workflow_gate.py",
    "scripts/m2a2_c1_process_cleanup.py",
    "scripts/m2a2_c1_container_cleanup.py",
    "scripts/m2a2_c1_manifest_config.json",
})


class IncompleteEvidence(Exception):
    pass


class InvalidEvidence(Exception):
    pass


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise InvalidEvidence("duplicate JSON object key")
        result[key] = value
    return result


def _json(path: Path):
    if path.is_symlink() or not path.is_file():
        raise IncompleteEvidence(f"missing required evidence: {path.name}")
    try:
        return json.loads(path.read_bytes(), object_pairs_hook=_pairs,
                          parse_constant=lambda value: (_ for _ in ()).throw(
                              InvalidEvidence("non-finite JSON value")))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise InvalidEvidence(f"malformed JSON evidence: {path.name}") from exc


def _jsonl(path: Path):
    if path.is_symlink() or not path.is_file():
        raise IncompleteEvidence(f"missing required evidence: {path.name}")
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise IncompleteEvidence(f"unreadable required evidence: {path.name}") from exc
    if data and not data.endswith(b"\n"):
        raise InvalidEvidence(f"unterminated JSONL evidence: {path.name}")
    rows = []
    for number, line in enumerate(data.splitlines(), 1):
        if not line:
            raise InvalidEvidence(f"blank JSONL row in {path.name}:{number}")
        try:
            rows.append(json.loads(line, object_pairs_hook=_pairs))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise InvalidEvidence(f"malformed JSONL row in {path.name}:{number}") from exc
    return rows


def _tree_size(root: Path, exclude: Path | None = None) -> int:
    total = 0
    for item in root.rglob("*"):
        if exclude is not None and item.absolute() == exclude.absolute():
            continue
        if item.is_symlink():
            raise InvalidEvidence("linked retained evidence path")
        if item.is_file():
            total += item.stat().st_size
            if total > MAX_EVIDENCE:
                raise InvalidEvidence("retained evidence exceeds the registered 32 MiB cap")
    return total


def _result(name: str, status: str, detail=None):
    row = {"invariant": name, "status": status}
    if detail is not None:
        row["detail"] = detail
    return row


def _outcome(report: dict, *, hard_fail: list[str], gaps: list[str], blocked: bool = False):
    # Failure precedence: contradictions/safety/correctness failures always
    # dominate admission, missing samples, and other incomplete evidence.
    if hard_fail:
        return "FAIL"
    if blocked:
        return "BLOCKED"
    if gaps:
        return "INCONCLUSIVE"
    return "PASS"


def _read_correctness(root: Path, path: Path, manifest_bytes: bytes,
                      task: str, arm: str, revision: str) -> dict:
    correctness = _json(path)
    if (correctness.get("version") != 1 or
            correctness.get("evaluator") != "m2a2-c1-independent-oracle-v1"):
        raise InvalidEvidence("correctness report schema/evaluator is unsupported")
    if correctness.get("correctness_outcome") not in ("PASS", "INCOMPLETE", "FAIL"):
        raise InvalidEvidence("correctness report has an invalid outcome")
    fixture = correctness.get("fixture")
    if (not isinstance(fixture, dict) or fixture.get("task_id") != task or
            fixture.get("arm") != arm or fixture.get("source_revision") != revision or
            fixture.get("manifest_sha256") != _sha(manifest_bytes) or
            fixture.get("expected_population") != POPULATION or fixture.get("tenant") != TENANT):
        raise InvalidEvidence("correctness report is stale or bound to different fixture evidence")
    if correctness["correctness_outcome"] == "FAIL":
        raise InvalidEvidence("independent correctness oracle reported FAIL")
    return correctness


def _validate_host_sample(sample: object) -> dict:
    fields = {"mem_available_bytes", "swap_total_bytes", "swap_free_bytes",
              "swap_used_bytes", "memory_pressure"}
    if not isinstance(sample, dict) or set(sample) != fields:
        raise InvalidEvidence("host resource sample schema mismatch")
    vals = {name: integer(sample.get(name), name) for name in fields - {"memory_pressure"}}
    if (vals["swap_free_bytes"] > vals["swap_total_bytes"] or
            vals["swap_used_bytes"] != vals["swap_total_bytes"] - vals["swap_free_bytes"]):
        raise InvalidEvidence("host swap observations contradict")
    pressure = sample["memory_pressure"]
    if not isinstance(pressure, dict) or set(pressure) != {"some", "full"}:
        raise InvalidEvidence("host memory pressure scope is missing")
    normalized = {}
    for kind, value in pressure.items():
        if not isinstance(value, dict) or set(value) != {"avg10", "total_us"}:
            raise InvalidEvidence("host pressure sample schema mismatch")
        avg = value["avg10"]
        if type(avg) not in (int, float) or not math.isfinite(avg) or not 0 <= avg <= 100:
            raise InvalidEvidence("invalid host pressure average")
        normalized[kind] = {"avg10": float(avg), "total_us": integer(value["total_us"], "pressure total")}
    return {**vals, "memory_pressure": normalized}


def _bin_index(offset: float) -> int:
    return min(7, max(0, int(offset // 10.0)))


def _offer_window_counts(arm: str, offsets: list[float]) -> list[int]:
    counts = [0] * 8
    for offset in offsets:
        if offset < 0 or offset >= 80:
            raise InvalidEvidence("actual offer falls outside common 80-second window")
        if arm == "steady":
            counts[_bin_index(offset)] += 1
        elif any(start <= offset < start + 10 for start in (0, 20, 40, 60)):
            counts[_bin_index(offset)] += 1
        else:
            raise InvalidEvidence("burst offer occurred outside a registered burst window")
    return counts


def _container_receipt(root: Path, task: str, suffix: str) -> dict | None:
    name = f"{task}-{suffix}"
    receipt_path = root / f"{name}-cleanup.json"
    memory_path = root / f"{name}-last-live-memory.txt"
    if not receipt_path.is_file():
        return None
    receipt = _json(receipt_path)
    keys = {"version", "task_id", "container_name", "before", "after",
            "stop_attempted", "stop_exit_code", "remove_exit_code",
            "memory_capture", "removed_verified", "error_category"}
    if (not isinstance(receipt, dict) or set(receipt) != keys or
            type(receipt["version"]) is not int or receipt["version"] != 1 or
            receipt["task_id"] != task or receipt["container_name"] != name or
            receipt["removed_verified"] is not True or receipt["error_category"] is not None or
            type(receipt["remove_exit_code"]) is not int or receipt["remove_exit_code"] != 0 or
            receipt["memory_capture"] != "observed"):
        raise InvalidEvidence(f"{suffix} container cleanup receipt is missing or contradictory")
    before, after = receipt["before"], receipt["after"]
    required = {"id", "name", "task", "status", "exit_code", "oom_killed",
                "memory", "memory_swap", "pids_limit"}
    if (not isinstance(before, dict) or not isinstance(after, dict) or
            set(before) != required or set(after) != required or
            any(row["name"] != "/" + name or row["task"] != task or
                not isinstance(row["id"], str) or not HEX64.fullmatch(row["id"]) or
                type(row["exit_code"]) is not int or type(row["oom_killed"]) is not bool or
                any(type(row[key]) is not int for key in ("memory", "memory_swap", "pids_limit"))
                for row in (before, after)) or
            before["id"] != after["id"] or
            any(before[key] != after[key] for key in ("memory", "memory_swap", "pids_limit")) or
            before["status"] != "running" or after["status"] != "exited" or
            receipt["stop_attempted"] is not True or
            type(receipt["stop_exit_code"]) is not int or receipt["stop_exit_code"] != 0 or
            after["exit_code"] not in (0, 143) or
            before["oom_killed"] or after["oom_killed"]):
        raise InvalidEvidence(f"{suffix} container identity, stop transition, or OOM state is invalid")
    memory_limit, pids_limit = after["memory"], after["pids_limit"]
    cap = 768 * 1024 * 1024
    if memory_limit != cap or after["memory_swap"] != cap or pids_limit != 256:
        raise InvalidEvidence(f"{suffix} service resource limits differ from registered C1 caps")
    if memory_path.is_symlink() or not memory_path.is_file():
        return None
    lines = memory_path.read_text().splitlines()
    if len(lines) < 2:
        raise InvalidEvidence(f"{suffix} final cgroup memory evidence is incomplete")
    peak = integer(int(lines[0]), f"{suffix} cgroup memory peak")
    events = {}
    swap_current = None
    for line in lines[1:]:
        parts = line.split()
        if len(parts) == 2 and parts[0] in {"low", "high", "max", "oom", "oom_kill"}:
            events[parts[0]] = integer(int(parts[1]), f"{suffix} memory event")
        elif len(parts) == 1 and parts[0].isdigit():
            swap_current = int(parts[0])
    if not {"max", "oom", "oom_kill"} <= events.keys() or swap_current is None:
        raise InvalidEvidence(f"{suffix} cgroup event/swap evidence is malformed")
    if peak > cap or any(events[key] > 0 for key in ("max", "oom", "oom_kill")) or swap_current > 0:
        raise InvalidEvidence(f"{suffix} service hit a memory/swap limit event")
    return {"status": after["status"], "exit_code": after["exit_code"], "oom_killed": False,
            "container_id": after["id"], "removed_verified": True,
            "memory_limit_bytes": memory_limit, "pids_limit": pids_limit,
            "memory_peak_bytes": peak, "memory_events": events,
            "swap_current_bytes": swap_current}


def _runner_receipt(root: Path, task: str, role: str, limit_mib: int) -> dict | None:
    path = root / f"{role}.log"
    if path.is_symlink() or not path.is_file():
        return None
    if path.stat().st_size > 1_000_000:
        raise InvalidEvidence(f"{role} process log exceeds its retained bound")
    found = None
    for line in reversed(path.read_text(errors="replace").splitlines()):
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(item, dict) and "peak_process_group_rss_bytes" in item:
            found = item
            break
    if found is None:
        return None
    if (not isinstance(found.get("command"), list) or type(found.get("peak_process_group_rss_bytes")) is not int or
            type(found.get("exit_code")) is not int or found.get("stop_reason") not in (None, "signal 15") or
            found["peak_process_group_rss_bytes"] > limit_mib * 1024 * 1024):
        raise InvalidEvidence(f"{role} bounded runner evidence records a limit or lifecycle violation")
    return {"peak_process_group_rss_bytes": found["peak_process_group_rss_bytes"],
            "exit_code": found["exit_code"], "stop_reason": found["stop_reason"]}


def _validate_host_process_cleanup(root: Path, task: str, receipt: dict) -> dict:
    required = {"version", "task_id", "verified", "registered_count", "processes", "reasons"}
    if (not isinstance(receipt, dict) or set(receipt) != required or receipt.get("version") != 1 or
            receipt.get("task_id") != task or receipt.get("verified") is not True or
            type(receipt.get("registered_count")) is not int or receipt["registered_count"] != 3 or
            receipt.get("reasons") != [] or not isinstance(receipt.get("processes"), list) or
            len(receipt["processes"]) != 3):
        raise InvalidEvidence("task-owned host process cleanup receipt is missing, malformed, or failed")

    registrations_path = root / "host-process-registered.tsv"
    if registrations_path.is_symlink() or not registrations_path.is_file():
        raise InvalidEvidence("task-owned host process registration evidence is missing or unsafe")
    data = registrations_path.read_bytes()
    if len(data) > 100_000 or not data.endswith(b"\n"):
        raise InvalidEvidence("task-owned host process registration evidence is malformed")
    registered = []
    for line in data.decode("utf-8").splitlines():
        fields = line.split("\t")
        if len(fields) != 2 or not fields[0].isdigit():
            raise InvalidEvidence("task-owned host process registration row is malformed")
        registered.append((int(fields[0]), fields[1]))
    if len(registered) != 3 or len(set(registered)) != 3:
        raise InvalidEvidence("task-owned host process registration membership is inconsistent")

    receipt_roles = {}
    expected_fields = {"role", "disposition", "monitor_pid", "monitor_start_ticks",
                       "group_id", "group_stopped", "monitor_observation", "active_group_members"}
    for row in receipt["processes"]:
        if (not isinstance(row, dict) or set(row) != expected_fields or
                row.get("role") not in {"ingestor", "processor", "sampler"} or
                row["role"] in receipt_roles):
            raise InvalidEvidence("task-owned host process cleanup role record is malformed")
        if (row.get("disposition") != "already_stopped_verified" or
                type(row.get("monitor_pid")) is not int or
                not isinstance(row.get("monitor_start_ticks"), str) or
                not row["monitor_start_ticks"].isdigit() or
                type(row.get("group_id")) is not int or type(row.get("group_stopped")) is not bool or
                row["group_stopped"] is not True or row.get("monitor_observation") not in ("absent", "zombie") or
                row.get("active_group_members") != []):
            raise InvalidEvidence("task-owned host process termination is not independently supported")
        receipt_roles[row["role"]] = row

    if set(receipt_roles) != {"ingestor", "processor", "sampler"}:
        raise InvalidEvidence("task-owned host process cleanup is missing a registered role")
    for role, row in receipt_roles.items():
        identity_path = root / f"{role}-identity.json"
        status_path = root / f"{role}-runner-status.json"
        # A verified cleanup receipt claims these durable records were the
        # basis of its conclusion. Their later absence is contradictory
        # lifecycle evidence, not merely a low-coverage observation.
        if (identity_path.is_symlink() or not identity_path.is_file() or
                status_path.is_symlink() or not status_path.is_file()):
            raise InvalidEvidence(f"{role} cleanup receipt is missing its durable identity or termination evidence")
        identity = _json(identity_path)
        status = _json(status_path)
        expected_status = f"/tmp/{task}/{role}-runner-status.json"
        if (set(identity) != {"task_id", "role", "monitor_pid", "monitor_start_ticks", "status_file"} or
                identity.get("task_id") != task or identity.get("role") != role or
                identity.get("status_file") != expected_status or
                identity.get("monitor_pid") != row["monitor_pid"] or
                identity.get("monitor_start_ticks") != row["monitor_start_ticks"] or
                (row["monitor_pid"], expected_status) not in registered):
            raise InvalidEvidence(f"{role} cleanup record does not match its durable process identity")
        if (set(status) != {"monitor_pid", "group_id", "group_stopped"} or
                status.get("monitor_pid") != row["monitor_pid"] or
                status.get("group_id") != row["group_id"] or status.get("group_stopped") is not True):
            raise InvalidEvidence(f"{role} cleanup record does not match its runner termination status")
    return {"registered_count": len(registered), "roles": sorted(receipt_roles)}


def evaluate_arm(evidence_dir: Path, *, correctness_path: Path | None = None,
                 report_path: Path | None = None) -> dict:
    """Validate one retained C1 measurement package without trusting its reducer."""
    root = evidence_dir
    report = {"version": VERSION, "evaluator": EVALUATOR, "fixture": {},
              "provenance": {}, "invariants": [], "coverage": {}, "stimulus": {},
              "measurements": {}, "evidence_gaps": [], "reasons": [],
              "measurement_outcome": "FAIL"}
    hard_fail: list[str] = []
    gaps: list[str] = []
    blocked = False
    try:
        if root.is_symlink() or not root.is_dir():
            raise IncompleteEvidence("measurement evidence directory is missing or linked")
        report["provenance"]["retained_bytes"] = _tree_size(root, report_path)
        # Admission happens before manifest creation/task startup in the
        # production adapter. Preserve that distinct BLOCKED outcome even
        # though a denied fixture correctly has no manifest or samples.
        early_outcome_path = root / "outcome.json"
        early_admission_path = root / "resource-admission.json"
        if early_outcome_path.is_file() and early_admission_path.is_file():
            early_outcome = _json(early_outcome_path)
            early_admission = _json(early_admission_path)
            early_task_stage = any(isinstance(row, dict) and row.get("name") == "task" and
                                   row.get("status") == "PASS"
                                   for row in early_outcome.get("stages", []))
            if early_admission.get("admitted") is False or early_admission.get("exit_code") != 0:
                if (early_outcome.get("status") == "BLOCKED" and not early_task_stage and
                        not (root / "resource-samples.jsonl").exists()):
                    report["fixture"] = {"task_id": early_outcome.get("task_id"),
                                          "arm": early_outcome.get("arm")}
                    report["measurement_outcome"] = "BLOCKED"
                    report["reasons"] = ["registered admission denied before task creation"]
                    report["invariants"].append(_result("admission_and_execution_order", "BLOCKED"))
                    report["invariants"].append(_result("overall_measurement", "BLOCKED"))
                    return report
                raise InvalidEvidence("admission denied or malformed after task execution began")
        manifest_path = root / "manifest.json"
        manifest_bytes = manifest_path.read_bytes() if manifest_path.is_file() and not manifest_path.is_symlink() else None
        if manifest_bytes is None:
            raise IncompleteEvidence("missing required evidence: manifest.json")
        manifest = _json(manifest_path)
        required_manifest = {"version", "seed", "run", "population", "tenant", "partitions",
                             "timestamp", "window_seconds", "max_record_bytes", "max_source_bytes",
                             "records", "task_id", "arm", "schedule_seconds", "source_revision",
                             "manifest_config_sha256"}
        if not isinstance(manifest, dict) or set(manifest) != required_manifest:
            raise InvalidEvidence("registered manifest schema mismatch")
        task = manifest.get("task_id")
        match = TASK_RE.fullmatch(task) if isinstance(task, str) else None
        arm = match.group(1) if match else None
        if not match or arm != manifest.get("arm") or manifest.get("run") != match.group(2):
            raise InvalidEvidence("task, arm, and manifest run identity disagree")
        revision = manifest.get("source_revision")
        if not isinstance(revision, str) or not REVISION.fullmatch(revision):
            raise InvalidEvidence("manifest source revision is invalid")
        config_path = root / "registered-manifest-config.json"
        config_bytes = config_path.read_bytes() if config_path.is_file() and not config_path.is_symlink() else None
        if config_bytes is None:
            raise IncompleteEvidence("missing registered-manifest-config.json")
        if config_bytes != CONFIG.read_bytes() or manifest.get("manifest_config_sha256") != _sha(config_bytes):
            raise InvalidEvidence("registered configuration or digest differs")
        config = json.loads(config_bytes)
        if config.get("measurement_protocol_revision") != PROTOCOL_REVISION:
            raise InvalidEvidence("registered C1 measurement protocol revision differs")
        try:
            generated = generate(match.group(2), manifest.get("timestamp"), now=manifest.get("timestamp"))
        except (ValueError, TypeError) as exc:
            raise InvalidEvidence("manifest population cannot be independently regenerated") from exc
        if (manifest.get("version") != generated["version"] or manifest.get("seed") != generated["seed"] or
                manifest.get("population") != POPULATION or manifest.get("tenant") != TENANT or
                manifest.get("partitions") != 1 or manifest.get("window_seconds") != 80 or
                manifest.get("records") != generated["records"] or
                manifest.get("schedule_seconds") != schedule(arm)):
            raise InvalidEvidence("registered semantic population or schedule mismatch")
        report["fixture"] = {"task_id": task, "arm": arm, "run_id": match.group(2),
                              "source_revision": revision, "manifest_sha256": _sha(manifest_bytes),
                              "manifest_config_sha256": _sha(config_bytes),
                              "measurement_protocol_revision": PROTOCOL_REVISION,
                              "population": POPULATION, "tenant": TENANT, "partitions": 1}
        correctness_file = correctness_path or root / "reconciliation.json"
        correctness = _read_correctness(root, correctness_file, manifest_bytes, task, arm, revision)
        correctness_result = correctness.get("correctness_outcome")
        if correctness_result == "FAIL":
            hard_fail.append("independent correctness oracle reported FAIL")
        elif correctness_result == "INCOMPLETE":
            gaps.append("independent correctness outcome is INCOMPLETE")
        report["invariants"].append(_result("independent_correctness_binding", "PASS" if correctness_result == "PASS" else correctness_result))

        outcome = _json(root / "outcome.json")
        if outcome.get("task_id") != task or outcome.get("arm") != arm:
            raise InvalidEvidence("fixture outcome belongs to another task or arm")
        harness = outcome.get("harness_sha256")
        if not isinstance(harness, dict) or not harness or any(
                not isinstance(name, str) or not HEX64.fullmatch(digest or "")
                for name, digest in harness.items()):
            raise InvalidEvidence("fixture harness provenance is missing or malformed")
        if set(harness) != REQUIRED_HARNESS:
            raise InvalidEvidence("fixture harness provenance inventory differs from the registered adapter")
        for name, digest in harness.items():
            source = Path(__file__).resolve().parents[1] / name
            if not source.is_file() or _sha(source.read_bytes()) != digest:
                raise InvalidEvidence(f"fixture harness source digest is stale or mismatched: {name}")
        admission_file = _json(root / "resource-admission.json")
        admission_ok = (admission_file.get("profile") == "m2a2-c1" and
                        admission_file.get("admitted") is True and admission_file.get("exit_code") == 0)
        task_started = any(isinstance(row, dict) and row.get("name") == "task" and row.get("status") == "PASS"
                           for row in outcome.get("stages", []))
        if not admission_ok:
            no_execution = (outcome.get("status") == "BLOCKED" and not task_started and
                            not (root / "resource-samples.jsonl").exists())
            if no_execution:
                blocked = True
            else:
                hard_fail.append("admission denied or malformed after execution began")
        if outcome.get("status") == "FAIL" or outcome.get("cleanup") == "FAIL":
            hard_fail.append("fixture execution or cleanup failed")
        elif outcome.get("status") != "FIXTURE_COMPLETE_UNRECONCILED":
            if not blocked:
                gaps.append("fixture did not produce a complete execution outcome")
        if outcome.get("cleanup") != "PASS":
            if outcome.get("cleanup") == "FAIL":
                hard_fail.append("fixture cleanup failed")
            else:
                gaps.append("fixture cleanup receipt is missing or incomplete")
        if not task_started and not blocked:
            gaps.append("task-owned execution stage is incomplete")
        if outcome.get("schedule_elapsed_seconds") is None:
            gaps.append("actual schedule elapsed receipt is missing")
        elif type(outcome.get("schedule_elapsed_seconds")) not in (int, float) or not 0 <= outcome["schedule_elapsed_seconds"] <= 90:
            hard_fail.append("actual schedule exceeded its 90-second bound")
        if blocked:
            report["fixture"].update({"admission_profile": admission_file.get("profile"), "admitted": False})
            report["reasons"].extend(hard_fail or ["registered admission denied before task creation"])
            report["evidence_gaps"] = gaps
            report["measurement_outcome"] = "FAIL" if hard_fail else "BLOCKED"
            report["invariants"].append(_result("admission_and_execution_order", report["measurement_outcome"]))
            return report

        cleanup_summary = None
        cleanup_path = root / "host-process-cleanup.json"
        if cleanup_path.is_symlink() or not cleanup_path.is_file():
            hard_fail.append("task-owned host process cleanup receipt is missing or unsafe")
        else:
            cleanup = _json(cleanup_path)
            cleanup_summary = _validate_host_process_cleanup(root, task, cleanup)
            report["measurements"]["host_process_cleanup"] = cleanup_summary
            report["invariants"].append(_result("host_process_cleanup", "PASS", cleanup_summary))
        container_receipts = {}
        for suffix in ("kafka", "ch"):
            item = _container_receipt(root, task, suffix)
            if item is None:
                gaps.append(f"task-owned {suffix} final cgroup limit/cleanup receipt is missing")
            else:
                container_receipts[suffix] = item
        launch_receipts = {}
        for role, ceiling in (("ingestor", 128), ("processor", 384), ("sampler", 64)):
            launch = _json(root / f"{role}-launch.json")
            if (launch.get("task_id") != task or launch.get("role") != role or
                    not isinstance(launch.get("binary"), str) or not launch["binary"].startswith("/") or
                    not HEX64.fullmatch(launch.get("binary_sha256", "")) or
                    type(launch.get("timeout_seconds")) is not int or launch["timeout_seconds"] not in range(1, 1801) or
                    launch.get("address_space_gib") not in (1, 2) or
                    launch.get("process_group_rss_ceiling_mib") != ceiling or
                    launch.get("reserve_gib") != 2):
                raise InvalidEvidence(f"{role} launch provenance or registered limit is invalid")
            if role == "sampler":
                sampling = launch.get("sampling_config")
                if (not isinstance(sampling, dict) or sampling.get("interval_seconds") != 1.0 or
                        type(sampling.get("maximum_observation_seconds")) is not int or
                        not 600 <= sampling["maximum_observation_seconds"] <= 1200 or
                        sampling.get("metrics_endpoint") != "http://127.0.0.1:19194/metrics" or
                        sampling.get("host_resource_scope") != "host-wide" or
                        not isinstance(sampling.get("sampler_source"), str) or
                        not Path(sampling["sampler_source"]).is_absolute() or
                        not HEX64.fullmatch(sampling.get("sampler_source_sha256", ""))):
                    raise InvalidEvidence("sampler instrumentation configuration is invalid")
                sampler_source = Path(sampling["sampler_source"])
                if sampler_source.is_file() and _sha(sampler_source.read_bytes()) != sampling["sampler_source_sha256"]:
                    hard_fail.append("sampler instrumentation digest differs from retained source")
                elif not sampler_source.is_file():
                    gaps.append("sampler source file is unavailable for instrumentation digest verification")
            if role == "processor":
                fixed = launch.get("fixed_config")
                required_fixed = {"ledger_v2": True, "trusted_writer_acl_verified": True,
                                  "expected_generation_fence": True, "native_statistics_interval_ms": 2000,
                                  "clickhouse_max_inflight_requests": 1, "batch_size_records": 1000,
                                  "batch_max_bytes": 8388608, "flush_interval_ms": 500,
                                  "metrics_port": 19194}
                if (fixed != required_fixed or not HEX64.fullmatch(launch.get("fixed_config_sha256", "")) or
                        _sha(json.dumps(fixed, sort_keys=True, separators=(",", ":")).encode()) != launch["fixed_config_sha256"]):
                    raise InvalidEvidence("processor fixed configuration receipt is invalid")
                expected_frontier = correctness.get("frontier", {})
                if (launch.get("task_topic") != expected_frontier.get("topic") or
                        launch.get("task_group") != task + ".group" or
                        launch.get("expected_topic_generation") != expected_frontier.get("generation") or
                        expected_frontier.get("partition") != 0):
                    raise InvalidEvidence("processor topic/group/generation launch binding differs from correctness evidence")
            launch_receipts[role] = launch
        runner_receipts = {}
        for role, ceiling in (("ingestor", 128), ("processor", 384), ("sampler", 64)):
            item = _runner_receipt(root, task, role, ceiling)
            if item is None:
                gaps.append(f"{role} bounded-runner exit/peak receipt is unavailable")
            else:
                runner_receipts[role] = item

        anchor = outcome.get("schedule_clock_anchor")
        if (not isinstance(anchor, dict) or set(anchor) != {"unix_ns", "monotonic_ns", "uncertainty_ns"}):
            gaps.append("offer-to-sampler clock bridge is missing")
            anchor = None
        else:
            anchor_unix = integer(anchor.get("unix_ns"), "schedule anchor unix time", True)
            anchor_mono = integer(anchor.get("monotonic_ns"), "schedule anchor monotonic time", True)
            uncertainty = integer(anchor.get("uncertainty_ns"), "schedule clock uncertainty")
            if uncertainty > 10_000_000:
                hard_fail.append("offer-to-sampler clock anchor uncertainty exceeds 10 ms")
        offers_doc = _json(root / "offer-receipts.json")
        if (offers_doc.get("version") != 1 or offers_doc.get("task_id") != task or
                offers_doc.get("arm") != arm or offers_doc.get("window_seconds") != 80 or
                not isinstance(offers_doc.get("receipts"), list)):
            raise InvalidEvidence("offer receipts schema or provenance mismatch")
        offers = offers_doc["receipts"]
        if len(offers) != POPULATION:
            gaps.append(f"offer receipt population is {len(offers)}, expected {POPULATION}")
        offsets = schedule(arm)
        receipt_ids = [row.get("event_id") for row in offers if isinstance(row, dict)]
        expected_ids = [row["event_id"] for row in manifest["records"]]
        if receipt_ids != expected_ids:
            hard_fail.append("offer identity sequence differs from registered manifest")
        actual_offsets, ack_latencies, dispositions = [], [], {"acknowledged": 0}
        previous_completion = None
        for index, row in enumerate(offers):
            if not isinstance(row, dict):
                raise InvalidEvidence("offer receipt row is not an object")
            scheduled = row.get("scheduled_monotonic")
            offered = row.get("offered_monotonic")
            completed = row.get("completed_monotonic")
            if any(type(v) not in (int, float) or not math.isfinite(v) for v in (scheduled, offered, completed)):
                raise InvalidEvidence("offer timing value is missing or malformed")
            if (row.get("scheduled_offset_seconds") != offsets[index] or
                    abs(scheduled - (offers_doc.get("start_monotonic", 0) + offsets[index])) > 1e-6 or
                    offered - scheduled < -0.010 or offered - scheduled > 0.250 or completed < offered or
                    (previous_completion is not None and completed < previous_completion)):
                hard_fail.append("actual offer timing or sender lateness violates registered schedule")
            previous_completion = completed
            actual_offsets.append(offered - offers_doc["start_monotonic"])
            disposition = row.get("acknowledgement")
            body = row.get("response_body_base64")
            if body is None:
                response = None
                if row.get("response_bytes_observed") is not None or row.get("response_sha256") is not None:
                    raise InvalidEvidence("absent response body contradicts response length/hash")
            else:
                try:
                    response = base64.b64decode(body, validate=True)
                except (ValueError, TypeError) as exc:
                    raise InvalidEvidence("HTTP response body is malformed base64") from exc
                if (len(response) > 4096 or row.get("response_bytes_observed") != len(response) or
                        row.get("response_sha256") != _sha(response)):
                    raise InvalidEvidence("HTTP response length/hash differs from retained bytes")
            observed_disposition = classify_response({"status": row.get("http_status"), "body": response})
            if row.get("response_complete") is not True:
                observed_disposition = "ambiguous"
            if disposition != observed_disposition:
                raise InvalidEvidence("acknowledgement disposition contradicts retained HTTP response")
            dispositions[disposition] = dispositions.get(disposition, 0) + 1
            if disposition == "acknowledged":
                ack_latencies.append(completed - offered)
        scheduled_counts = [200] * 8 if arm == "steady" else [400, 0, 400, 0, 400, 0, 400, 0]
        actual_counts = _offer_window_counts(arm, actual_offsets) if actual_offsets else [0] * 8
        if actual_counts != scheduled_counts:
            gaps.append("actual offer counts do not establish every registered schedule window")
        scheduled_window_rates = [20.0] * 8 if arm == "steady" else [40.0, 0.0] * 4
        observed_window_rates = [count / 10.0 for count in actual_counts]
        report["stimulus"] = {"offered_count": len(offers), "scheduled_rates_per_second": {
                                   "per_10_second_window": scheduled_window_rates},
                               "observed_rates_per_second": {"common_80_second_window": len(offers) / 80.0,
                                   "per_10_second_window": observed_window_rates,
                                   "active_windows_only": (sum(actual_counts) / 40.0 if arm == "burst" else None),
                                   "active_offer_span": (len(offers) / (max(actual_offsets)-min(actual_offsets))
                                                         if len(actual_offsets) > 1 and max(actual_offsets) > min(actual_offsets)
                                                         else None)},
                               "scheduled_window_counts": scheduled_counts,
                               "observed_window_counts": actual_counts,
                               "acknowledged_count": dispositions.get("acknowledged", 0),
                               "acknowledgement_dispositions": dispositions,
                               "acknowledgement_latency_seconds": {
                                   "samples": len(ack_latencies),
                                   "mean": statistics.fmean(ack_latencies) if ack_latencies else None,
                                   "p50": statistics.median(ack_latencies) if ack_latencies else None,
                                   "p95": (sorted(ack_latencies)[math.ceil(.95*len(ack_latencies))-1]
                                           if ack_latencies else None),
                                   "max": max(ack_latencies) if ack_latencies else None},
                               "acknowledgement_latency_is_not_durable_latency": True}

        if anchor is not None:
            offer_start_unix = anchor_unix + int((offers_doc["start_monotonic"] - anchor_mono / 1e9) * 1e9)
            window = (offer_start_unix, offer_start_unix + 80_000_000_000)
            if abs(offer_start_unix - anchor_unix) > 1_000_000_000:
                hard_fail.append("offer start is not adjacent to its clock anchor")
        else:
            window = None

        sampler_status = _json(root / "sampler-status.json")
        sample_rows = _jsonl(root / "resource-samples.jsonl")
        if (sampler_status.get("reason") != "stop_file" or sampler_status.get("error_type") is not None or
                sampler_status.get("samples") != len(sample_rows) or not sample_rows):
            hard_fail.append("sampler did not complete a bounded stop-file lifecycle")
        ended_ns = integer(sampler_status.get("ended_unix_ns"), "sampler end", True)
        sampler_identity = _json(root / "sampler-identity.json")
        sampler_status_file = _json(root / "sampler-runner-status.json")
        processor_identity = _json(root / "processor-identity.json")
        processor_status = _json(root / "processor-runner-status.json")
        for identity, role, status in ((sampler_identity, "sampler", sampler_status_file),
                                       (processor_identity, "processor", processor_status)):
            if (identity.get("task_id") != task or identity.get("role") != role or
                    type(identity.get("monitor_pid")) is not int or identity["monitor_pid"] <= 1 or
                    not isinstance(identity.get("monitor_start_ticks"), str) or
                    not identity["monitor_start_ticks"].isdigit() or
                    Path(identity.get("status_file", "")).name != f"{role}-runner-status.json" or
                    status.get("monitor_pid") != identity.get("monitor_pid") or
                    type(status.get("group_id")) is not int or status.get("group_stopped") is not True):
                hard_fail.append(f"{role} process/sampler lifecycle identity is invalid")
        if (type(outcome.get("cleanup_unix_ns")) is int and outcome.get("cleanup") == "PASS" and
                ended_ns > outcome["cleanup_unix_ns"]):
            hard_fail.append("sampler end timestamp follows its recorded cleanup boundary")

        expected_proc_pid = processor_identity.get("monitor_pid")
        expected_group = processor_status.get("group_id")
        sample_times, qualified_rows, unavailable_disappearances = [], [], 0
        native_samples = {role: [] for role in ROLES}
        owned_samples = {category: [] for category in CATEGORIES}
        owned_all = {}
        logical_current, logical_peak, detector_series, peak_concurrency = [], [], [], []
        request_started, request_failed, request_timeouts = [], [], []
        request_hist_sum, request_hist_count, inflight = [], [], []
        host_samples = []
        cgroup_event_series = []
        identity_seen = set()
        stale_native = {role: 0 for role in ROLES}
        nonqualifying_in_window = 0
        for sample in sample_rows:
            observed_ns = integer(sample.get("observed_unix_ns"), "sample observation time", True)
            sample_times.append(observed_ns)
            if sample.get("host_resources") is not None:
                host_samples.append((observed_ns, _validate_host_sample(sample["host_resources"])))
            if sample.get("status") != "observed":
                continue
            groups = sample.get("groups")
            if not isinstance(groups, list):
                raise InvalidEvidence("sampler process groups are malformed")
            if not groups:
                continue
            for group in groups:
                identity = (group.get("monitor_pid"), group.get("group_id"))
                if identity != (expected_proc_pid, expected_group):
                    hard_fail.append("sampled process group differs from registered processor identity")
                    continue
                identity_seen.add(identity)
                try:
                    qualified = process_and_cgroup({"status": "observed", "groups": [group]})
                except ValueError as exc:
                    hard_fail.append(f"invalid process/cgroup observation: {exc}")
                    continue
                if group.get("rss_unavailable_reason") == "group_disappeared":
                    unavailable_disappearances += 1
                    continue
                if not qualified:
                    continue
                rss, cpu, cg_current, cg_peak, shared = qualified[0]
                if rss > 384 << 20:
                    hard_fail.append("sampled processor RSS exceeded its 384 MiB cancellation ceiling")
                events = group["cgroup"]["memory_events"]
                if not {"max", "oom", "oom_kill"} <= events.keys():
                    raise InvalidEvidence("cgroup limit event counters are incomplete")
                cgroup_event_series.append(events)
                if window is not None and not window[0] <= observed_ns <= window[1]:
                    continue
                scrape_ns = sample.get("metrics_scrape_unix_ns")
                if (sample.get("metrics") is None or type(scrape_ns) is not int or
                        scrape_ns > observed_ns or observed_ns - scrape_ns > 2_000_000_000):
                    nonqualifying_in_window += 1
                    continue
                fields = series(sample["metrics"])
                qualified_rows.append((observed_ns, rss, cpu, cg_current, cg_peak, shared))
                for role in ROLES:
                    item = native_observation(fields, role, scrape_ns)
                    label = f'role="{role}"'
                    available = metric(fields, "processor_native_queue_sample_available", label)
                    if item is not None:
                        native_samples[role].append(item)
                    elif available == 1.0:
                        stale_native[role] += 1
                for category in CATEGORIES:
                    item = owned_observation(fields, category)
                    if item is not None:
                        owned_samples[category].append(item)
                # Preserve any additional registered owned estimate categories.
                categories = {labels[len('category="'):-1] for name, labels in fields
                              if name == "processor_owned_estimate_available" and labels.startswith('category="')}
                for category in categories - set(CATEGORIES):
                    item = owned_observation(fields, category)
                    if item is not None:
                        owned_all.setdefault(category, []).append(item)
                for name, target in (("processor_logical_buffered_payload_bytes", logical_current),
                                     ("processor_logical_buffered_payload_peak_bytes", logical_peak),
                                     ("processor_detector_series_tracked", detector_series),
                                     ("processor_clickhouse_requests_started_total", request_started),
                                     ("processor_clickhouse_request_failures_total", request_failed),
                                     ("processor_clickhouse_timeouts_total", request_timeouts),
                                     ("processor_clickhouse_inflight_requests", inflight),
                                     ("processor_clickhouse_peak_inflight_requests", peak_concurrency),
                                     ("processor_clickhouse_write_duration_seconds_sum", request_hist_sum),
                                     ("processor_clickhouse_write_duration_seconds_count", request_hist_count)):
                    value = metric(fields, name)
                    if value is not None:
                        target.append((observed_ns, float(value)))

        if sample_times != sorted(sample_times) or len(set(sample_times)) != len(sample_times):
            hard_fail.append("sample timestamps are duplicated or out of order")
        if ended_ns < max(sample_times, default=0):
            hard_fail.append("sampler lifecycle ended before its last retained sample")
        if window is None:
            gaps.append("common 80-second observation window cannot be aligned to sampler time")
            window_samples = []
            host_window = []
        else:
            window_samples = [row for row in qualified_rows if window[0] <= row[0] <= window[1]]
            host_window = [(t, row) for t, row in host_samples if window[0] <= t <= window[1]]
        expected_sample_count = 80
        minimum_samples = math.ceil(expected_sample_count * MIN_COVERAGE_FRACTION)
        sample_gaps = [b - a for a, b in zip([window[0]] + [r[0] for r in window_samples],
                                             [r[0] for r in window_samples] + [window[1]])] if window else []
        max_gap = max(sample_gaps, default=None)
        if len(window_samples) < minimum_samples or max_gap is None or max_gap > MAX_SAMPLE_GAP_NS:
            gaps.append("qualifying process/cgroup samples do not cover the common 80-second window")
        host_gaps = [b - a for a, b in zip([window[0]] + [t for t, _ in host_window],
                                            [t for t, _ in host_window] + [window[1]])] if window else []
        if len(host_window) < minimum_samples or not host_gaps or max(host_gaps) > MAX_SAMPLE_GAP_NS:
            gaps.append("host swap/pressure observations do not cover the common 80-second window")
        if identity_seen != {(expected_proc_pid, expected_group)}:
            gaps.append("no qualifying observation bound to the registered processor process group")
        if not window_samples or not any(row[1] > 0 and row[2] > 0 for row in window_samples):
            gaps.append("positive process-group RSS and CPU coverage is absent")
        if any(events.get(key, 0) > 0 for events in cgroup_event_series
               for key in ("max", "oom", "oom_kill")):
            hard_fail.append("cgroup memory max/OOM event counters are nonzero")
        if any(row["mem_available_bytes"] < (2 << 30) or
               row["memory_pressure"]["full"]["avg10"] > 5.0 for _, row in host_window):
            hard_fail.append("host memory reserve or full-pressure cancellation limit was breached")

        # The final quiet window ends at the observation boundary. A generation
        # produced within it may be scraped immediately after that boundary.
        if arm == "burst" and window is not None:
            for sample in sample_rows:
                observed_ns = sample.get("observed_unix_ns")
                scrape_ns = sample.get("metrics_scrape_unix_ns")
                if (sample.get("status") != "observed" or type(observed_ns) is not int or
                        not window[1] < observed_ns <= window[1] + 2_000_000_000 or
                        type(scrape_ns) is not int or scrape_ns > observed_ns or
                        observed_ns - scrape_ns > 2_000_000_000 or sample.get("metrics") is None):
                    continue
                if not any(group.get("monitor_pid") == expected_proc_pid and
                           group.get("group_id") == expected_group and
                           process_and_cgroup({"status": "observed", "groups": [group]})
                           for group in sample.get("groups", [])):
                    continue
                item = native_observation(series(sample["metrics"]), "consumer", scrape_ns)
                if item is not None and window[0] <= item["generated"] * 1_000_000_000 < window[1]:
                    native_samples["consumer"].append(item)
        active_generations = {role: sorted({item["generated"] for item in native_samples[role]}) for role in ROLES}
        unavailable_native = {role: 0 for role in ROLES}
        for sample in sample_rows:
            if sample.get("status") != "observed" or sample.get("metrics") is None:
                continue
            observed_ns = sample.get("observed_unix_ns")
            if window is not None and (type(observed_ns) is not int or not window[0] <= observed_ns <= window[1]):
                continue
            fields = series(sample["metrics"])
            for role in ROLES:
                available = metric(fields, "processor_native_queue_sample_available", f'role="{role}"')
                if available in (None, 0.0):
                    unavailable_native[role] += 1
        for role in ROLES:
            if not native_samples[role]:
                gaps.append(f"no fresh native queue observations for role {role}")
        if len(active_generations["consumer"]) < 2:
            gaps.append("fewer than two distinct fresh consumer native-statistics generations")
        for category in CATEGORIES:
            if not owned_samples[category]:
                gaps.append(f"owned resource category {category} has no qualifying observation")
        for values, label in ((logical_current, "logical payload occupancy"),
                              (logical_peak, "logical payload peak"),
                              (detector_series, "detector cardinality"),
                              (request_started, "ClickHouse request count"),
                              (request_failed, "ClickHouse request failures"),
                              (peak_concurrency, "ClickHouse peak concurrency"),
                              (request_hist_sum, "ClickHouse request duration sum"),
                              (request_hist_count, "ClickHouse request duration count")):
            if not values:
                gaps.append(f"{label} instrumentation is unavailable")

        def delta(series_rows, label):
            values = [v for _, v in series_rows]
            if not values:
                return None
            if any(a > b for a, b in zip(values, values[1:])):
                raise InvalidEvidence(f"{label} counter reset or decreased during one processor generation")
            return values[-1] - values[0]

        started_delta = delta(request_started, "request-started")
        failure_delta = delta(request_failed, "request-failure")
        timeout_delta = delta(request_timeouts, "request-timeout")
        duration_count = delta(request_hist_count, "request-duration count")
        duration_sum = delta(request_hist_sum, "request-duration sum")
        if started_delta is not None and started_delta <= 0:
            gaps.append("no ClickHouse write requests started during the observation window")
        if failure_delta not in (None, 0) or timeout_delta not in (None, 0):
            hard_fail.append("ClickHouse request failures or timeouts occurred during calibration")
        if any(v not in (0.0, 1.0) for _, v in inflight):
            hard_fail.append("ClickHouse request concurrency exceeded the registered one-request bound")
        if any(v > 1 for _, v in peak_concurrency):
            hard_fail.append("ClickHouse process-lifetime peak exceeded the one-request bound")
        if duration_count is not None and duration_sum is not None and duration_count > 0:
            mean_request_duration = duration_sum / duration_count
        else:
            mean_request_duration = None
            if duration_count != 0:
                gaps.append("ClickHouse request duration histogram has no qualifying observations")

        c1_membership = correctness.get("membership", {})
        ack_count = dispositions.get("acknowledged", 0)
        durable_count = c1_membership.get("durable_source_count")
        if type(c1_membership.get("definitively_acknowledged_count")) is int and c1_membership["definitively_acknowledged_count"] != ack_count:
            hard_fail.append("acknowledgement count differs from independent correctness report")
        if type(durable_count) is not int:
            gaps.append("durable source membership count is unavailable")
        elif durable_count != POPULATION and correctness_result == "PASS":
            hard_fail.append("correctness PASS contradicts durable membership count")
        elif type(c1_membership.get("definitively_acknowledged_count")) is int and durable_count > c1_membership["definitively_acknowledged_count"]:
            hard_fail.append("durable source count exceeds definitive acknowledgement count")
        drain = _json(root / "drain-result.json")
        drain_started = integer(drain.get("drain_started_unix_ns"), "drain start", True)
        drain_completed = integer(drain.get("completed_unix_ns"), "drain completion", True)
        if drain.get("task_id") != task or drain.get("drained") is not True or drain_completed <= drain_started:
            hard_fail.append("observed drain receipt is invalid")
        drain_seconds = (drain_completed - drain_started) / 1e9
        drain_rows = _jsonl(root / "drain-observations.jsonl")
        backlog = []
        prior = None
        for row in drain_rows:
            required = {"monotonic", "committed_next_offset", "log_end_next_offset",
                        "physical_attempts", "distinct_sources", "processor"}
            if not isinstance(row, dict) or set(row) != required:
                raise InvalidEvidence("drain observation schema mismatch")
            mono = row["monotonic"]
            if type(mono) not in (int, float) or not math.isfinite(mono):
                raise InvalidEvidence("drain observation monotonic time invalid")
            committed = integer(row["committed_next_offset"], "committed frontier")
            log_end = integer(row["log_end_next_offset"], "log end")
            sources = integer(row["distinct_sources"], "durable source count")
            physical = integer(row["physical_attempts"], "physical attempt count")
            if committed > log_end or sources > POPULATION or physical < sources:
                raise InvalidEvidence("drain observation counts/frontiers are inconsistent")
            if prior and (mono <= prior[0] or committed < prior[1] or log_end < prior[2] or sources < prior[3]):
                raise InvalidEvidence("drain observations are stale or regress")
            prior = (mono, committed, log_end, sources)
            backlog.append({"monotonic": mono, "backlog_records": max(0, log_end - committed),
                            "distinct_durable_sources": sources})
        frontier = correctness.get("frontier", {})
        if frontier and (frontier.get("committed_next_offset") != frontier.get("log_end_next_offset") or
                         frontier.get("committed_next_offset") != POPULATION):
            hard_fail.append("correctness frontier is not fully committed at observed log end")
        if not drain_rows:
            gaps.append("drain backlog trajectory is unavailable")
        elif correctness_result == "PASS":
            final_drain = drain_rows[-1]
            if type(durable_count) is int and final_drain["distinct_sources"] != durable_count:
                hard_fail.append("observed drain durable membership differs from independent correctness report")
            if frontier and (final_drain["committed_next_offset"] != frontier.get("committed_next_offset") or
                             final_drain["log_end_next_offset"] != frontier.get("log_end_next_offset")):
                hard_fail.append("observed drain frontier differs from independent correctness frontier")
        report["measurements"] = {
            "observation_window_unix_ns": {"start": window[0], "end": window[1]} if window else None,
            "sample_coverage": {"expected_one_second_samples": expected_sample_count,
                                "qualifying_process_cgroup_samples": len(window_samples),
                                "minimum_required": minimum_samples,
                                "maximum_sample_gap_ns": max_gap,
                                "verified_group_disappearances": unavailable_disappearances,
                                "stale_native_observations": stale_native,
                                "unavailable_native_observations": unavailable_native,
                                "nonqualifying_processor_samples": nonqualifying_in_window},
            "native_queue": {role: {"fresh_observations": len(native_samples[role]),
                                    "distinct_generations": active_generations[role],
                                    "peak_bytes": max((item["bytes"] for item in native_samples[role]), default=None),
                                    "peak_records": max((item["records"] for item in native_samples[role]), default=None),
                                    "fresh_zero_observations": sum(item["bytes"] == 0 for item in native_samples[role])}
                             for role in ROLES},
            "owned_estimates": {**{category: {"observations": len(owned_samples[category]),
                                                "peak_bytes": max((item["peak"] for item in owned_samples[category]), default=None),
                                                "current_bytes_max": max((item["current"] for item in owned_samples[category]), default=None)}
                                  for category in CATEGORIES},
                                **{category: {"observations": len(items),
                                              "peak_bytes": max((item["peak"] for item in items), default=None),
                                              "current_bytes_max": max((item["current"] for item in items), default=None)}
                                   for category, items in owned_all.items()}},
            "logical_payload": {"current_peak_bytes": max((v for _, v in logical_current), default=None),
                                "lifetime_peak_bytes": max((v for _, v in logical_peak), default=None)},
            "detector_series": {"observations": len(detector_series),
                                "max_tracked": max((v for _, v in detector_series), default=None)},
            "clickhouse": {"requests_started": started_delta, "request_failures": failure_delta,
                           "timeouts": timeout_delta, "observed_peak_inflight": max((v for _, v in peak_concurrency), default=None),
                           "duration_observation_count": duration_count,
                           "mean_request_duration_seconds": mean_request_duration,
                           "duration_percentiles": "not exposed by retained sampler contract"},
            "process_group": {"qualifying_samples": len(window_samples),
                              "sampled_rss_peak_bytes": max((r[1] for r in window_samples), default=None),
                              "cpu_seconds_first_sample": window_samples[0][2] if window_samples else None,
                              "cpu_seconds_last_sample": window_samples[-1][2] if window_samples else None,
                              "cpu_seconds_during_window": (window_samples[-1][2] - window_samples[0][2]
                                                             if len(window_samples) > 1 else None),
                              "runner_receipts": runner_receipts,
                              "launch_hashes": {role: item["binary_sha256"] for role, item in launch_receipts.items()}},
            "cgroup": {"scope_shared_with_sampler": sorted({r[5] for r in window_samples}),
                       "observed_current_peak_bytes": max((r[3] for r in window_samples), default=None),
                       "recorded_memory_peak_bytes": max((r[4] for r in window_samples), default=None),
                       "limit_events": cgroup_event_series[-1] if cgroup_event_series else None,
                       "container_limits": container_receipts},
            "host_resources": {"qualifying_samples": len(host_window),
                               "swap_used_peak_bytes": max((r["swap_used_bytes"] for _, r in host_window), default=None),
                               "swap_growth_guard": "run_bounded stop-reason validated; exact baseline delta not retained",
                               "memory_pressure_full_avg10_max": max((r["memory_pressure"]["full"]["avg10"] for _, r in host_window), default=None),
                               "memory_pressure_scope": "host-wide"},
            "durable_membership_count": durable_count,
            "host_process_cleanup": cleanup_summary,
            "durable_throughput_per_second": ((drain_rows[-1]["distinct_sources"] - drain_rows[0]["distinct_sources"])
                                               / (drain_rows[-1]["monotonic"] - drain_rows[0]["monotonic"])
                                               if len(drain_rows) > 1 and drain_rows[-1]["monotonic"] > drain_rows[0]["monotonic"]
                                               else None),
            "durable_throughput_status": "distinct-source growth during drain observations only; no per-source end-to-end latency",
            "end_to_end_durable_throughput_per_second": None,
            "drain_duration_seconds": drain_seconds,
            "drain_frontier": frontier,
            "backlog_trajectory": backlog,
            "amplification_ratios": {"batch_over_logical_payload": None,
                                     "detector_over_logical_payload": None,
                                     "flush_clones_over_logical_payload": None,
                                     "status": "not calculated without aligned positive denominators and all category observations"}}
        # Only same-observation values with positive logical payload are eligible
        # for amplification; lifetime peaks from unrelated instants are not mixed.
        aligned = []
        for sample in sample_rows:
            if window is None or not window[0] <= sample.get("observed_unix_ns", 0) <= window[1]:
                continue
            if sample.get("status") != "observed" or sample.get("metrics") is None:
                continue
            fields = series(sample["metrics"])
            scrape_ns = sample.get("metrics_scrape_unix_ns")
            if type(scrape_ns) is not int or sample["observed_unix_ns"] - scrape_ns > 2_000_000_000:
                continue
            logical = metric(fields, "processor_logical_buffered_payload_bytes")
            if logical is None or logical <= 0:
                continue
            per_category = {}
            for category in CATEGORIES:
                item = owned_observation(fields, category)
                if item is not None:
                    per_category[category] = item["current"] / logical
            if len(per_category) == len(CATEGORIES):
                aligned.append(per_category)
        if aligned:
            report["measurements"]["amplification_ratios"] = {
                category: {"aligned_samples": len(aligned), "max": max(row[category] for row in aligned),
                           "mean": statistics.fmean(row[category] for row in aligned)}
                for category in CATEGORIES}
        if arm == "burst":
            covered = set()
            for item in native_samples["consumer"]:
                gen_ns = item["generated"] * 1_000_000_000
                if window is not None and window[0] <= gen_ns < window[1]:
                    covered.add((gen_ns - window[0]) // 10_000_000_000)
            consumer_native_windows = {
                "active": sorted(covered & {0, 2, 4, 6}),
                "quiet": sorted(covered & {1, 3, 5, 7}),
            }
            if covered != set(range(8)):
                gaps.append("burst consumer native-statistics generation coverage is incomplete across active and quiet windows")
        report["coverage"] = {"qualifying_process_samples": len(window_samples),
                               "host_resource_samples": len(host_window),
                               "native_generations_by_role": {role: len(active_generations[role]) for role in ROLES},
                               "correctness_outcome": correctness_result,
                               "cleanup": outcome.get("cleanup"), "evidence_cap_bytes": MAX_EVIDENCE}
        if arm == "burst":
            report["coverage"]["consumer_native_windows"] = consumer_native_windows
        report["provenance"].update({"correctness_report_sha256": _sha(correctness_file.read_bytes()),
                                     "harness_sha256": harness,
                                     "evidence_sha256": {str(path.relative_to(root)): _sha(path.read_bytes())
                                         for path in sorted(root.rglob("*"))
                                         if path.is_file() and not path.is_symlink() and
                                         path != report_path and path.name != "measurement-report.json"},
                                     "evidence_root_bytes": report["provenance"]["retained_bytes"]})
        if report["provenance"]["retained_bytes"] + len(json.dumps(report, sort_keys=True).encode()) > MAX_EVIDENCE:
            hard_fail.append("measurement report would exceed the registered evidence cap")
        report["measurement_outcome"] = _outcome(report, hard_fail=hard_fail, gaps=gaps, blocked=blocked)
        report["reasons"].extend(hard_fail or gaps)
        report["evidence_gaps"] = sorted(set(gaps))
        report["invariants"].extend(_result(name, "FAIL", reason) for name, reason in
                                     (("hard_safety_and_integrity", item) for item in hard_fail))
        report["invariants"].append(_result("measurement_coverage", "PASS" if not gaps else "INCONCLUSIVE"))
        report["invariants"].append(_result("per_arm_measurement", report["measurement_outcome"]))
    except IncompleteEvidence as exc:
        report["measurement_outcome"] = "INCONCLUSIVE"
        report["evidence_gaps"].append(str(exc))
        report["reasons"].append(str(exc))
        report["invariants"].append(_result("evidence_completeness", "INCOMPLETE", str(exc)))
    except (InvalidEvidence, ValueError, KeyError, TypeError, AssertionError, OSError) as exc:
        report["measurement_outcome"] = "FAIL"
        report["reasons"].append(f"{type(exc).__name__}: {str(exc)[:500]}")
        report["invariants"].append(_result("evidence_integrity", "FAIL", report["reasons"][-1]))
    except Exception as exc:
        report["measurement_outcome"] = "FAIL"
        report["reasons"].append(f"unexpected evaluator error {type(exc).__name__}: {str(exc)[:500]}")
        report["invariants"].append(_result("evaluator_execution", "FAIL", report["reasons"][-1]))
    report["invariants"].append(_result("overall_measurement", report["measurement_outcome"]))
    return report


def compare_pair(steady_dir: Path, burst_dir: Path, *, report_path: Path | None = None) -> dict:
    """Re-evaluate both arms and compare only independently bound observations."""
    steady = evaluate_arm(steady_dir)
    burst = evaluate_arm(burst_dir)
    result = {"version": VERSION, "evaluator": "m2a2-c1-matched-calibration-v1",
              "fixture_pair": {}, "provenance": {}, "comparison": {}, "reasons": [],
              "evidence_gaps": [], "calibration_outcome": "FAIL",
              "overall_m2a2_acceptance": "NOT_ACCEPTED"}
    failures = [f"steady: {r}" for r in steady["reasons"] if steady["measurement_outcome"] == "FAIL"]
    failures += [f"burst: {r}" for r in burst["reasons"] if burst["measurement_outcome"] == "FAIL"]
    gaps = []
    s_meas, b_meas = steady.get("measurements", {}), burst.get("measurements", {})
    blocked = steady["measurement_outcome"] == "BLOCKED" or burst["measurement_outcome"] == "BLOCKED"
    if not failures:
        if steady["fixture"].get("arm") != "steady" or burst["fixture"].get("arm") != "burst":
            failures.append("matched pair must contain steady then burst conditions")
        elif (steady["fixture"].get("run_id") != burst["fixture"].get("run_id") or
              steady["fixture"].get("source_revision") != burst["fixture"].get("source_revision") or
              steady["fixture"].get("measurement_protocol_revision") != PROTOCOL_REVISION or
              burst["fixture"].get("measurement_protocol_revision") != PROTOCOL_REVISION or
              steady["fixture"].get("manifest_config_sha256") != burst["fixture"].get("manifest_config_sha256")):
            failures.append("matched pair has different run, source revision, protocol revision, or registered configuration")
        else:
            try:
                sm = _json(Path(steady_dir) / "manifest.json")
                bm = _json(Path(burst_dir) / "manifest.json")
                if sm["records"] != bm["records"] or sm["timestamp"] != bm["timestamp"]:
                    failures.append("matched semantic populations or payload distributions differ")
                if sm["tenant"] != bm["tenant"] or sm["partitions"] != bm["partitions"]:
                    failures.append("matched tenant/partition layout differs")
                for role in ("ingestor", "processor", "sampler"):
                    left = _json(Path(steady_dir) / f"{role}-launch.json")
                    right = _json(Path(burst_dir) / f"{role}-launch.json")
                    left_hash, right_hash = left.get("binary_sha256", ""), right.get("binary_sha256", "")
                    if not HEX64.fullmatch(left_hash) or not HEX64.fullmatch(right_hash):
                        gaps.append(f"{role} binary/instrumentation digest is unavailable")
                    elif left_hash != right_hash:
                        failures.append(f"matched {role} binary/instrumentation digest differs")
                    for field in ("timeout_seconds", "address_space_gib", "process_group_rss_ceiling_mib", "reserve_gib"):
                        if left.get(field) != right.get(field):
                            failures.append(f"matched {role} launch limits differ: {field}")
                for field in ("fixed_config_sha256", "fixed_config"):
                    if _json(Path(steady_dir) / "processor-launch.json").get(field) != _json(Path(burst_dir) / "processor-launch.json").get(field):
                        failures.append(f"matched processor fixed configuration differs: {field}")
                sh = steady.get("provenance", {}).get("harness_sha256")
                bh = burst.get("provenance", {}).get("harness_sha256")
                if not sh or not bh:
                    gaps.append("fixture harness/source provenance is unavailable")
                elif sh != bh:
                    failures.append("matched fixture harness/source provenance differs")
                for role in ("processor", "sampler"):
                    left_id = _json(Path(steady_dir) / f"{role}-identity.json")
                    right_id = _json(Path(burst_dir) / f"{role}-identity.json")
                    if left_id.get("task_id") == right_id.get("task_id"):
                        failures.append("steady and burst arms did not use independent task identities")
                for arm_report, label in ((steady, "steady"), (burst, "burst")):
                    if arm_report.get("coverage", {}).get("correctness_outcome") != "PASS":
                        gaps.append(f"{label} correctness is not independently PASS")
                    if arm_report.get("measurement_outcome") != "PASS":
                        gaps.append(f"{label} measurement coverage is insufficient")
                for suffix in ("kafka", "ch"):
                    left = s_meas.get("cgroup", {}).get("container_limits", {}).get(suffix)
                    right = b_meas.get("cgroup", {}).get("container_limits", {}).get(suffix)
                    if left is None or right is None:
                        gaps.append(f"matched {suffix} resource-limit evidence is unavailable")
                    elif (left.get("memory_limit_bytes"), left.get("pids_limit")) != (
                            right.get("memory_limit_bytes"), right.get("pids_limit")):
                        failures.append(f"matched {suffix} hard resource limits differ")
            except IncompleteEvidence as exc:
                gaps.append(str(exc))
            except (InvalidEvidence, KeyError, TypeError) as exc:
                failures.append(f"matched pair provenance is contradictory: {exc}")
    if blocked and not failures:
        result["calibration_outcome"] = "BLOCKED"
        result["reasons"] = ["one or both arms were denied admission before execution"]
    elif failures:
        result["calibration_outcome"] = "FAIL"
        result["reasons"] = failures
    elif gaps:
        result["calibration_outcome"] = "INCONCLUSIVE"
        result["evidence_gaps"] = sorted(set(gaps + steady["evidence_gaps"] + burst["evidence_gaps"]))
        result["reasons"] = result["evidence_gaps"]
    else:
        result["calibration_outcome"] = "FEASIBLE"
    result["fixture_pair"] = {"steady": steady["fixture"], "burst": burst["fixture"]}
    result["per_arm"] = {"steady": steady, "burst": burst}
    def difference(path):
        s, b = s_meas, b_meas
        for part in path.split("."):
            if not isinstance(s, dict) or not isinstance(b, dict):
                return {"steady": None, "burst": None, "difference": "unavailable"}
            s, b = s.get(part), b.get(part)
        if type(s) in (int, float) and type(b) in (int, float):
            return {"steady": s, "burst": b, "burst_minus_steady": b - s}
        return {"steady": s, "burst": b, "difference": "unavailable"}
    s_stim, b_stim = steady.get("stimulus", {}), burst.get("stimulus", {})
    s_click, b_click = s_meas.get("clickhouse", {}), b_meas.get("clickhouse", {})
    s_native = s_meas.get("native_queue", {}).get("consumer", {})
    b_native = b_meas.get("native_queue", {}).get("consumer", {})
    result["comparison"] = {"independent_pairs": 1, "formal_repetitions_contributed": 0,
                            "statistical_significance_claimed": False,
                            "offered_throughput_per_second": {
                                "steady": s_stim.get("observed_rates_per_second", {}).get("common_80_second_window"),
                                "burst": b_stim.get("observed_rates_per_second", {}).get("common_80_second_window")},
                            "acknowledged_throughput_per_second": {
                                "steady": s_stim.get("acknowledged_count", 0) / 80.0,
                                "burst": b_stim.get("acknowledged_count", 0) / 80.0},
                            "durable_throughput_per_second": {
                                "steady": s_meas.get("durable_throughput_per_second"),
                                "burst": b_meas.get("durable_throughput_per_second"),
                                "status": "distinct-source growth during drain observations only; end-to-end rate unavailable"},
                            "clickhouse_mean_request_duration_seconds": {
                                "steady": s_click.get("mean_request_duration_seconds"),
                                "burst": b_click.get("mean_request_duration_seconds")},
                            "sampled_group_rss_peak_bytes": difference("process_group.sampled_rss_peak_bytes"),
                            "shared_cgroup_peak_bytes": difference("cgroup.observed_current_peak_bytes"),
                            "consumer_queue_peak_bytes": {"steady": s_native.get("peak_bytes"),
                                                          "burst": b_native.get("peak_bytes"),
                                                          "burst_minus_steady": ((b_native.get("peak_bytes") - s_native.get("peak_bytes"))
                                                              if type(b_native.get("peak_bytes")) is int and
                                                                 type(s_native.get("peak_bytes")) is int else None)},
                            "drain_duration_seconds": difference("drain_duration_seconds"),
                            "acknowledgement_latency": {
                                "steady": steady.get("stimulus", {}).get("acknowledgement_latency_seconds"),
                                "burst": burst.get("stimulus", {}).get("acknowledgement_latency_seconds")},
                            "limitations": ["one pair is descriptive only", "shared cgroup is not task-exclusive",
                                            "durable per-source timestamps are unavailable"]}
    result["provenance"] = {"steady_measurement": steady.get("provenance", {}).get("evidence_sha256", {}),
                            "burst_measurement": burst.get("provenance", {}).get("evidence_sha256", {})}
    if report_path is not None and result["calibration_outcome"] == "FEASIBLE":
        # A successful feasibility result is never formal M2A-2 acceptance.
        result["overall_m2a2_acceptance"] = "NOT_ACCEPTED"
    result["invariants"] = [_result("matched_semantic_population", "FAIL" if failures else "PASS"),
                            _result("matched_binary_config_and_isolation", "PASS" if not failures and not gaps else "INCONCLUSIVE"),
                            _result("matched_measurement_and_correctness", result["calibration_outcome"])]
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    arm = sub.add_parser("arm", help="evaluate one retained C1 arm")
    arm.add_argument("evidence_dir", type=Path)
    arm.add_argument("--correctness-report", type=Path)
    arm.add_argument("--output", type=Path)
    pair = sub.add_parser("pair", help="compare matched steady and burst evidence")
    pair.add_argument("steady_evidence", type=Path)
    pair.add_argument("burst_evidence", type=Path)
    pair.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.command == "arm":
        output = args.output or args.evidence_dir / "measurement-report.json"
        report = evaluate_arm(args.evidence_dir, correctness_path=args.correctness_report,
                              report_path=output)
        code = 0 if report["measurement_outcome"] == "PASS" else 1
    else:
        output = args.output or Path.cwd() / "calibration-report.json"
        report = compare_pair(args.steady_evidence, args.burst_evidence, report_path=output)
        code = 0 if report["calibration_outcome"] == "FEASIBLE" else 1
    if output.is_symlink():
        print("C1 measurement evaluator refused linked report path", file=sys.stderr)
        return 2
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n")
    print(json.dumps({"outcome": report.get("measurement_outcome", report.get("calibration_outcome")),
                      "report": str(output), "reasons": report.get("reasons", [])}, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
