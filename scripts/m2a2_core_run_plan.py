#!/usr/bin/env python3
"""Validate and sequentially execute an explicitly approved C2a/C2b rehearsal plan.

The plan is a task manifest, not approval authority by itself: each condition
also requires its separately bound registration and limits file. No C3/C4 task
is accepted here.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys

import m2a2_core_fixture as fixture
import m2a2_core_manifest as manifests
import m2a2_core_oracle as oracle

ROOT = Path(__file__).resolve().parents[1]
EXPECTED = {"c2a": ["size-0", "size-8x128", "size-20x256"],
            "c2b": ["keys-256", "keys-1024"]}
FIELDS = {"scenario", "condition", "run", "timestamp", "task_id", "source_revision",
          "registration", "limits", "manifest", "evidence"}
MAX_REHEARSAL_ARTIFACT_BYTES = 352 << 20  # five 64 MiB task caps plus bounded plan metadata


class PlanError(ValueError):
    pass


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _json(path):
    if path.is_symlink() or not path.is_file():
        raise PlanError("execution_plan_or_approval_missing_or_linked")
    try:
        return json.loads(path.read_bytes(), object_pairs_hook=_unique_pairs)
    except (OSError, ValueError) as exc:
        raise PlanError("execution_plan_malformed") from exc


def _contains_symlink(path: Path) -> bool:
    current = path
    while current != current.parent:
        if current.is_symlink():
            return True
        current = current.parent
    return False


def validate_plan(path: Path, source_revision: str, *, evidence_root: Path | None = None) -> dict:
    plan = _json(path)
    expected_fields = {"version", "status", "classification", "protocol_revision",
                       "source_revision", "tasks", "approval_record_sha256"}
    if (not isinstance(plan, dict) or set(plan) != expected_fields or type(plan.get("version")) is not int or plan.get("version") != 1 or
            plan.get("status") != "approved_for_rehearsal" or
            plan.get("classification") != "rehearsal_only" or
            not isinstance(plan.get("protocol_revision"), str) or
            plan.get("source_revision") != source_revision or not isinstance(plan.get("tasks"), list) or
            not re.fullmatch(r"[0-9a-f]{40,64}", source_revision)):
        raise PlanError("approved_rehearsal_plan_missing_or_source_mismatch")
    approval_path = path.with_suffix(path.suffix + ".approval.json")
    approval = _json(approval_path)
    subject = dict(plan)
    subject["approval_record_sha256"] = ""
    subject_hash = hashlib.sha256((json.dumps(subject, sort_keys=True, separators=(",", ":")) + "\n").encode()).hexdigest()
    approval_raw = approval_path.read_bytes()
    expected_approval = {"status": "approved_for_rehearsal", "protocol_revision": plan["protocol_revision"],
                         "source_revision": source_revision, "plan_subject_sha256": subject_hash}
    if approval != expected_approval or hashlib.sha256(approval_raw).hexdigest() != plan["approval_record_sha256"]:
        raise PlanError("rehearsal_plan_approval_binding_invalid")
    seen = {"c2a": [], "c2b": []}
    ids, evidence_dirs = set(), set()
    pair = {"c2a": set(), "c2b": set()}
    verified_manifests = {}
    registration_paths = {}
    for task in plan["tasks"]:
        if not isinstance(task, dict) or set(task) != FIELDS:
            raise PlanError("task_entry_fields_invalid")
        scenario = task["scenario"]
        if scenario not in EXPECTED:
            raise PlanError("only_C2a_C2b_rehearsals_are_enabled")
        condition = task["condition"]
        if condition not in EXPECTED[scenario] or condition in seen[scenario]:
            raise PlanError("task_condition_missing_unexpected_or_duplicated")
        seen[scenario].append(condition)
        if (not re.fullmatch(r"[A-Za-z0-9]{6}", str(task["run"])) or
                type(task["timestamp"]) is not int or task["timestamp"] <= 0 or
                task["source_revision"] != source_revision or
                not fixture.TASK_RE.fullmatch(str(task["task_id"])) or
                not task["task_id"].startswith(f"m2a2-core-{scenario}-ci.")):
            raise PlanError("task_identity_or_source_binding_invalid")
        if task["task_id"] in ids:
            raise PlanError("task_runtime_identity_reused")
        ids.add(task["task_id"])
        pair[scenario].add((task["run"], task["timestamp"]))
        for key in ("registration", "limits", "manifest"):
            value = Path(task[key])
            candidate = (ROOT / value) if not value.is_absolute() else value
            if _contains_symlink(candidate):
                raise PlanError("task_input_symlink_refused:" + key)
            resolved = candidate.resolve()
            if not resolved.is_relative_to(ROOT) or not resolved.is_file():
                raise PlanError("task_input_missing_unsafe_or_outside_checkout:" + key)
            if key == "registration":
                approval = resolved.with_suffix(resolved.suffix + ".approval.json")
                if _contains_symlink(approval) or not approval.is_file():
                    raise PlanError("task_registration_approval_missing_or_linked")
            task[key] = str(resolved)
        registration_path = Path(task["registration"])
        manifest_path = Path(task["manifest"])
        manifest = _json(manifest_path)
        manifest_raw = manifest_path.read_bytes()
        canonical_manifest = (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode()
        # The per-task CLI repeats the private-mode check immediately before
        # admission; checking ownership here lets us report provenance errors
        # before any task resources are created.
        if (manifest_path.stat().st_uid != os.getuid() or manifest_raw != canonical_manifest or
                manifest.get("scenario") != scenario or manifest.get("condition") != condition or
                manifest.get("run") != task["run"] or manifest.get("timestamp") != task["timestamp"] or
                manifest.get("source_revision") != source_revision):
            raise PlanError("task_manifest_identity_or_private_ownership_mismatch")
        try:
            manifests.validate(manifest, registration_path)
            fixture.validate_limits(Path(task["limits"]), manifest)
        except (ValueError, fixture.CoreFixtureError) as exc:
            raise PlanError("task_registration_manifest_or_limits_invalid") from exc
        verified_manifests[(scenario, condition)] = manifest
        registration_paths[(scenario, condition)] = registration_path
        evidence = Path(task["evidence"])
        candidate = (ROOT / evidence) if not evidence.is_absolute() else evidence
        if _contains_symlink(candidate):
            raise PlanError("task_evidence_symlink_refused")
        evidence_resolved = candidate.resolve()
        if not evidence_resolved.is_relative_to(ROOT) or evidence_resolved.exists():
            raise PlanError("task_evidence_path_must_be_new_and_inside_checkout")
        if evidence_root is not None:
            root = (ROOT / evidence_root) if not evidence_root.is_absolute() else evidence_root
            if not evidence_resolved.is_relative_to(root.resolve()):
                raise PlanError("task_evidence_path_outside_uploaded_rehearsal_artifact")
        if str(evidence_resolved) in evidence_dirs:
            raise PlanError("task_evidence_path_reused")
        evidence_dirs.add(str(evidence_resolved))
        task["evidence"] = str(evidence_resolved)
    if any(seen[s] != EXPECTED[s] for s in EXPECTED) or any(len(pair[s]) != 1 for s in pair):
        raise PlanError("complete_matched_C2a_C2b_condition_sets_required")
    try:
        for left_condition, right_condition in zip(EXPECTED["c2a"], EXPECTED["c2a"][1:]):
            manifests.validate_matched(verified_manifests[("c2a", left_condition)],
                verified_manifests[("c2a", right_condition)], registration_paths[("c2a", left_condition)],
                registration_paths[("c2a", right_condition)])
        manifests.validate_matched(verified_manifests[("c2b", "keys-256")],
            verified_manifests[("c2b", "keys-1024")], registration_paths[("c2b", "keys-256")],
            registration_paths[("c2b", "keys-1024")])
    except (ValueError, manifests.RegistrationError) as exc:
        raise PlanError("matched_core_manifests_invalid_before_execution") from exc
    return plan


def evaluate_pairs(plan: dict) -> dict:
    by_condition = {(task["scenario"], task["condition"]): task for task in plan["tasks"]}

    def load(task, filename):
        return _json(Path(task["evidence"]) / filename)

    size_levels = ["size-0", "size-8x128", "size-20x256"]
    c2a = []
    for left_name, right_name in zip(size_levels, size_levels[1:]):
        left, right = (by_condition[("c2a", condition)] for condition in (left_name, right_name))
        c2a.append(oracle.compare_c2a_pair(
            _json(Path(left["evidence"]) / "manifest.json"),
            _json(Path(right["evidence"]) / "manifest.json"),
            Path(left["registration"]), Path(right["registration"]),
            load(left, "correctness.json"), load(right, "correctness.json")))
    left, right = (by_condition[("c2b", condition)] for condition in ("keys-256", "keys-1024"))
    left_outcome, right_outcome = (load(item, "outcome.json") for item in (left, right))
    c2b = oracle.compare_c2b_pair(
        _json(Path(left["evidence"]) / "manifest.json"),
        _json(Path(right["evidence"]) / "manifest.json"),
        Path(left["registration"]), Path(right["registration"]),
        load(left, "correctness.json"), load(right, "correctness.json"),
        left_outcome.get("detector_state"), right_outcome.get("detector_state"))
    return {"status": "C2A_C2B_REHEARSAL_PAIRS_PASS", "classification": "rehearsal_only",
            "c2a_size_contrasts": c2a, "c2b_cardinality_contrast": c2b,
            "formal_acceptance": False}


def stage_private_manifest(source: Path, evidence: Path) -> Path:
    if source.is_symlink() or not source.is_file() or evidence.is_symlink() or not evidence.is_dir():
        raise PlanError("manifest_staging_path_missing_or_unsafe")
    raw = source.read_bytes()
    target = evidence / "manifest-input.json"
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    if hashlib.sha256(target.read_bytes()).digest() != hashlib.sha256(raw).digest():
        raise PlanError("private_manifest_copy_digest_mismatch")
    return target


def execute(plan_path: Path, binary_paths: dict[str, Path], source_revision: str,
            *, evidence_root: Path | None = None) -> dict:
    plan = validate_plan(plan_path, source_revision, evidence_root=evidence_root)
    normalized_binaries = {}
    for name, value in binary_paths.items():
        candidate = Path(value)
        candidate = candidate if candidate.is_absolute() else ROOT / candidate
        if _contains_symlink(candidate):
            raise PlanError("production_binary_symlink_refused:" + name)
        path = candidate.resolve()
        if not path.is_relative_to(ROOT) or not path.is_file() or not os.access(path, os.X_OK):
            raise PlanError("production_binary_missing_or_unsafe:" + name)
        normalized_binaries[name] = path
    binary_paths = normalized_binaries
    results = []
    for task in plan["tasks"]:
        evidence = Path(task["evidence"])
        evidence.mkdir(parents=True, mode=0o700, exist_ok=False)
        evidence.chmod(0o700)
        private_manifest = stage_private_manifest(Path(task["manifest"]), evidence)
        command = [sys.executable, str(ROOT / "scripts/m2a2_core_fixture.py"),
                   task["scenario"], task["condition"], "--run", task["run"],
                   "--task-id", task["task_id"], "--registration", task["registration"],
                   "--limits", task["limits"], "--manifest", str(private_manifest),
                   "--evidence", str(evidence), "--source-revision", source_revision]
        for name in ("ingestor", "processor", "kafkaready", "topicid", "groupoffset", "rawobserver", "reducer"):
            command.extend(("--" + name, str(binary_paths[name])))
        task_limits = _json(Path(task["limits"]))
        task_timeout = task_limits["task_deadline_seconds"] + 240  # include the bounded cleanup allowance
        proc = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, start_new_session=True)
        try:
            stdout, stderr = proc.communicate(timeout=task_timeout)
        except subprocess.TimeoutExpired:
            try:
                # Let run_task catch KeyboardInterrupt and execute its cleanup
                # finally block before escalating to process termination.
                os.killpg(proc.pid, signal.SIGINT)
            except ProcessLookupError:
                pass
            try:
                stdout, stderr = proc.communicate(timeout=240)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    stdout, stderr = proc.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    stdout, stderr = proc.communicate()
        except BaseException:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    proc.communicate(timeout=185)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    proc.communicate()
            raise
        return_code = proc.returncode
        try:
            outcome = _json(evidence / "outcome.json")
        except PlanError:
            outcome = {"status": "FAIL", "reason": "runner_outcome_missing", "exit_code": proc.returncode}
        results.append({"scenario": task["scenario"], "condition": task["condition"],
                        "task_id": task["task_id"], "status": outcome.get("status"),
                        "exit_code": return_code, "evidence": str(evidence),
                        "stdout_present": bool(stdout), "stderr_present": bool(stderr)})
        if return_code != 0 or outcome.get("status") != "PASS":
            break
    all_tasks_passed = len(results) == len(plan["tasks"]) and all(
        row["status"] == "PASS" and row["exit_code"] == 0 for row in results)
    result = {"classification": "rehearsal_only", "status": "PASS" if all_tasks_passed else "FAIL",
              "completed_tasks": len(results), "planned_tasks": len(plan["tasks"]), "tasks": results,
              "formal_acceptance": False}
    artifact_bytes = 0
    for task in plan["tasks"]:
        evidence = Path(task["evidence"])
        if evidence.exists():
            for item in evidence.rglob("*"):
                if item.is_symlink():
                    result["status"] = "FAIL"
                    result["artifact_error"] = "task_evidence_symlink_refused"
                    break
                if item.is_file():
                    artifact_bytes += item.stat().st_size
    result["task_evidence_bytes"] = artifact_bytes
    if artifact_bytes > MAX_REHEARSAL_ARTIFACT_BYTES:
        result["status"] = "FAIL"
        result["artifact_error"] = "aggregate_rehearsal_evidence_cap_exceeded"
    if all_tasks_passed:
        try:
            result["pair_evaluation"] = evaluate_pairs(plan)
        except (oracle.CoreOracleError, PlanError, OSError, ValueError, KeyError, TypeError) as exc:
            result["status"] = "FAIL"
            result["pair_evaluation"] = {"status": "FAIL",
                "reason": (str(exc) if isinstance(exc, (oracle.CoreOracleError, PlanError))
                           else "pair_evidence_missing_or_malformed")[:256]}
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--outcome", type=Path, required=True)
    for name in ("ingestor", "processor", "kafkaready", "topicid", "groupoffset", "rawobserver", "reducer"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args(argv)
    def terminate(_signum, _frame):
        raise PlanError("rehearsal_orchestration_interrupted")
    signal.signal(signal.SIGTERM, terminate)
    binaries = {name: getattr(args, name) for name in
                ("ingestor", "processor", "kafkaready", "topicid", "groupoffset", "rawobserver", "reducer")}
    try:
        result = execute(args.plan, binaries, args.source_revision,
                         evidence_root=Path("core-artifacts/rehearsal/tasks"))
    except (PlanError, fixture.CoreFixtureError, OSError, ValueError) as exc:
        result = {"classification": "rehearsal_only", "status": "REJECTED", "reason": str(exc)[:300]}
    args.outcome.parent.mkdir(parents=True, exist_ok=True)
    args.outcome.write_text(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n")
    args.outcome.chmod(0o600)
    print(json.dumps(result, sort_keys=True))
    return 0 if result.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
