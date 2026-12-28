#!/usr/bin/env python3
"""Validate and sequentially execute an explicitly approved C2a/C2b rehearsal plan.

The plan is a task manifest, not approval authority by itself: each condition
also requires its separately bound registration and limits file. The default
plan accepts only C2a/C2b. Explicit fault and comparison modes are separate.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys

from m2_resource_evidence import series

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


def validate_comparison(path: Path, source_revision: str, *, fault=False) -> dict:
    """Validate an explicitly supplied pair or single fault task before admission."""
    if _contains_symlink(path):
        raise PlanError("linked_comparison_plan")
    pair = _json(path)
    if not isinstance(pair, dict):
        raise PlanError("invalid_comparison_plan")
    if pair.get("version") != 1 or pair.get("source_revision") != source_revision:
        raise PlanError("comparison_revision_mismatch")
    tasks = pair.get("tasks")
    if not isinstance(tasks, list) or len(tasks) != (1 if fault else 2):
        raise PlanError("invalid_explicit_task_count")
    workload = []
    fault_records = []
    limits = []
    evidence_root = path.resolve().parent / "tasks"
    for task, policy in zip(tasks, ("fixed", "adaptive")):
        fields = FIELDS if fault else FIELDS | {"comparison_policy"}
        if not isinstance(task, dict) or set(task) != fields or task.get("source_revision") != source_revision:
            raise PlanError("invalid_explicit_task_fields")
        scenario, condition = task["scenario"], task["condition"]
        if (not fixture.TASK_RE.fullmatch(task["task_id"])
                or not task["task_id"].startswith(f"m2a2-core-{scenario}-ci.")):
            raise PlanError("invalid_explicit_task_identity")
        if fault:
            if scenario not in ("c3", "c4"):
                raise PlanError("explicit_fault_task_requires_c3_or_c4")
        elif task["comparison_policy"] != policy or (
                (scenario, condition) != ("c2b", "keys-256") and scenario != "c4"):
            raise PlanError("invalid_comparison_arm")
        evidence = Path(task["evidence"])
        if _contains_symlink(evidence) or evidence.resolve() != evidence_root / task["task_id"]:
            raise PlanError("comparison_evidence_path_mismatch")
        for key in ("registration", "limits", "manifest"):
            item = Path(task[key])
            if _contains_symlink(item) or not item.resolve().is_relative_to(path.resolve().parent):
                raise PlanError("comparison_input_outside_registration")
        manifest = _json(Path(task["manifest"]))
        fixture.validate(manifest, Path(task["registration"]))
        if any(manifest.get(key) != task[key] for key in ("scenario", "condition", "run", "source_revision")):
            raise PlanError("comparison_manifest_arm_mismatch")
        if (fault or task["scenario"] == "c4") and manifest["parameters"]["apply_fault"] is not True:
            raise PlanError("recovery_comparison_requires_registered_outage")
        fixture.validate_limits(Path(task["limits"]), manifest)
        if scenario in ("c3", "c4"):
            fault_records.append(fixture.reviewed_fault_record(Path(task["registration"])))
        runtime = manifest["runtime_provenance"].copy()
        config_hash = runtime.pop("processor_config_sha256")
        workload.append(({key: value for key, value in manifest.items()
                          if key not in ("runtime_provenance", "approval_record_sha256",
                                         "registration_sha256")}, runtime, config_hash))
        limits.append(Path(task["limits"]).read_bytes())
    if not fault and (workload[0][:2] != workload[1][:2] or workload[0][2] == workload[1][2]
                      or limits[0] != limits[1] or tasks[0]["task_id"] == tasks[1]["task_id"]
                      or (fault_records and fault_records[0] != fault_records[1])):
        raise PlanError("comparison_workload_or_runtime_mismatch")
    return pair


def summarize_comparison(results):
    arms = []
    for result, policy in zip(results, ("fixed", "adaptive")):
        evidence = Path(result["evidence"])
        offers = _json(evidence / "offer-receipts.json")
        correctness = _json(evidence / "correctness.json")
        drain = _json(evidence / "drain-result.json")
        outcome = _json(evidence / "outcome.json")
        durations = sorted(row["request_duration_seconds"] for row in offers["receipts"])
        population = correctness["acknowledged_sources"]
        if len(durations) != population or not population or correctness["durable_sources"] != population:
            raise PlanError("comparison_membership_or_latency_sample_incomplete")
        send_seconds = (offers["receipts"][-1]["completed_monotonic"] -
                        offers["schedule_start_monotonic"])
        drain_seconds = (drain["completed_unix_ns"] - offers["schedule_start_unix_ns"]) / 1e9
        if not 0 < send_seconds <= drain_seconds:
            raise PlanError("invalid_comparison_observation_boundaries")
        rows = [json.loads(line) for line in (evidence / "resource-samples.jsonl").read_text().splitlines()]
        samples = [(row["metrics_scrape_unix_ns"], series(row["metrics"])) for row in rows
                   if row.get("status") == "observed" and isinstance(row.get("metrics"), list)]
        if not samples:
            raise PlanError("comparison_processor_samples_missing")
        targets = []
        lag = []
        peaks = {}
        latest = {}
        for scrape_time, values in samples:
            target = values.get(("processor_batch_target_records", ""))
            if target is not None and (not targets or target != targets[-1]["records"]):
                targets.append({"scrape_unix_ns": scrape_time, "records": target})
            generation = values.get(("processor_native_queue_sample_unix_seconds", 'role="consumer"'))
            if (generation is not None and 0 <= scrape_time / 1e9 - generation <= 30 and
                    values.get(("processor_consumer_lag_available", "")) == 1):
                lag.append(values[("processor_consumer_lag_records", "")])
            for name in ("processor_buffered_records", "processor_logical_buffered_payload_bytes"):
                if (name, "") in values:
                    peaks[name] = max(peaks.get(name, 0), values[(name, "")])
            latest = values
        if latest.get(("processor_adaptive_enabled", "")) != (policy == "adaptive"):
            raise PlanError("sampled_processor_policy_mismatch")
        counters = ("processor_clickhouse_write_retries_total", "processor_flush_failures_total",
                    "processor_offset_commit_failures_total")
        arms.append({
            "policy": policy, "task_id": result["task_id"],
            "ingress_ack_records_per_second": population / send_seconds,
            "durable_drain_records_per_second": population / drain_seconds,
            "schedule_to_verified_drain_seconds": drain_seconds,
            "request_latency_seconds": {str(q): durations[math.ceil(len(durations) * q) - 1]
                                        for q in (0.5, 0.95, 0.99)},
            "max_sampled_committed_lag": max(lag, default=None),
            "sampled_buffer_peaks": peaks, "sampled_batch_target_changes": targets,
            "resources": outcome["resources"],
            "latest_observed_counters": {name: latest.get((name, "")) for name in counters},
            "latest_observed_backpressure_transitions": {
                action: latest.get(("processor_backpressure_transitions_total", f'action="{action}"'))
                for action in ("pause", "resume")},
            "durable_sources": correctness["durable_sources"],
            "physical_rows": correctness["physical_ledger_rows"],
            "membership_sha256": correctness["source_membership_sha256"],
            "reducer_sha256": correctness["reducer_semantic_sha256"],
        })
        if result["scenario"] == "c4":
            recovery = _json(evidence / "c4-recovery-evaluation.json")
            arms[-1]["recovery"] = {
                "status": recovery["status"],
                "outstanding_sources_recovered": recovery["replayed_outstanding_sources"],
                "restart_readiness_seconds": recovery["restart_readiness_ns"] / 1e9,
                "readiness_to_verified_drain_seconds": recovery["readiness_to_verified_drain_ns"] / 1e9,
                "reprocessed_sources_per_second_restart_to_verified_drain":
                    recovery["reprocessed_sources_per_second_restart_to_verified_drain"],
            }
    if any(arms[0][key] != arms[1][key] for key in ("membership_sha256", "reducer_sha256")):
        raise PlanError("comparison_authoritative_results_differ")
    return arms


def execute(plan_path: Path, binary_paths: dict[str, Path], source_revision: str,
            *, evidence_root: Path | None = None, comparison=False, fault=False) -> dict:
    plan = (validate_comparison(plan_path, source_revision, fault=fault) if comparison or fault else
            validate_plan(plan_path, source_revision, evidence_root=evidence_root))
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
        if comparison:
            command.extend(("--comparison-policy", task["comparison_policy"]))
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
    if comparison:
        result["classification"] = "representative_batch_comparison"
        result["recovery_workloads"] = ("registered C4 database outage"
                                        if plan["tasks"][0]["scenario"] == "c4" else
                                        "separate C3/C4 fault and processor crash fixtures")
        if all_tasks_passed:
            try:
                result["comparison"] = summarize_comparison(results)
            except (PlanError, OSError, ValueError, KeyError, TypeError) as exc:
                result["status"] = "FAIL"
                result["comparison_error"] = str(exc)[:200]
    if fault:
        result["classification"] = "registered_fault_rehearsal"
    if all_tasks_passed and not (comparison or fault):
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
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--comparison", action="store_true")
    mode.add_argument("--fault", action="store_true")
    args = parser.parse_args(argv)
    def terminate(_signum, _frame):
        raise PlanError("rehearsal_orchestration_interrupted")
    signal.signal(signal.SIGTERM, terminate)
    binaries = {name: getattr(args, name) for name in
                ("ingestor", "processor", "kafkaready", "topicid", "groupoffset", "rawobserver", "reducer")}
    try:
        result = execute(args.plan, binaries, args.source_revision,
                         evidence_root=Path("core-artifacts/rehearsal/tasks"), comparison=args.comparison,
                         fault=args.fault)
    except (PlanError, fixture.CoreFixtureError, OSError, ValueError) as exc:
        result = {"classification": "rehearsal_only", "status": "REJECTED", "reason": str(exc)[:300]}
    args.outcome.parent.mkdir(parents=True, exist_ok=True)
    args.outcome.write_text(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n")
    args.outcome.chmod(0o600)
    print(json.dumps(result, sort_keys=True))
    return 0 if result.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
