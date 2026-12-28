#!/usr/bin/env python3
"""Materialize content-bound C2a/C2b rehearsal registrations from hosted builds.

The approved workload and safety limits are fixed below. Runtime binary and
image digests are taken from the already admitted hosted build before any task
starts, then the registration, sidecars, manifests and plan are written
create-only. The SHA sidecars provide integrity binding, not digital signatures.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

import m2a2_core_fixture as fixture
import m2a2_core_manifest as manifests

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = "m2a2-core-c2-rehearsal-v1"
CAPS = dict(fixture.RESOURCE_CAPS)
CONDITIONS = (("c2a", "size-0"), ("c2a", "size-8x128"),
              ("c2a", "size-20x256"), ("c2b", "keys-256"),
              ("c2b", "keys-1024"))


class RegistrationBuildError(RuntimeError):
    pass


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False, allow_nan=False) + "\n").encode()


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def atomic_create(path: Path, value):
    raw = value if isinstance(value, bytes) else canonical(value)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw); stream.flush(); os.fsync(stream.fileno())


def image_id(name):
    result = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", name],
                            capture_output=True, text=True, timeout=10)
    value = result.stdout.strip().removeprefix("sha256:")
    if result.returncode or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise RegistrationBuildError("hosted_image_digest_unavailable:" + name)
    return value


def build(output: Path, binary_dir: Path, source_revision: str, run_id: str, attempt: str, comparison=False):
    if not re.fullmatch(r"[0-9a-f]{40,64}", source_revision):
        raise RegistrationBuildError("source_revision_invalid")
    if not re.fullmatch(r"[0-9]+", run_id) or not re.fullmatch(r"[0-9]+", attempt):
        raise RegistrationBuildError("hosted_run_identity_invalid")
    output = output if output.is_absolute() else ROOT / output
    binary_dir = binary_dir if binary_dir.is_absolute() else ROOT / binary_dir
    if not output.is_relative_to(ROOT) or output.exists() or output.is_symlink():
        raise RegistrationBuildError("registration_output_must_be_new_and_inside_checkout")
    binary_names = {"ingestor_binary_sha256": "ingestor", "processor_binary_sha256": "processor",
        "kafkaready_binary_sha256": "kafkaready",
        "topicid_binary_sha256": "topicid", "groupoffset_binary_sha256": "groupoffset",
        "rawobserver_binary_sha256": "rawobserver", "reducer_binary_sha256": "reducer"}
    binary_hashes = {}
    for key, name in binary_names.items():
        path = binary_dir / name
        if path.is_symlink() or not path.is_file() or not os.access(path, os.X_OK):
            raise RegistrationBuildError("hosted_binary_missing_or_unsafe:" + name)
        binary_hashes[key] = hashlib.sha256(path.read_bytes()).hexdigest()
    runtime = {**binary_hashes,
        "kafka_image_sha256": image_id("confluentinc/cp-kafka:7.6.0"),
        "clickhouse_image_sha256": image_id("clickhouse/clickhouse-server:24.3-alpine")}
    limits = {"status": "approved_for_rehearsal", "classification": "rehearsal_only",
        "task_deadline_seconds": 600, "readiness_timeout_seconds": 90,
        "sampler_seconds": 360, "evidence_cap_bytes": 64 << 20,
        "resource_preflight_profile": "m2a2-c1", "resource_caps": CAPS,
        "native_coverage": {"role": "consumer", "freshness_seconds": 5,
            "scrape_grace_seconds": 2, "windows": [{"name": "scheduled",
            "start_offset_seconds": 0, "end_offset_seconds": 25.6}]}}
    limits_raw = canonical(limits)
    atomic_create(output / "limits.json", limits_raw)
    runtime["resource_profile_sha256"] = hashlib.sha256(limits_raw).hexdigest()
    runtime.update({
        "ingestor_config_sha256": digest({"bootstrap": "localhost:29096", "topic": "{task}.raw",
            "generation_file": "topic-generation.txt", "auth_file": "api-keys",
            "port": 18080, "drain_delay_seconds": 1}),
        "processor_config_sha256": hashlib.sha256(json.dumps({"ledger_v2": True,
            "trusted_writer_acl_verified": True, "expected_generation_fence": True,
            "native_statistics_interval_ms": 2000, "clickhouse_max_inflight_requests": 1,
            "batch_size_records": 1000, "batch_max_bytes": 8388608,
            "flush_interval_ms": 500, "metrics_port": 19194,
            "clickhouse_timeout_ms": 30000}, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
        "kafka_nonsecret_config_sha256": digest({"version": "7.6.0", "heap_mib": 256,
            "network_threads": 1, "io_threads": 2, "memory_bytes": CAPS["kafka_memory_bytes"],
            "swap_bytes": CAPS["kafka_swap_bytes"], "cpu": 1, "pids": 256,
            "partitions": 1, "replication_factor": 1, "auto_create_topics": False}),
        "clickhouse_nonsecret_config_sha256": digest({"version": "24.3-alpine",
            "memory_bytes": CAPS["clickhouse_memory_bytes"],
            "swap_bytes": CAPS["clickhouse_swap_bytes"], "cpu": 1, "pids": 256,
            "threads_config_sha256": hashlib.sha256(
                (ROOT / "infra/clickhouse/tests/limited-threads.xml").read_bytes()).hexdigest()})})
    if set(runtime) != manifests.RUNTIME_DIGESTS:
        raise RegistrationBuildError("runtime_provenance_inventory_mismatch")

    shared = {"protocol_revision": PROTOCOL, "population": 1024, "rate": 40,
        "duration_seconds": 25.6, "tenant_scope": ["tenant-a"], "partitions": 1,
        "lateness_ms": 250, "request_timeout_ms": 2000, "drain": 120,
        "runtime_provenance": runtime, "limits_sha256": runtime["resource_profile_sha256"]}
    registrations = {}
    arms = ([("c2b", "keys-256", policy) for policy in ("fixed", "adaptive")] if comparison
            else [(scenario, condition, "fixed") for scenario, condition in CONDITIONS])
    timestamp = int(time.time())
    for scenario, condition, policy in arms:
        arm_runtime = dict(runtime)
        if policy == "adaptive":
            config = {"ledger_v2": True, "trusted_writer_acl_verified": True,
                      "expected_generation_fence": True, "native_statistics_interval_ms": 2000,
                      "clickhouse_max_inflight_requests": 1, "batch_size_records": 1000,
                      "batch_max_bytes": 8388608, "flush_interval_ms": 500, "metrics_port": 19194,
                      "clickhouse_timeout_ms": 30000, "batch_policy": "adaptive",
                      "adaptive_min_records": 4, "adaptive_initial_records": 8,
                      "adaptive_max_records": 1000, "adaptive_rss_low_bytes": 167772160,
                      "adaptive_rss_high_bytes": 230686720}
            arm_runtime["processor_config_sha256"] = hashlib.sha256(
                json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        label = f"{scenario}-{condition}" + (f"-{policy}" if comparison else "")
        run = hashlib.sha256(f"{source_revision}:{run_id}:{attempt}:{scenario}".encode()).hexdigest()[:6]
        task_suffix = hashlib.sha256(
            (f"{source_revision}:{run_id}:{attempt}:{scenario}:{condition}" +
             (f":{policy}" if comparison else "")).encode()).hexdigest()[:6]
        if scenario == "c2a":
            tag_count, tag_value_bytes = {"size-0": (0, 0), "size-8x128": (8, 128),
                                          "size-20x256": (20, 256)}[condition]
            parameters = {"tag_count": tag_count, "tag_value_bytes": tag_value_bytes,
                "fixed_detector_keys": 1, "metric_name": "m2a2.core.scalar",
                "host": "m2-core-host", "unit": "count", "value": 1}
        else:
            parameters = {"distinct_detector_keys": 256 if condition == "keys-256" else 1024,
                "fixed_payload_shape": True, "metric_name_prefix": "m2a2.core.series",
                "host": "m2-core-host", "unit": "count", "value": 1,
                "tags": {"shape": "fixed"}}
        pair_id = "m2a2-core:" + scenario + ":" + PROTOCOL + (":batch-comparison" if comparison else "")
        pair_digest = hashlib.sha256(canonical({"pair_id": pair_id, "shared": shared,
            "conditions": [name for s, name in CONDITIONS if s == scenario]})).hexdigest()
        registration = {"status": "registered", "approval_status": "approved",
            "approval_record_sha256": "", "manifest_format": manifests.MANIFEST_FORMAT,
            "protocol_revision": PROTOCOL, "scenario": scenario, "condition": condition,
            "seed": manifests.SEED, "population": 1024, "partitions": 1,
            "offered_rate_per_second": 40, "duration_seconds": 25.6,
            "schedule_lateness_ms": 250, "drain_timeout_seconds": 120,
            "request_timeout_ms": 2000, "tenant_scope": ["tenant-a"],
            "parameters": parameters, "runtime_provenance": arm_runtime,
            "evidence_cap_bytes": 64 << 20, "max_record_bytes": 64 << 10,
            "max_source_bytes": 8 << 20, "pair_id": pair_id,
            "pair_registration_sha256": pair_digest}
        sidecar = {"status": "approved", "protocol_revision": PROTOCOL,
            "scenario": scenario, "condition": condition,
            "pair_registration_sha256": pair_digest,
            "registration_subject_sha256": manifests._approval_subject_sha(registration)}
        sidecar_raw = canonical(sidecar)
        registration["approval_record_sha256"] = hashlib.sha256(sidecar_raw).hexdigest()
        registration_path = output / "registrations" / f"{label}.json"
        atomic_create(registration_path, registration)
        atomic_create(registration_path.with_suffix(".json.approval.json"), sidecar_raw)
        manifest = manifests.generate(scenario, condition, run, timestamp, registration_path, source_revision)
        manifest_path = output / "manifests" / f"{label}.json"
        atomic_create(manifest_path, manifest)
        task_id = f"m2a2-core-{scenario}-ci.{task_suffix}"
        evidence = (str(output.relative_to(ROOT) / "tasks" / task_id) if comparison
                    else f"core-artifacts/rehearsal/tasks/{task_id}")
        key = policy if comparison else (scenario, condition)
        registrations[key] = {"scenario": scenario, "condition": condition,
            "run": run, "timestamp": timestamp, "task_id": task_id,
            "source_revision": source_revision,
            "registration": str(registration_path.relative_to(ROOT)),
            "limits": str((output / "limits.json").relative_to(ROOT)),
            "manifest": str(manifest_path.relative_to(ROOT)), "evidence": evidence}
        if comparison:
            registrations[key]["comparison_policy"] = policy
    if comparison:
        pair_path = output / "comparison.json"
        atomic_create(pair_path, {"version": 1, "source_revision": source_revision,
                                  "tasks": list(registrations.values())})
        return pair_path
    plan = {"version": 1, "status": "approved_for_rehearsal",
        "classification": "rehearsal_only", "protocol_revision": PROTOCOL,
        "source_revision": source_revision,
        "tasks": [registrations[key] for key in CONDITIONS], "approval_record_sha256": ""}
    plan_subject = dict(plan); plan_subject["approval_record_sha256"] = ""
    plan_sidecar = {"status": "approved_for_rehearsal", "protocol_revision": PROTOCOL,
        "source_revision": source_revision,
        "plan_subject_sha256": hashlib.sha256(canonical(plan_subject)).hexdigest()}
    plan_sidecar_raw = canonical(plan_sidecar)
    plan["approval_record_sha256"] = hashlib.sha256(plan_sidecar_raw).hexdigest()
    plan_path = output / "plan.json"
    atomic_create(plan_path, plan)
    atomic_create(plan_path.with_suffix(".json.approval.json"), plan_sidecar_raw)
    return plan_path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--binary-dir", type=Path, required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--attempt", required=True)
    parser.add_argument("--comparison", action="store_true")
    args = parser.parse_args(argv)
    try:
        path = build(args.output, args.binary_dir, args.source_revision, args.run_id, args.attempt, args.comparison)
    except (RegistrationBuildError, manifests.RegistrationError, OSError, ValueError) as exc:
        parser.exit(1, "C2 rehearsal registration failed closed: " + str(exc)[:200] + "\n")
    print(json.dumps({"status": "COMPARISON_PREPARED" if args.comparison else "APPROVED_REHEARSAL_PLAN_MATERIALIZED",
                      "plan": str(path.relative_to(ROOT)),
                      "conditions": 2 if args.comparison else len(CONDITIONS), "formal_acceptance": False}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
