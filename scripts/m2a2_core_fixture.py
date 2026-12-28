#!/usr/bin/env python3
"""Run one registered production-backed M2A-2 core rehearsal task.

The hosted plan currently enables only C2a/C2b. C3/C4 lifecycle hooks are
implemented for rehearsals, but the plan validator excludes them until their
fault parameters are approved. Host-only fake operations are never accepted
by this production CLI.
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
import threading
import time

import m2a2_core_measure as measure
import m2a2_core_oracle as oracle
import m2a2_core_sender as sender
import m2a2_core_c3 as c3
import m2a2_core_c4 as c4
from m2a2_core_manifest import validate

ROOT = Path(__file__).resolve().parents[1]
TASK_RE = re.compile(r"m2a2-core-(c2a|c2b|c3|c4)-ci\.[A-Za-z0-9]{6}\Z")
MAX_TASK_EVIDENCE = 64 << 20
MAX_OUTCOME_BYTES = 64 << 10
POST_DRAIN_DETECTOR_WAIT_SECONDS = 15
SAMPLER_SHUTDOWN_RESERVE_SECONDS = 15
DETECTOR_POLL_SECONDS = 0.25
RESOURCE_CAPS = {"kafka_memory_bytes": 805306368, "clickhouse_memory_bytes": 805306368,
                 "kafka_swap_bytes": 805306368, "clickhouse_swap_bytes": 805306368,
                 "kafka_cpu": 1, "clickhouse_cpu": 1, "kafka_pids": 256,
                 "clickhouse_pids": 256, "processor_rss_bytes": 384 << 20,
                 "host_reserve_gib": 2}


class CoreFixtureError(RuntimeError):
    pass


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _json(path: Path):
    if path.is_symlink() or not path.is_file():
        raise CoreFixtureError("required_task_evidence_missing_or_unsafe:" + path.name)
    try:
        return json.loads(path.read_bytes(), object_pairs_hook=_unique_pairs)
    except (OSError, ValueError) as exc:
        raise CoreFixtureError("task_evidence_malformed:" + path.name) from exc


def reviewed_fault_record(registration: Path) -> bytes:
    """Verify the bytes referenced by the registration's existing rehearsal digest."""
    record = registration.with_suffix(registration.suffix + ".rehearsal.json")
    if record.is_symlink() or not record.is_file() or not 0 < record.stat().st_size <= 65536:
        raise CoreFixtureError("reviewed_fault_record_missing_or_unsafe")
    raw = record.read_bytes()
    if hashlib.sha256(raw).hexdigest() != _json(registration).get("rehearsal_sha256"):
        raise CoreFixtureError("reviewed_fault_record_digest_mismatch")
    return raw


def _tree_bytes(root: Path) -> int:
    total = 0
    for path in root.rglob("*"):
        if path.is_symlink():
            raise CoreFixtureError("linked_task_evidence_refused")
        if path.is_file():
            total += path.stat().st_size
        elif not path.is_dir():
            raise CoreFixtureError("unsupported_task_evidence_entry")
    return total


def validate_limits(path: Path, manifest: dict) -> dict:
    limits = _json(path)
    required = {"status", "classification", "task_deadline_seconds", "readiness_timeout_seconds",
                "sampler_seconds", "evidence_cap_bytes", "resource_preflight_profile",
                "resource_caps", "native_coverage"}
    if set(limits) != required or limits.get("status") != "approved_for_rehearsal" or \
            limits.get("classification") != "rehearsal_only":
        raise CoreFixtureError("explicit_approved_rehearsal_limits_required")
    raw = path.read_bytes()
    expected = manifest.get("runtime_provenance", {}).get("resource_profile_sha256")
    if hashlib.sha256(raw).hexdigest() != expected:
        raise CoreFixtureError("rehearsal_limits_digest_differs_from_registered_runtime_provenance")
    if (type(limits["task_deadline_seconds"]) is not int or
            not 120 <= limits["task_deadline_seconds"] <= 1800 or
            type(limits["readiness_timeout_seconds"]) is not int or
            not 1 <= limits["readiness_timeout_seconds"] <= 120 or
            type(limits["sampler_seconds"]) is not int or
            not 30 <= limits["sampler_seconds"] <= 1800 or
            type(limits["evidence_cap_bytes"]) is not int or
            not 0 < limits["evidence_cap_bytes"] <= min(MAX_TASK_EVIDENCE,
                                                          manifest["evidence_cap_bytes"]) or
            limits["resource_preflight_profile"] != "m2a2-c1" or
            limits["resource_caps"] != RESOURCE_CAPS):
        raise CoreFixtureError("rehearsal_safety_limits_invalid_or_exceed_accepted_envelope")
    coverage = limits["native_coverage"]
    if (not isinstance(coverage, dict) or set(coverage) != {"role", "freshness_seconds",
            "scrape_grace_seconds", "windows"} or coverage.get("role") != "consumer" or
            type(coverage.get("freshness_seconds")) is not int or
            not 1 <= coverage["freshness_seconds"] <= 30 or
            type(coverage.get("scrape_grace_seconds")) is not int or
            not 0 <= coverage["scrape_grace_seconds"] <= 10 or
            not isinstance(coverage.get("windows"), list) or not coverage["windows"]):
        raise CoreFixtureError("registered_rehearsal_native_coverage_missing")
    for window in coverage["windows"]:
        if (not isinstance(window, dict) or set(window) != {"name", "start_offset_seconds", "end_offset_seconds"} or
                not isinstance(window["name"], str) or
                type(window["start_offset_seconds"]) not in (int, float) or
                type(window["end_offset_seconds"]) not in (int, float) or
                window["start_offset_seconds"] < 0 or window["end_offset_seconds"] > manifest["duration_seconds"] or
                window["start_offset_seconds"] >= window["end_offset_seconds"]):
            raise CoreFixtureError("rehearsal_native_coverage_window_invalid")
    return limits


def evaluate_resources(samples_path: Path, sampler_status_path: Path, limits: dict,
                       task_id: str) -> dict:
    from m2_resource_evidence import (integer, metric, native_observation, owned_observation,
                                      process_and_cgroup, series)
    status = _json(sampler_status_path)
    if status.get("reason") != "stop_file" or status.get("error_type") is not None or \
            type(status.get("samples")) is not int or status["samples"] <= 0:
        raise CoreFixtureError("resource_sampler_lifecycle_failed")
    rows = []
    try:
        for line in samples_path.read_text().splitlines():
            if line:
                rows.append(json.loads(line))
    except (OSError, ValueError) as exc:
        raise CoreFixtureError("resource_samples_malformed") from exc
    if len(rows) != status["samples"]:
        raise CoreFixtureError("resource_sample_count_mismatch")
    qualified = []
    processor_metrics = []
    for row in rows:
        if not isinstance(row, dict) or type(row.get("observed_unix_ns")) is not int:
            raise CoreFixtureError("resource_sample_clock_invalid")
        groups = process_and_cgroup(row)
        if not groups:
            continue
        for group in row["groups"]:
            cg = group.get("cgroup") or {}
            if group.get("rss_unavailable_reason") is None:
                if group.get("rss_bytes", 0) > limits["resource_caps"]["processor_rss_bytes"]:
                    raise CoreFixtureError("processor_process_group_rss_limit_exceeded")
                if any(value != 0 for value in (cg.get("memory_events") or {}).values()):
                    raise CoreFixtureError("task_cgroup_memory_events_nonzero")
            qualified.append({"rss_bytes": group.get("rss_bytes"),
                              "memory_peak": (group.get("cgroup") or {}).get("memory_peak"),
                              "shared_with_sampler": (group.get("cgroup") or {}).get("shared_with_sampler")})
        if row.get("status") == "observed" and isinstance(row.get("metrics"), list):
            processor_metrics.append(row)
    if not qualified or not processor_metrics:
        raise CoreFixtureError("task_resource_or_processor_metric_coverage_missing")
    maximum_rss = max((row["rss_bytes"] for row in qualified if row["rss_bytes"] is not None), default=0)
    maximum_cgroup = max((row["memory_peak"] for row in qualified if row["memory_peak"] is not None), default=0)
    if maximum_rss <= 0:
        raise CoreFixtureError("positive_process_rss_not_observed")
    native_roles, owned_categories = set(), set()
    logical_peaks, active_peaks, request_counts, request_failures = [], [], [], []
    owned_peaks = {}
    for row in processor_metrics:
        values = series(row["metrics"])
        scrape_ns = row.get("metrics_scrape_unix_ns")
        if type(scrape_ns) is not int or scrape_ns > row["observed_unix_ns"] or row["observed_unix_ns"] - scrape_ns > 2_000_000_000:
            raise CoreFixtureError("processor_metric_scrape_freshness_invalid")
        for role in ("consumer", "alerts", "dlq"):
            observed = native_observation(values, role, scrape_ns)
            if observed is not None:
                native_roles.add(role)
        for category in ("batch", "detector", "flush_clones"):
            observed = owned_observation(values, category)
            if observed is not None:
                owned_categories.add(category)
                owned_peaks[category] = max(owned_peaks.get(category, 0), observed["peak"])
        logical = metric(values, "processor_logical_buffered_payload_peak_bytes")
        active = metric(values, "processor_clickhouse_peak_inflight_requests")
        requests = metric(values, "processor_clickhouse_requests_started_total")
        failures = metric(values, "processor_clickhouse_request_failures_total")
        if logical is not None: logical_peaks.append(integer(logical, "logical payload peak"))
        if active is not None: active_peaks.append(integer(active, "storage concurrency peak"))
        if requests is not None: request_counts.append(integer(requests, "storage requests started"))
        if failures is not None: request_failures.append(integer(failures, "storage request failures"))
    if "consumer" not in native_roles or owned_categories != {"batch", "detector", "flush_clones"}:
        raise CoreFixtureError("native_or_application_owned_measurement_coverage_missing")
    if (not logical_peaks or max(logical_peaks) <= 0 or not active_peaks or max(active_peaks) > 1 or
            not request_counts or max(request_counts) <= 0 or not request_failures or max(request_failures) != 0):
        raise CoreFixtureError("processing_or_storage_measurement_invalid")
    return {"status": "PASS", "sampler_samples": len(rows), "qualified_groups": len(qualified),
            "process_group_rss_peak_bytes": maximum_rss, "observed_cgroup_memory_peak_bytes": maximum_cgroup,
            "shared_cgroup_scope": any(row["shared_with_sampler"] for row in qualified),
            "processor_metric_samples": len(processor_metrics), "native_roles_observed": sorted(native_roles),
            "owned_categories_observed": sorted(owned_categories), "owned_category_peak_bytes": owned_peaks,
            "logical_payload_peak_bytes": max(logical_peaks), "storage_concurrency_peak": max(active_peaks),
            "storage_requests_started": max(request_counts), "storage_request_failures": max(request_failures),
            "task_id": task_id}


def verify_cleanup_evidence(evidence: Path, task_id: str, limits: dict, *, require_resources: bool):
    resource_cleanup = _json(evidence / "core-resource-cleanup.json")
    if (resource_cleanup.get("task_id") != task_id or resource_cleanup.get("status") != "PASS" or
            resource_cleanup.get("cleanup_exit_code") != 0 or
            resource_cleanup.get("after", {}).get("network") is not None or
            any(value is not None for value in resource_cleanup.get("after", {}).get("volumes", {}).values())):
        raise CoreFixtureError("task_owned_network_or_volume_cleanup_not_verified")
    receipts = {}
    startup_capture = evidence / "kafka-startup-log-capture.json"
    for suffix in ("kafka", "ch"):
        row = _json(evidence / f"{task_id}-{suffix}-cleanup.json")
        if row.get("task_id") != task_id or row.get("container_name") != f"{task_id}-{suffix}" or \
                row.get("removed_verified") is not True:
            raise CoreFixtureError("immutable_container_cleanup_not_verified:" + suffix)
        before = row.get("before")
        if before is None:
            if require_resources:
                raise CoreFixtureError("completed_task_container_resource_receipt_missing:" + suffix)
            receipts[suffix] = {"present": False, "removed_verified": True}
            continue
        if suffix == "kafka" and (startup_capture.is_symlink() or not startup_capture.is_file()):
            raise CoreFixtureError("kafka_startup_log_capture_receipt_missing")
        cap = (limits["resource_caps"]["kafka_memory_bytes"] if suffix == "kafka" else
               limits["resource_caps"]["clickhouse_memory_bytes"])
        swap = (limits["resource_caps"]["kafka_swap_bytes"] if suffix == "kafka" else
                limits["resource_caps"]["clickhouse_swap_bytes"])
        pids = limits["resource_caps"]["kafka_pids"] if suffix == "kafka" else limits["resource_caps"]["clickhouse_pids"]
        if (before.get("memory") != cap or before.get("memory_swap") != swap or
                before.get("pids_limit") != pids or before.get("oom_killed") is not False):
            raise CoreFixtureError("container_limits_or_oom_state_invalid:" + suffix)
        trace = evidence / f"{task_id}-{suffix}-last-live-memory.txt"
        if row.get("memory_capture") != "observed" or trace.is_symlink() or not trace.is_file():
            if require_resources:
                raise CoreFixtureError("container_cgroup_peak_evidence_missing:" + suffix)
            receipts[suffix] = {"present": True, "removed_verified": True,
                                "resource_capture": "unavailable"}
            continue
        lines = trace.read_text().splitlines()
        if len(lines) < 4 or not lines[0].isdecimal() or not lines[-1].isdecimal():
            raise CoreFixtureError("container_cgroup_peak_evidence_malformed:" + suffix)
        peak, swap_current = int(lines[0]), int(lines[-1])
        events = {}
        for line in lines[1:-1]:
            fields = line.split()
            if len(fields) != 2 or not fields[1].isdecimal() or fields[0] in events:
                raise CoreFixtureError("container_memory_event_evidence_malformed:" + suffix)
            events[fields[0]] = int(fields[1])
        if peak > cap or swap_current > swap or any(events.values()):
            raise CoreFixtureError("container_resource_cap_or_event_violation:" + suffix)
        receipts[suffix] = {"present": True, "removed_verified": True,
                            "memory_peak_bytes": peak, "memory_events": events,
                            "swap_current_bytes": swap_current}
    process = _json(evidence / "host-process-cleanup.json")
    if process.get("task_id") != task_id or process.get("verified") is not True:
        raise CoreFixtureError("host_process_cleanup_not_verified")
    startup = _json(startup_capture) if startup_capture.exists() and not startup_capture.is_symlink() else None
    if require_resources and (not isinstance(startup, dict) or startup.get("status") != "captured"):
        raise CoreFixtureError("kafka_startup_log_capture_failed")
    return {"status": "PASS", "containers": receipts, "host_processes": "verified",
            "task_root_removed": True,
            "startup_log_capture": startup.get("status") if isinstance(startup, dict) else "not_started"}


class CoreProductionAdapter:
    def __init__(self, args, task_id: str, evidence: Path, limits: dict):
        self.args, self.task_id, self.evidence, self.limits = args, task_id, evidence, limits
        self.root = Path("/tmp") / task_id
        self.created = False
        self.deadline = None
        self.sampler_started_monotonic = None
        self.progress_lock = threading.Lock()
        self.sender_progress = []

    def remaining(self, function=None):
        # Task work deadlines must not suppress the bounded cleanup attempt.
        if function == "core_cleanup":
            return 180
        if self.deadline is None:
            return 60
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise CoreFixtureError("registered_task_deadline_exceeded")
        return max(1, int(remaining))

    def call(self, function: str, *values):
        if not re.fullmatch(r"core_(?:(?:c[34]_)?[a-z_]+|capture_c4_trigger)", function):
            raise CoreFixtureError("invalid_core_lifecycle_operation")
        proc = subprocess.Popen(["bash", "-c", 'source scripts/m2a2_core_infra.sh; ' + function + ' "$@"',
                                 "core-adapter", *map(str, values)], cwd=ROOT,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                start_new_session=True)
        try:
            out, err = proc.communicate(timeout=self.remaining(function))
        except subprocess.TimeoutExpired as exc:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.communicate()
            raise CoreFixtureError("lifecycle_deadline_exceeded:" + function) from exc
        except BaseException:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.communicate(timeout=2)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.communicate()
            raise
        if proc.returncode:
            (self.evidence / (function + "-stderr.txt")).write_text(err[-8192:])
            raise CoreFixtureError("lifecycle_failed:" + function + ":" + str(proc.returncode))
        return out.strip()

    def admit(self):
        command = [sys.executable, "scripts/resource_preflight.py", self.limits["resource_preflight_profile"]]
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True,
                                timeout=min(60, self.remaining("resource_admission")))
        (self.evidence / "resource-admission.json").write_text(result.stdout[:1_000_000])
        if result.returncode:
            raise CoreFixtureError("fresh_resource_admission_denied_or_failed")
        try:
            row = json.loads(result.stdout)
        except ValueError as exc:
            raise CoreFixtureError("resource_admission_output_malformed") from exc
        if row.get("admitted") is not True or row.get("profile") != self.limits["resource_preflight_profile"]:
            raise CoreFixtureError("resource_admission_not_confirmed")
        return row

    def create(self):
        self.deadline = time.monotonic() + self.limits["task_deadline_seconds"]
        if self.root.exists() or self.root.is_symlink():
            raise CoreFixtureError("task_identity_root_already_exists")
        try:
            self.root = Path(self.call("core_task_create", self.task_id))
            self.created = True
        except Exception:
            try:
                self.created = (self.root.is_dir() and not self.root.is_symlink() and
                                self.root.stat().st_uid == os.getuid())
            except OSError:
                self.created = False
            raise
        return self.root

    @staticmethod
    def _digest(value):
        return hashlib.sha256((json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()).hexdigest()

    def verify_runtime(self, manifest):
        expected = manifest["runtime_provenance"]
        binary_map = {"ingestor_binary_sha256": self.args.ingestor,
                      "processor_binary_sha256": self.args.processor,
                      "kafkaready_binary_sha256": self.args.kafkaready,
                      "topicid_binary_sha256": self.args.topicid,
                      "groupoffset_binary_sha256": self.args.groupoffset,
                      "rawobserver_binary_sha256": self.args.rawobserver,
                      "reducer_binary_sha256": self.args.reducer}
        for key, path in binary_map.items():
            if hashlib.sha256(path.read_bytes()).hexdigest() != expected[key]:
                raise CoreFixtureError("registered_runtime_binary_digest_mismatch:" + key)
        for image, key in (("confluentinc/cp-kafka:7.6.0", "kafka_image_sha256"),
                           ("clickhouse/clickhouse-server:24.3-alpine", "clickhouse_image_sha256")):
            result = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", image],
                                    capture_output=True, text=True, timeout=min(10, self.remaining()))
            actual = result.stdout.strip().removeprefix("sha256:")
            if result.returncode or actual != expected[key]:
                raise CoreFixtureError("registered_runtime_image_digest_mismatch:" + key)
        ingestor_config = {"bootstrap": "localhost:29096", "topic": "{task}.raw",
                           "generation_file": "topic-generation.txt", "auth_file": "api-keys",
                           "port": 18080, "drain_delay_seconds": 1}
        processor_config = {"ledger_v2": True, "trusted_writer_acl_verified": True,
            "expected_generation_fence": True, "native_statistics_interval_ms": 2000,
            "clickhouse_max_inflight_requests": 1, "batch_size_records": 1000,
            "batch_max_bytes": 8388608, "flush_interval_ms": 500, "metrics_port": 19194,
            "clickhouse_timeout_ms": manifest["parameters"].get("clickhouse_timeout_ms", 30000)}
        if getattr(self.args, "comparison_policy", "fixed") == "adaptive":
            processor_config.update(batch_policy="adaptive", adaptive_min_records=4,
                                    adaptive_initial_records=8, adaptive_max_records=1000,
                                    adaptive_rss_low_bytes=167772160, adaptive_rss_high_bytes=230686720)
        if manifest["scenario"] == "c3" and manifest["parameters"]["apply_fault"]:
            processor_config["clickhouse_url"] = "http://127.0.0.1:18127"
        kafka_config = {"version": "7.6.0", "heap_mib": 256, "network_threads": 1,
            "io_threads": 2, "memory_bytes": RESOURCE_CAPS["kafka_memory_bytes"],
            "swap_bytes": RESOURCE_CAPS["kafka_swap_bytes"], "cpu": 1, "pids": 256,
            "partitions": 1, "replication_factor": 1, "auto_create_topics": False}
        ch_config = {"version": "24.3-alpine", "memory_bytes": RESOURCE_CAPS["clickhouse_memory_bytes"],
            "swap_bytes": RESOURCE_CAPS["clickhouse_swap_bytes"], "cpu": 1, "pids": 256,
            "threads_config_sha256": hashlib.sha256(Path("infra/clickhouse/tests/limited-threads.xml").read_bytes()).hexdigest()}
        for key, value in (("ingestor_config_sha256", ingestor_config),
                           ("processor_config_sha256", processor_config),
                           ("kafka_nonsecret_config_sha256", kafka_config),
                           ("clickhouse_nonsecret_config_sha256", ch_config)):
            # Processor's fixed config file uses compact JSON without a newline.
            digest = (hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                      if key == "processor_config_sha256" else self._digest(value))
            if digest != expected[key]:
                raise CoreFixtureError("registered_runtime_configuration_digest_mismatch:" + key)

    def verify_started_config(self, manifest):
        row = _json(self.root / "processor-launch.json")
        if row.get("fixed_config_sha256") != manifest["runtime_provenance"]["processor_config_sha256"]:
            raise CoreFixtureError("started_processor_config_differs_from_registration")

    def bind_manifest(self, manifest, registration, limits_path):
        raw = (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode()
        staged = self.evidence / "manifest-input.json"
        consume_staged = self.args.manifest.absolute() == staged.absolute()
        if consume_staged and (staged.is_symlink() or not staged.is_file()
                               or staged.stat().st_size != len(raw) or staged.read_bytes() != raw):
            raise CoreFixtureError("private_manifest_copy_differs_from_bound_manifest")
        retained = self.evidence / "manifest.json"
        if retained.exists() or retained.is_symlink():
            raise CoreFixtureError("duplicate_retained_manifest_path")
        outputs = (self.root / "manifest.json",) if consume_staged else (self.root / "manifest.json", retained)
        for path in outputs:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw); stream.flush(); os.fsync(stream.fileno())
        if manifest["scenario"] in ("c3", "c4"):
            record = reviewed_fault_record(registration)
            fd = os.open(self.evidence / "fault-review.json",
                         os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(record)
        for source in (registration, registration.with_suffix(registration.suffix + ".approval.json"), limits_path):
            if source.is_symlink() or not source.is_file():
                raise CoreFixtureError("registration_or_rehearsal_provenance_file_missing")
            target = self.evidence / source.name
            if target.exists() or target.is_symlink():
                raise CoreFixtureError("duplicate_provenance_evidence_path")
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(source.read_bytes()); stream.flush(); os.fsync(stream.fileno())
        # The runner fsyncs the staged bytes. Publish them under the retained
        # name after binding provenance, without a second evidence copy.
        if consume_staged:
            staged.rename(retained)
        for directory in (self.root, self.evidence):
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def start_services(self):
        self.call("core_start_services", self.task_id, self.root, self.evidence,
                  self.args.kafkaready, self.args.topicid)

    def start_clients(self):
        self.call("core_start_clients", self.task_id, self.root, self.evidence,
                  self.args.ingestor, self.args.processor, self.limits["readiness_timeout_seconds"],
                  self.scenario, int(self.parameters.get("apply_fault", False)),
                  self.parameters.get("response_hold_ms", 0),
                  self.parameters.get("hold_after_request_count", 1),
                  self.parameters.get("clickhouse_timeout_ms", 30000),
                  getattr(self.args, "comparison_policy", "fixed"))

    def capture_diagnostic_ingestor(self, registration):
        """Bind a diagnostic launch after readiness and before any offers."""
        from m2a2_diagnostic_process_evidence import capture_launch
        from m2a2_startup_diagnostic import validate_registration

        if not self.created or registration.get("task_id") != self.task_id:
            raise CoreFixtureError("diagnostic_task_identity_mismatch")
        revision = registration.get("source_revision")
        validate_registration(registration, None, revision)
        runtime = registration["runtime_provenance"]
        # Reuse the C2 runtime verifier without changing its population contract.
        self.verify_runtime({"runtime_provenance": runtime, "scenario": "c2a", "parameters": {}})
        return capture_launch(self.task_id, revision, runtime["ingestor_binary_sha256"],
                              runtime["ingestor_config_sha256"])

    def start_sampler(self):
        self.call("core_start_sampler", self.task_id, self.root, self.evidence,
                  self.limits["sampler_seconds"])
        self.sampler_started_monotonic = time.monotonic()

    def write_receipts(self, report):
        report = dict(report)
        report["task_id"] = self.task_id
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        if len(raw) > min(MAX_TASK_EVIDENCE, self.limits["evidence_cap_bytes"]):
            raise CoreFixtureError("offer_receipts_exceed_registered_evidence_cap")
        # Durable evidence first: a later task-root write failure must not erase
        # the actual partial acknowledgements when cleanup removes that root.
        for target in (self.evidence / "offer-receipts.json", self.root / "core-offer-receipts.json"):
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw); stream.flush(); os.fsync(stream.fileno())
        path = self.root / "core-offer-receipts.json"
        return path

    def drain(self, receipts, timeout):
        self.call("core_wait_drain", self.task_id, self.root, self.evidence, receipts,
                  self.args.topicid, self.args.groupoffset, timeout)

    def wait_detector_metrics(self, expected_keys):
        started = time.monotonic()
        deadline = started + POST_DRAIN_DETECTOR_WAIT_SECONDS
        if self.deadline is not None:
            deadline = min(deadline, self.deadline)
        if self.sampler_started_monotonic is not None:
            sampler_deadline = (self.sampler_started_monotonic +
                                self.limits["sampler_seconds"] -
                                SAMPLER_SHUTDOWN_RESERVE_SECONDS)
            deadline = min(deadline, sampler_deadline)
        if deadline <= started:
            raise CoreFixtureError("post_drain_detector_measurement_unavailable:bounded_timeout")
        drain_ns = _json(self.evidence / "drain-result.json")["completed_unix_ns"]
        last_error = None
        while time.monotonic() < deadline:
            sample_path = self.evidence / "resource-samples.jsonl"
            try:
                rows = [json.loads(line) for line in sample_path.read_text().splitlines() if line]
                return measure.evaluate_detector_state(rows, expected_keys, drain_unix_ns=drain_ns)
            except (OSError, ValueError, measure.CoreMeasurementError) as exc:
                last_error = type(exc).__name__
                time.sleep(min(DETECTOR_POLL_SECONDS, max(0, deadline-time.monotonic())))
        raise CoreFixtureError("post_drain_detector_measurement_unavailable:bounded_timeout:" +
                               str(last_error))

    def stop_clients(self):
        self.call("core_stop_clients", self.task_id, self.root, self.evidence,
                  self.args.topicid, self.args.groupoffset)

    def capture(self, manifest):
        snapshot = self.call("core_capture", self.task_id, self.root, self.evidence,
            self.args.rawobserver, self.args.topicid, self.args.groupoffset, self.args.reducer,
            manifest["timestamp"], self.args.source_revision)
        receipt = self.evidence / "reducer-result-path.txt"
        if receipt.is_symlink() or not receipt.is_file() or receipt.stat().st_size > 4096:
            raise CoreFixtureError("sealed_reducer_output_receipt_missing_or_unsafe")
        rebuild = Path(receipt.read_text().strip())
        rebuild_root = self.root / "rebuilds-c1"
        if (rebuild.parent != rebuild_root or not re.fullmatch(r"rebuild-[0-9a-f]{64}", rebuild.name)
                or rebuild_root.is_symlink() or rebuild.is_symlink() or not rebuild.is_dir()):
            raise CoreFixtureError("sealed_reducer_output_missing_or_unsafe")
        return Path(snapshot), rebuild

    def record_sender_progress(self, receipt):
        with self.progress_lock:
            self.sender_progress.append(dict(receipt))

    def capture_c4_trigger(self, manifest):
        self.call("core_capture_c4_trigger", self.task_id, self.root, self.evidence,
                  self.args.rawobserver, self.args.topicid, self.args.groupoffset)
        with (self.evidence / "c4-broker-before.jsonl").open() as stream:
            broker = c4._broker_members(manifest, [json.loads(line) for line in stream],
                                        self.task_id, require_complete=False)
        # An ACK can arrive after the broker observation. Join only the
        # captured prefix to completed receipts. Later offers stay in the
        # final sender report and are never inferred to be in this prefix.
        deadline = time.monotonic() + min(2.0, self.remaining())
        while True:
            with self.progress_lock:
                progress = [row for row in self.sender_progress if row["event_id"] in broker]
            if {row["event_id"] for row in progress} == broker.keys():
                break
            if time.monotonic() >= deadline:
                raise CoreFixtureError("C4 broker prefix acknowledgement evidence incomplete")
            time.sleep(0.01)
        receipt_path = self.root / "c4-offers-at-trigger.jsonl"
        raw = b"".join((json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n").encode()
                        for row in progress)
        if len(raw) > 16 << 20:
            raise CoreFixtureError("C4 trigger receipt evidence exceeds its cap")
        fd = os.open(receipt_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw); stream.flush(); os.fsync(stream.fileno())
        retained = self.evidence / "c4-offer-receipts-at-trigger.jsonl"
        fd = os.open(retained, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw); stream.flush(); os.fsync(stream.fileno())
        # This helper independently verifies actual broker payloads, HTTP ACKs,
        # ledger identities and the committed frontier before stopping storage.
        self.call("core_c4_run_outage", self.task_id, self.root, self.evidence,
                  self.evidence / "c4-frontier-before.json", self.root / "manifest.json",
                  receipt_path, self.args.topicid, self.args.groupoffset)

    def watch_c4_trigger(self, manifest, sender_finished, sender_succeeded):
        threshold = manifest["parameters"]["durable_source_count"]
        while True:
            if sender_finished.is_set() and not sender_succeeded.is_set():
                return
            self.call("core_ledger_counts", self.task_id, self.root,
                      self.root / "core-ledger-count-current.json")
            count = _json(self.root / "core-ledger-count-current.json").get("distinct_sources")
            if type(count) is not int:
                raise CoreFixtureError("C4 live durable-source observation malformed")
            if count >= threshold:
                frontier = json.loads(self.call("core_c4_raw_frontier", self.task_id, self.root,
                                               self.args.topicid, self.args.groupoffset))
                rows = [row for row in frontier.get("frontiers", [])
                        if isinstance(row, dict) and row.get("topic") == self.task_id + ".raw"]
                if len(rows) != 1 or type(rows[0].get("committed_next_offset")) is not int:
                    raise CoreFixtureError("C4 live committed-frontier observation malformed")
                if rows[0]["committed_next_offset"] >= threshold:
                    self.capture_c4_trigger(manifest)
                    return
            if sender_finished.is_set():
                raise CoreFixtureError("C4 durable trigger not reached during registered workload")
            if self.deadline is not None and time.monotonic() >= self.deadline:
                raise CoreFixtureError("C4 durable trigger observation exceeded task deadline")
            time.sleep(0.2)

    def capture_c3_evaluation(self, manifest, sender_report):
        if manifest["parameters"]["apply_fault"]:
            source = self.root / "core-response-proxy.jsonl"
            if source.is_symlink() or not source.is_file() or source.stat().st_size > (1 << 20):
                raise CoreFixtureError("C3 response proxy evidence missing or oversized")
            target = self.evidence / "response-proxy-receipts.jsonl"
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(source.read_bytes()); stream.flush(); os.fsync(stream.fileno())
            rows = [json.loads(line) for line in target.read_text().splitlines() if line]
            return c3.verify_proxy_run(rows, sender_report, self.task_id,
                hold_ms=manifest["parameters"]["response_hold_ms"],
                hold_after=manifest["parameters"]["hold_after_request_count"],
                request_timeout_ms=manifest["parameters"]["clickhouse_timeout_ms"],
                require_retry=True)
        return c3.verify_proxy_run([], sender_report, self.task_id, hold_ms=0,
            hold_after=manifest["parameters"]["hold_after_request_count"],
            request_timeout_ms=manifest["parameters"]["clickhouse_timeout_ms"])

    def evaluate_c4_recovery(self, manifest, snapshot):
        if not manifest["parameters"]["apply_fault"]:
            return {"status": "C4_CONTROL_NO_FAULT", "task_id": self.task_id}
        trigger = _json(self.evidence / "c4-trigger.json")
        outage = _json(self.evidence / "c4-outage.json")
        during = outage.get("frontiers_during_outage")
        verified = __import__("m1c_snapshot_export").verify(snapshot)
        semantic = verified["semantic"]
        final_sources = json.loads((snapshot / semantic["sources"]["path"]).read_bytes())
        physical = []
        for chunk in semantic["chunks"]:
            for line in (snapshot / chunk["path"]).read_bytes().splitlines():
                physical.append(json.loads(line))
        final_frontier = _json(self.evidence / "frontier-current.json")
        report = c4.verify_outage_and_recovery(trigger, outage, during, final_sources,
            final_frontier, [json.loads(line) for line in
                (self.evidence / "broker-records.jsonl").read_text().splitlines()], physical,
            self.task_id, manifest)
        drain = _json(self.evidence / "drain-result.json")
        if (drain.get("task_id") != self.task_id or drain.get("drained") is not True or
                type(drain.get("completed_unix_ns")) is not int or
                drain["completed_unix_ns"] < outage["restart_ready_unix_ns"]):
            raise CoreFixtureError("C4 verified drain is missing or predates restart readiness")
        restart_to_drain_ns = drain["completed_unix_ns"] - outage["restart_started_unix_ns"]
        if restart_to_drain_ns <= 0:
            raise CoreFixtureError("C4 restart-to-verified-drain observation is empty")
        report["readiness_to_verified_drain_ns"] = (drain["completed_unix_ns"] -
                                                    outage["restart_ready_unix_ns"])
        report["reprocessed_sources_per_second_restart_to_verified_drain"] = (
            report["replayed_outstanding_sources"] * 1e9 / restart_to_drain_ns)
        path = self.evidence / "c4-recovery-evaluation.json"
        path.write_text(json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n")
        path.chmod(0o600)
        return report

    def cleanup(self):
        if self.created and self.root.exists():
            secrets = []
            collection_failed = False
            try:
                for path in self.root.rglob("*"):
                    if path.suffix not in (".password", ".properties", ".conf", ".env") and path.name != "api.header":
                        continue
                    if path.is_symlink() or not path.is_file() or path.stat().st_size > 8192:
                        raise CoreFixtureError("unsafe_task_credential_input")
                    raw = path.read_bytes()
                    for value in re.findall(rb"(?i)(?:password|Bearer)\s*[=: ]\s*([^\s;\"']+)", raw):
                        if value:
                            secrets.append(value)
                    if path.suffix == ".password":
                        token = raw.strip()
                        if token:
                            secrets.append(token)
            except (OSError, CoreFixtureError):
                # Resource release must still be attempted when a credential
                # file has disappeared or cannot safely be inspected.
                collection_failed = True
            cleanup_error = None
            try:
                self.call("core_cleanup", self.task_id, self.evidence)
            except Exception as exc:
                # Cleanup can itself emit diagnostics before it reports failure.
                # Redaction must still run over those files before propagating it.
                cleanup_error = exc
            try:
                for path in self.evidence.rglob("*"):
                    if path.is_symlink():
                        raise CoreFixtureError("linked_cleanup_evidence_refused")
                    if path.is_dir():
                        continue
                    if not path.is_file():
                        raise CoreFixtureError("unsupported_cleanup_evidence_entry")
                    if path.stat().st_size > self.limits["evidence_cap_bytes"]:
                        raise CoreFixtureError("cleanup_evidence_file_cap_exceeded")
                    raw = path.read_bytes()
                    for secret in secrets:
                        raw = raw.replace(secret, b"[REDACTED]")
                    # JSON diagnostics may contain credentials that were not
                    # present in the task's credential files. Preserve valid
                    # JSON while masking escaped string values as well.
                    raw = re.sub(rb'(?i)("password"\s*:\s*)"(?:\\.|[^"\\])*"',
                                 rb'\1"[REDACTED]"', raw)
                    raw = re.sub(rb"(?i)(password\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|[^\s;]+)",
                                 rb"\1[REDACTED]", raw)
                    if raw != path.read_bytes():
                        path.write_bytes(raw); path.chmod(0o600)
                    if any(secret in raw for secret in secrets):
                        raise CoreFixtureError("credential_value_retained_in_evidence")
                if collection_failed:
                    raise CoreFixtureError("task_credential_inventory_unverified")
                self.evidence.joinpath("core-credential-redaction.json").write_text(
                    json.dumps({"version": 1, "task_id": self.task_id, "status": "PASS",
                                "credential_values_found_after_redaction": 0}, sort_keys=True) + "\n")
                self.evidence.joinpath("core-credential-redaction.json").chmod(0o600)
            except Exception as exc:
                # Never retain exception text here: filesystem errors can include
                # paths or credential material. Keep only bounded allowlisted
                # failure categories so the next artifact is diagnostic and safe.
                reason = "cleanup_evidence_processing_failed"
                if isinstance(exc, CoreFixtureError):
                    allowed_reasons = {
                        "linked_cleanup_evidence_refused",
                        "task_credential_inventory_unverified",
                        "unsupported_cleanup_evidence_entry",
                        "cleanup_evidence_file_cap_exceeded",
                        "credential_value_retained_in_evidence",
                    }
                    if str(exc) in allowed_reasons:
                        reason = str(exc)
                elif isinstance(exc, OSError):
                    reason = "cleanup_evidence_io_failed"
                try:
                    self.evidence.joinpath("core-credential-redaction.json").write_text(
                        json.dumps({"version": 1, "task_id": self.task_id, "status": "FAIL",
                                    "credential_values_found_after_redaction": "unknown",
                                    "failure_reason": reason},
                                   sort_keys=True) + "\n")
                    self.evidence.joinpath("core-credential-redaction.json").chmod(0o600)
                except OSError:
                    pass
                raise
            if cleanup_error is not None:
                raise cleanup_error
            self.created = False


def _absolute_windows(limits: dict, sender_report: dict):
    anchor = sender_report.get("schedule_start_unix_ns")
    if type(anchor) is not int or anchor <= 0:
        raise CoreFixtureError("sender_wall_clock_anchor_missing")
    return [{"name": row["name"],
             "start_unix_ns": anchor + int(row["start_offset_seconds"] * 1e9),
             "end_unix_ns": anchor + int(row["end_offset_seconds"] * 1e9)}
            for row in limits["native_coverage"]["windows"]]


def run_task(manifest: dict, registration: Path, limits_path: Path, evidence: Path, ops,
             *, task_id: str | None = None, sender_execute=sender.execute,
             oracle_reconcile=oracle.reconcile):
    # The run ID binds matched source identities; task ID binds isolated runtime
    # resources. Keeping them separate prevents pair arms from sharing topics,
    # groups, ports, volumes or task roots.
    task_id = task_id or f"m2a2-core-{manifest.get('scenario')}-ci.{manifest.get('run')}"
    outcome = {"version": 1, "task_id": task_id, "scenario": manifest.get("scenario"),
               "condition": manifest.get("condition"), "classification": "rehearsal_only",
               "status": "RUNNING", "stages": [], "cleanup": "not_started"}
    evidence.mkdir(parents=True, exist_ok=True, mode=0o700)
    if (evidence.is_symlink() or evidence.stat().st_uid != os.getuid() or
            evidence.stat().st_mode & 0o077):
        raise CoreFixtureError("task_evidence_directory_must_be_private_and_task_owned")
    created = False

    def stage(name, callback, *args, **kwargs):
        outcome["active_stage"] = name
        value = callback(*args, **kwargs)
        outcome["stages"].append({"name": name, "status": "PASS"})
        outcome.pop("active_stage", None)
        return value

    try:
        if not TASK_RE.fullmatch(task_id):
            raise CoreFixtureError("invalid_core_task_identity")
        if registration.is_symlink() or not registration.is_file():
            raise CoreFixtureError("registration_path_missing_or_linked")
        validate(manifest, registration)
        limits = validate_limits(limits_path, manifest)
        if manifest.get("scenario") not in ("c2a", "c2b", "c3", "c4"):
            raise CoreFixtureError("unsupported_core_experiment_scenario")
        ops.scenario = manifest["scenario"]
        ops.parameters = manifest["parameters"]
        ops.manifest = manifest
        admission = stage("admission", ops.admit)
        outcome["admission"] = admission
        ops.limits = limits
        stage("registered_production_runtime_provenance", ops.verify_runtime, manifest)
        try:
            stage("task_create", ops.create)
            created = True
        except Exception:
            created = bool(getattr(ops, "created", False))
            raise
        stage("task_manifest_and_registration_binding", ops.bind_manifest, manifest, registration, limits_path)
        stage("service_start_and_kafka_clickhouse_init", ops.start_services)
        stage("production_client_start_and_readiness", ops.start_clients)
        stage("effective_processor_configuration_check", ops.verify_started_config, manifest)
        stage("resource_sampler_start", ops.start_sampler)
        transport = sender.HttpTransport("http://127.0.0.1:18080/ingest",
                                         ops.root / "api.header",
                                         manifest["request_timeout_ms"] / 1000,
                                         deadline_monotonic=ops.deadline)
        def run_registered_workload(*sender_args):
            if (manifest["scenario"] == "c4" and manifest["parameters"]["apply_fault"] and
                    sender_execute is sender.execute):
                result = sender_execute(*sender_args, progress_callback=ops.record_sender_progress)
            else:
                result = sender_execute(*sender_args)
            receipt_path = ops.write_receipts(result)
            if (result.get("status") != "SCHEDULE_COMPLETE" or
                    result.get("attempted_offers") != 1024 or
                    result.get("registered_count") != 1024 or
                    result.get("completed_requests") != 1024 or
                    result.get("acknowledged_offers") != 1024):
                raise CoreFixtureError("registered_sender_schedule_or_acknowledgement_failed")
            sender_succeeded.set()
            return result, receipt_path

        sender_finished = threading.Event()
        sender_succeeded = threading.Event()
        c4_monitor_errors = []
        c4_monitor = None
        if manifest["scenario"] == "c4" and manifest["parameters"]["apply_fault"]:
            def monitor_c4():
                try:
                    ops.watch_c4_trigger(manifest, sender_finished, sender_succeeded)
                except Exception as error:
                    c4_monitor_errors.append(error)
            c4_monitor = threading.Thread(target=monitor_c4, name="m2a2-c4-trigger-monitor")
            c4_monitor.start()
        sender_stage_error = None
        try:
            report, offer_path = stage("registered_workload_and_receipt_retention",
                                       run_registered_workload, manifest, registration, transport)
        except BaseException as error:
            sender_stage_error = error
        finally:
            sender_finished.set()
        if c4_monitor is not None:
            c4_monitor.join(timeout=ops.limits["task_deadline_seconds"] + 240)
            if c4_monitor.is_alive():
                raise CoreFixtureError("C4 trigger/outage monitor exceeded its bounded join deadline")
            if c4_monitor_errors:
                raise CoreFixtureError("C4 live trigger or outage failed:" +
                                       str(c4_monitor_errors[0])[:180]) from c4_monitor_errors[0]
            if sender_stage_error is None:
                outcome["c4_live_trigger"] = stage("live_durable_frontier_trigger_and_outage",
                    lambda: {"status": _json(ops.evidence / "c4-outage.json").get("status"),
                             "task_id": ops.task_id})
        if sender_stage_error is not None:
            raise sender_stage_error
        stage("durable_drain_and_frontier", ops.drain, offer_path, manifest["drain_timeout_seconds"])
        if manifest["scenario"] == "c2a":
            expected_keys = 1
        elif manifest["scenario"] == "c2b":
            expected_keys = manifest["parameters"]["distinct_detector_keys"]
        else:
            signatures = set()
            for item in manifest["records"]:
                body = json.loads(item["body"])
                signatures.add((body["name"], body["host"], body["unit"],
                                json.dumps(body["tags"], sort_keys=True, separators=(",", ":"))))
            expected_keys = len(signatures)
        pre_stop_detector = stage("post_drain_detector_observation", ops.wait_detector_metrics,
                                  expected_keys)
        outcome["detector_state"] = pre_stop_detector
        stage("production_client_stop", ops.stop_clients)
        if manifest["scenario"] == "c3":
            outcome["storage_fault_evaluation"] = stage("actual_clickhouse_proxy_evaluation",
                ops.capture_c3_evaluation, manifest, report)
        snapshot, rebuild = stage("raw_broker_snapshot_and_reducer_capture", ops.capture, manifest)
        if manifest["scenario"] == "c4":
            outcome["fault_recovery_evaluation"] = stage("c4_restart_replay_membership_evaluation",
                ops.evaluate_c4_recovery, manifest, snapshot)
        # Capture processors' final native generation before stopping the sampler.
        stage("sampler_termination", ops.call, "core_stop_sampler", ops.task_id,
              ops.root, ops.evidence)
        report_path = ops.evidence / "offer-receipts.json"
        topic = f"{task_id}.raw"
        generation = (ops.root / "topic-generation.txt").read_text().strip()
        def checked_oracle(*oracle_args):
            result = oracle_reconcile(*oracle_args)
            if result.get("status") != "SOURCE_CORRECTNESS_PASS":
                raise CoreFixtureError("independent_correctness_oracle_rejected_evidence")
            return result

        correctness = stage("independent_source_ledger_reducer_oracle", checked_oracle,
            ops.root / "manifest.json", registration, report_path,
            ops.evidence / "broker-records.jsonl", snapshot,
            rebuild, ops.evidence / "dlq-observation.json", topic,
            generation, task_id, ops.evidence)
        correctness_path = ops.evidence / "correctness.json"
        correctness_path.write_text(json.dumps(correctness, sort_keys=True, separators=(",", ":")) + "\n")
        correctness_path.chmod(0o600)
        resource = stage("resource_and_native_measurement", evaluate_resources,
                         ops.evidence / "resource-samples.jsonl",
                         ops.evidence / "sampler-status.json", limits, task_id)
        native = stage("native_generation_coverage", measure.evaluate_native_coverage,
                       [json.loads(line) for line in (ops.evidence / "resource-samples.jsonl").read_text().splitlines()],
                       _absolute_windows(limits, report), role="consumer",
                       freshness_seconds=limits["native_coverage"]["freshness_seconds"],
                       scrape_grace_seconds=limits["native_coverage"]["scrape_grace_seconds"])
        outcome.update({"correctness": correctness, "resources": resource,
                        "native_coverage": native,
                        "measurement": "PASS"})
    except (Exception, KeyboardInterrupt) as exc:
        outcome["status"] = "FAIL"
        outcome["failed_stage"] = outcome.pop("active_stage", "validation")
        outcome["error_type"] = type(exc).__name__
        outcome["reason"] = (str(exc)[:400] if isinstance(exc, CoreFixtureError)
                             else "task_operation_failed")
    finally:
        if created:
            try:
                ops.cleanup()
                outcome["cleanup"] = "PASS"
            except Exception as exc:
                outcome["cleanup"] = "FAIL"
                outcome["cleanup_error"] = type(exc).__name__
                outcome["status"] = "FAIL"
        if outcome["cleanup"] == "PASS":
            try:
                cleanup = verify_cleanup_evidence(evidence, task_id, ops.limits,
                                                  require_resources=outcome.get("measurement") == "PASS")
                if not (ops.root.exists() is False):
                    raise CoreFixtureError("task_root_cleanup_not_verified")
                outcome["cleanup_evidence"] = cleanup
            except Exception as exc:
                outcome["cleanup"] = "FAIL"
                outcome["cleanup_error"] = str(exc)[:200]
                outcome["status"] = "FAIL"
        try:
            evidence_cap = (getattr(ops, "limits", {}) or {}).get("evidence_cap_bytes", MAX_TASK_EVIDENCE)
            if _tree_bytes(evidence) > evidence_cap:
                raise CoreFixtureError("registered_task_evidence_cap_exceeded")
            inventory = []
            for item in sorted(evidence.rglob("*")):
                if item.is_symlink():
                    raise CoreFixtureError("linked_task_evidence_refused")
                if item.is_file() and item != evidence / "evidence-inventory.json":
                    inventory.append({"path": item.relative_to(evidence).as_posix(),
                                      "bytes": item.stat().st_size,
                                      "sha256": hashlib.sha256(item.read_bytes()).hexdigest()})
            inventory_body = {"version": 1, "task_id": task_id,
                              "includes_outcome": False, "files": inventory}
            inventory_raw = (json.dumps(inventory_body, sort_keys=True, separators=(",", ":")) + "\n").encode()
            inventory_path = evidence / "evidence-inventory.json"
            fd = os.open(inventory_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(inventory_raw); stream.flush(); os.fsync(stream.fileno())
            outcome["evidence_inventory_sha256"] = hashlib.sha256(inventory_raw).hexdigest()
        except Exception as exc:
            outcome["status"] = "FAIL"
            outcome["evidence_error"] = str(exc)[:200]
        try:
            evidence_bytes = _tree_bytes(evidence)
            outcome["retained_evidence_bytes_before_outcome"] = evidence_bytes
            if evidence_bytes > (getattr(ops, "limits", {}) or {}).get("evidence_cap_bytes", MAX_TASK_EVIDENCE):
                raise CoreFixtureError("registered_task_evidence_cap_exceeded")
        except Exception as exc:
            outcome["status"] = "FAIL"
            outcome["evidence_error"] = str(exc)[:200]
        outcome["status"] = "PASS" if outcome["status"] == "RUNNING" and outcome["cleanup"] == "PASS" else "FAIL"
        outcome["completed_unix_ns"] = time.time_ns()
        encoded = (json.dumps(outcome, sort_keys=True, separators=(",", ":")) + "\n").encode()
        if len(encoded) > MAX_OUTCOME_BYTES:
            outcome = {"version": 1, "task_id": task_id, "classification": "rehearsal_only",
                       "status": "FAIL", "reason": "bounded_outcome_exceeded"}
            encoded = (json.dumps(outcome, sort_keys=True, separators=(",", ":")) + "\n").encode()
        cap = (getattr(ops, "limits", {}) or {}).get("evidence_cap_bytes", MAX_TASK_EVIDENCE)
        if outcome.get("retained_evidence_bytes_before_outcome", cap) + len(encoded) > cap:
            outcome = {key: outcome[key] for key in (
                "version", "task_id", "classification", "status", "failed_stage", "reason", "error_type",
                "cleanup", "cleanup_error", "retained_evidence_bytes_before_outcome") if key in outcome}
            outcome.update(status="FAIL", evidence_error="registered_task_evidence_cap_exceeded_including_outcome")
            encoded = (json.dumps(outcome, sort_keys=True, separators=(",", ":")) + "\n").encode()
        path = evidence / "outcome.json"
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
    return outcome


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=("c2a", "c2b", "c3", "c4"))
    parser.add_argument("condition")
    parser.add_argument("--run", required=True)
    parser.add_argument("--task-id", required=True,
                        help="unique isolated task ID; separate from matched source run ID")
    parser.add_argument("--registration", type=Path, required=True)
    parser.add_argument("--limits", type=Path, required=True)
    parser.add_argument("--comparison-policy", choices=("fixed", "adaptive"), default="fixed")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--source-revision", required=True)
    for name in ("ingestor", "processor", "kafkaready", "topicid", "groupoffset", "rawobserver", "reducer"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args(argv)
    def terminate(signum, _frame):
        raise CoreFixtureError("termination_requested:" + signal.Signals(signum).name)
    signal.signal(signal.SIGTERM, terminate)
    if (not re.fullmatch(r"[A-Za-z0-9]{6}", args.run) or
            not TASK_RE.fullmatch(args.task_id) or
            not args.task_id.startswith(f"m2a2-core-{args.scenario}-ci.") or
            args.manifest.is_symlink() or not args.manifest.is_file()):
        parser.error("task identity or manifest path invalid")
    if args.manifest.stat().st_uid != os.getuid() or args.manifest.stat().st_mode & 0o077:
        parser.error("manifest must be a private task-owned file")
    for name in ("ingestor", "processor", "kafkaready", "topicid", "groupoffset", "rawobserver", "reducer"):
        path = getattr(args, name)
        if not path.is_absolute() or path.is_symlink() or not path.is_file() or not os.access(path, os.X_OK):
            parser.error("unsafe or missing production binary: " + name)
    if args.comparison_policy == "adaptive" and not (
            (args.scenario, args.condition) == ("c2b", "keys-256") or args.scenario == "c4"):
        parser.error("adaptive comparison requires the representative keys-256 workload or registered C4 recovery")
    manifest = _json(args.manifest)
    if (manifest.get("scenario") != args.scenario or manifest.get("condition") != args.condition or
            manifest.get("run") != args.run or manifest.get("source_revision") != args.source_revision):
        parser.error("manifest task/scenario/source binding mismatch")
    ops = CoreProductionAdapter(args, args.task_id, args.evidence, {})
    try:
        if args.scenario in ("c3", "c4"):
            reviewed_fault_record(args.registration)
        ops.limits = validate_limits(args.limits, manifest)
        result = run_task(manifest, args.registration, args.limits, args.evidence, ops,
                          task_id=args.task_id)
    except (CoreFixtureError, ValueError, OSError) as exc:
        parser.exit(1, "core fixture rejected: " + str(exc)[:400] + "\n")
    print(json.dumps(result, sort_keys=True))
    return 0 if result.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
