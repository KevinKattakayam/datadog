#!/usr/bin/env python3
"""Stop and restart one immutable, task-owned ClickHouse container for C4.

This bounded controller deliberately accepts a frontier-observer callback so
the caller must use the independently captured Kafka/ledger observation path.
It does not infer a frontier from request ordinals or stop containers by name.
"""
from __future__ import annotations

import hashlib
import argparse
import json
import os
import re
import subprocess
import time
from pathlib import Path

TASK = re.compile(r"m2a2-core-c4-ci\.[A-Za-z0-9]{6}\Z")
CONTAINER = re.compile(r"[0-9a-f]{64}\Z")
MAX_OBSERVATIONS = 128


class OutageError(RuntimeError):
    def __init__(self, message, evidence=None):
        super().__init__(message)
        self.evidence = evidence


def retain_receipt(report, task_root, path, *, cap_bytes=1 << 20):
    root, output = Path(task_root), Path(path)
    if (root.is_symlink() or not root.is_dir() or output.parent != root or output.is_symlink()):
        raise OutageError("unsafe_task_evidence_path")
    info = root.stat(follow_symlinks=False)
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise OutageError("task_evidence_directory_not_private")
    raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(raw) > cap_bytes:
        raise OutageError("outage_receipt_cap_exceeded")
    fd = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        output.unlink(missing_ok=True)
        raise
    return hashlib.sha256(raw).hexdigest()


def _inspect(container_id, task_id, run):
    result = run(["docker", "inspect", "--type", "container", container_id],
                 capture_output=True, text=True, timeout=5)
    if result.returncode or len(result.stdout) > 262_144:
        raise OutageError("container_inspect_failed_or_oversized")
    try:
        rows = json.loads(result.stdout)
        if not isinstance(rows, list) or len(rows) != 1:
            raise ValueError("cardinality")
        row = rows[0]
    except (ValueError, TypeError) as exc:
        raise OutageError("container_inspect_malformed") from exc
    if (row.get("Id") != container_id or row.get("Name") != "/" + task_id + "-ch" or
            ((row.get("Config") or {}).get("Labels") or {}).get("m1c.task") != task_id):
        raise OutageError("immutable_container_task_binding_mismatch")
    return row


def run_outage(task_id, container_id, initial_frontier, observe_frontier, *,
               wait_ready,
               outage_seconds=10, sample_interval_seconds=1,
               run=subprocess.run, clock=time.monotonic_ns, sleep=time.sleep):
    if (not TASK.fullmatch(task_id) or not CONTAINER.fullmatch(container_id) or
            type(outage_seconds) is not int or outage_seconds != 10 or
            type(sample_interval_seconds) not in (int, float) or
            not 0.25 <= sample_interval_seconds <= 1 or
            not isinstance(initial_frontier, dict) or not callable(observe_frontier) or
            not callable(wait_ready)):
        raise OutageError("unapproved_or_invalid_rehearsal_parameters")
    original = _inspect(container_id, task_id, run)
    if not (original.get("State") or {}).get("Running"):
        raise OutageError("clickhouse_not_running_before_fault")
    initial_rows = initial_frontier.get("frontiers", [])
    if len(initial_rows) != 1:
        raise OutageError("initial_raw_frontier_cardinality_invalid")
    initial = initial_rows[0]
    initial_commit = initial.get("committed_next_offset")
    initial_end = initial.get("log_end_next_offset")
    initial_generation = initial.get("generation")
    if (type(initial_commit) is not int or type(initial_end) is not int or
            initial_commit < 0 or initial_end < initial_commit or
            not isinstance(initial_generation, str)):
        raise OutageError("initial_raw_frontier_invalid")
    previous_log_end = initial_end
    stop_attempted = True
    actually_stopped = False
    outage_started = False
    started_same = False
    restart_ready_unix_ns = None
    restart_started_unix_ns = None
    start_ns = None
    end_ns = None
    observations = []
    error = None
    interrupted = None
    try:
        stop = run(["docker", "stop", "--time", "1", container_id],
                   capture_output=True, text=True, timeout=10)
        stopped = _inspect(container_id, task_id, run)
        actually_stopped = not (stopped.get("State") or {}).get("Running")
        if stop.returncode or not actually_stopped or (stopped.get("State") or {}).get("OOMKilled"):
            raise OutageError("immutable_container_stop_failed_or_unclean")
        outage_started = True
        start_ns = clock()
        deadline = start_ns + outage_seconds * 1_000_000_000
        next_sample = start_ns
        while clock() < deadline:
            if len(observations) >= MAX_OBSERVATIONS:
                raise OutageError("outage_observation_cap")
            if clock() >= next_sample:
                state = _inspect(container_id, task_id, run).get("State") or {}
                if state.get("Running"):
                    raise OutageError("clickhouse_restarted_during_registered_outage")
                frontier = observe_frontier()
                if not isinstance(frontier, dict):
                    raise OutageError("frontier_observer_returned_invalid_evidence")
                rows = frontier.get("frontiers", []) if isinstance(frontier, dict) else []
                if len(rows) != 1:
                    raise OutageError("frontier_observer_returned_invalid_cardinality")
                point = rows[0]
                if (point.get("generation") != initial_generation or
                        point.get("committed_next_offset") != initial_commit or
                        type(point.get("log_end_next_offset")) is not int or
                        point["log_end_next_offset"] < previous_log_end):
                    error = "committed_frontier_advanced_or_log_end_regressed_during_outage"
                else:
                    previous_log_end = point["log_end_next_offset"]
                observations.append({"observed_monotonic_ns": clock(), **frontier})
                next_sample += int(sample_interval_seconds * 1_000_000_000)
            sleep(min(sample_interval_seconds / 4,
                      max(0, (deadline - clock()) / 1_000_000_000)))
    except Exception as exc:
        error = error or (str(exc) if isinstance(exc, OutageError) else type(exc).__name__)
        interrupted = exc
    finally:
        if stop_attempted:
            try:
                current = _inspect(container_id, task_id, run)
                state = current.get("State") or {}
                if not state.get("Running"):
                    if outage_started:
                        # The stopped interval ends when restart is requested.
                        # Startup and readiness have separate wall-clock receipts.
                        end_ns = clock()
                    restart_started_unix_ns = time.time_ns()
                    start = run(["docker", "start", container_id], capture_output=True,
                                text=True, timeout=20)
                    if start.returncode == 0:
                        current = _inspect(container_id, task_id, run)
                        state = current.get("State") or {}
                        ready = (wait_ready(task_id, container_id, 60)
                                 if current.get("Id") == container_id and state.get("Running") is True
                                 else False)
                        started_same = (current.get("Id") == container_id and
                                        state.get("Running") is True and ready is True)
                        if started_same:
                            restart_ready_unix_ns = time.time_ns()
                    if not started_same:
                        error = error or "same_clickhouse_container_restart_failed"
                elif outage_started:
                    error = error or "clickhouse_restarted_outside_task_controller"
            except Exception as exc:
                error = error or "restart_verification_" + type(exc).__name__
    report = {"version": 1, "task_id": task_id, "container_id": container_id,
              "removed": False if started_same else None, "same_container_restarted": started_same,
              "outage_started_monotonic_ns": start_ns,
              "outage_ended_monotonic_ns": end_ns,
              "restart_started_unix_ns": restart_started_unix_ns,
              "restart_ready_unix_ns": restart_ready_unix_ns,
              "frontier_sample_interval_ms": round(sample_interval_seconds * 1000),
              "frontiers_during_outage": observations,
              "initial_frontier": initial_frontier,
              "status": "FAIL" if error or interrupted else "OUTAGE_CAPTURED",
              "failure_category": error}
    if interrupted:
        raise OutageError(error or "outage_observation_interrupted", report) from interrupted
    if start_ns is None or end_ns is None:
        raise OutageError("outage_interval_was_not_observed", report)
    deadline = start_ns + outage_seconds * 1_000_000_000
    if error:
        raise OutageError(error, report)
    if (end_ns - start_ns < outage_seconds * 1_000_000_000 or len(observations) < 2 or
            observations[0]["observed_monotonic_ns"] > start_ns + 1_000_000_000 or
            observations[-1]["observed_monotonic_ns"] < deadline - 1_000_000_000):
        report["status"] = "FAIL"
        report["failure_category"] = "outage_duration_or_frontier_coverage_incomplete"
        raise OutageError(report["failure_category"], report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", choices=("run",))
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--container-id", required=True)
    for name in ("initial-frontier", "manifest", "offer-receipts", "broker-records",
                 "durable-sources", "frontier-binary", "offset-binary", "task-root", "evidence"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        import m2a2_core_c4 as verifier

        def read_json(path):
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 8 << 20:
                raise OutageError("unsafe_or_oversized_c4_input")
            return json.loads(path.read_bytes())

        def read_jsonl(path):
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 16 << 20:
                raise OutageError("unsafe_or_oversized_c4_input")
            return [json.loads(line) for line in path.read_text().splitlines() if line]

        manifest = read_json(args.manifest)
        if args.offer_receipts.suffix == ".jsonl":
            offer_receipts = read_jsonl(args.offer_receipts)
        else:
            sender = read_json(args.offer_receipts)
            offer_receipts = sender.get("receipts")
        broker = read_jsonl(args.broker_records)
        durable = read_jsonl(args.durable_sources)
        observed = read_json(args.initial_frontier)
        raw_rows = [row for row in observed.get("frontiers", [])
                    if isinstance(row, dict) and row.get("topic") == args.task_id + ".raw"]
        if len(raw_rows) != 1:
            raise OutageError("initial_actual_raw_frontier_missing")
        stable = {"task_id": args.task_id, "frontiers": raw_rows}
        trigger = verifier.prepare_trigger(manifest, offer_receipts, broker,
            durable, stable, args.task_id,
            expected_durable_count=manifest["parameters"]["durable_source_count"])
        retain_receipt(trigger, args.task_root, args.task_root / "c4-trigger.json")
        _write_evidence(args.evidence / "c4-trigger.json", trigger)

        def observe_frontier():
            command = ["bash", "-c",
                'source scripts/m2a2_core_infra.sh; core_c4_raw_frontier "$1" "$2" "$3" "$4"',
                "c4-frontier", args.task_id, str(args.task_root),
                str(args.frontier_binary), str(args.offset_binary)]
            result = subprocess.run(command, capture_output=True, text=True, timeout=15)
            if result.returncode:
                raise OutageError("actual_kafka_frontier_observation_failed")
            current = json.loads(result.stdout)
            rows = [row for row in current.get("frontiers", [])
                    if isinstance(row, dict) and row.get("topic") == args.task_id + ".raw"]
            if len(rows) != 1:
                raise OutageError("outage_raw_frontier_missing")
            return {"task_id": args.task_id, "frontiers": rows}

        def wait_ready(task, _container, timeout):
            command = ["bash", "-c",
                'source scripts/m2a2_core_infra.sh; core_wait_clickhouse "$1" "$2" "$3"',
                "c4-ready", task, str(timeout), _container]
            try:
                return subprocess.run(command, stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, timeout=timeout + 2).returncode == 0
            except (OSError, subprocess.TimeoutExpired):
                return False

        outage = run_outage(args.task_id, args.container_id, stable, observe_frontier,
            wait_ready=wait_ready, outage_seconds=manifest["parameters"]["outage_seconds"],
            sample_interval_seconds=manifest["parameters"]["frontier_sample_interval_ms"] / 1000)
        retain_receipt(outage, args.task_root, args.task_root / "c4-outage.json")
        _write_evidence(args.evidence / "c4-outage.json", outage)
    except (OutageError, OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        report = getattr(exc, "evidence", None) or {"version": 1, "task_id": args.task_id,
            "container_id": args.container_id, "status": "FAIL",
            "failure_category": type(exc).__name__}
        for path in (args.task_root / "c4-outage.json", args.evidence / "c4-outage.json"):
            try:
                if path.parent == args.task_root:
                    retain_receipt(report, args.task_root, path)
                else:
                    _write_evidence(path, report)
            except (OSError, OutageError, FileExistsError):
                pass
        parser.exit(1, "C4 controlled outage failed closed: " + str(exc)[:200] + "\n")
    print(json.dumps({"status": outage["status"], "task_id": args.task_id,
                      "outage_started_monotonic_ns": outage["outage_started_monotonic_ns"],
                      "outage_ended_monotonic_ns": outage["outage_ended_monotonic_ns"]}, sort_keys=True))
    return 0


def _write_evidence(path: Path, value):
    if path.exists() or path.is_symlink():
        raise OutageError("duplicate_outage_evidence")
    raw = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw); stream.flush(); os.fsync(stream.fileno())


if __name__ == "__main__":
    raise SystemExit(main())
