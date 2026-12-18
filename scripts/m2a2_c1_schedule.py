#!/usr/bin/env python3
"""Deterministic matched C1 manifests and injectable monotonic scheduler.

This host-side component only creates and offers records. Broker membership,
durability and aggregation must be reconciled by the later runtime oracle.
"""
import argparse
import base64
import hashlib
import json
import re
import time
from pathlib import Path

from m2a2_smoke_fixture import compact, expand, semantic_hash

VERSION = 1
SEED = "m2a2-c1-cal-v1"
POPULATION = 1600
WINDOW_SECONDS = 80
MAX_RECORD_BYTES = 64 << 10
MAX_TOTAL_BYTES = 8 << 20
TENANT = "tenant-a"
PARTITIONS = 1
_RUN = re.compile(r"[A-Za-z0-9]{6}\Z")
_EVENT = re.compile(r"m2a2:c1:[A-Za-z0-9]{6}:[0-9]{4}\Z")


class ScheduleFailure(RuntimeError):
    """A failed registered offer schedule with bounded, incomplete evidence."""
    def __init__(self, message, partial):
        super().__init__(message)
        self.partial = partial


def scheduled_offset(arm, index):
    if arm not in ("steady", "burst") or type(index) is not int or not 0 <= index < POPULATION:
        raise ValueError("invalid arm or event index")
    if arm == "steady":
        return index * 0.05
    window, within = divmod(index, 400)
    return window * 20.0 + within * 0.025


def generate(run, timestamp, *, now=None):
    if not isinstance(run, str) or not _RUN.fullmatch(run):
        raise ValueError("invalid C1 run identity")
    now = int(time.time()) if now is None else now
    if type(timestamp) is not int or not now - 86400 < timestamp <= now + 60:
        raise ValueError("expired or future C1 timestamp")
    records = []
    for index in range(POPULATION):
        event = {"schema_version": 2, "event_id": f"m2a2:c1:{run}:{index:04d}",
                 "name": "m2a2.c1.scalar", "host": "m2-c1-host", "unit": "count",
                 "value": 1, "timestamp": timestamp,
                 "tags": {"shape": expand(f"c1:{index}", 64)}}
        body = compact(event)
        if len(body) > MAX_RECORD_BYTES:
            raise ValueError("C1 record exceeds serialized payload limit")
        records.append({"index": index, "event_id": event["event_id"],
                        "tenant": TENANT, "partition": index % PARTITIONS,
                        "body": body.decode("utf-8"), "bytes": len(body),
                        "payload_sha256": hashlib.sha256(body).hexdigest(),
                        "semantic_hash": semantic_hash(event, TENANT),
                        "scheduled_offset_ns": int(scheduled_offset("steady", index) * 1e9)})
    if sum(row["bytes"] for row in records) > MAX_TOTAL_BYTES:
        raise ValueError("C1 manifest source bytes exceed limit")
    manifest = {"version": VERSION, "seed": SEED, "run": run,
                "population": POPULATION, "tenant": TENANT,
                "partitions": PARTITIONS, "timestamp": timestamp,
                "window_seconds": WINDOW_SECONDS,
                "max_record_bytes": MAX_RECORD_BYTES,
                "max_source_bytes": MAX_TOTAL_BYTES,
                "records": records}
    validate_manifest(manifest)
    return manifest


def validate_manifest(manifest, *, arm=None):
    try:
        if (not isinstance(manifest, dict) or manifest.get("version") != VERSION or
                manifest.get("seed") != SEED or type(manifest.get("population")) is not int or
                manifest["population"] != POPULATION or manifest.get("tenant") != TENANT or
                manifest.get("partitions") != PARTITIONS or
                manifest.get("window_seconds") != WINDOW_SECONDS or
                not isinstance(manifest.get("records"), list) or
                len(manifest["records"]) != POPULATION or
                not _RUN.fullmatch(manifest.get("run", ""))):
            raise ValueError("invalid C1 manifest header or population")
        ids = set()
        total = 0
        semantic = []
        for index, row in enumerate(manifest["records"]):
            if (row.get("index") != index or not _EVENT.fullmatch(row.get("event_id", "")) or
                    row["event_id"] != f"m2a2:c1:{manifest['run']}:{index:04d}" or
                    row.get("tenant") != TENANT or row.get("partition") != 0):
                raise ValueError("invalid C1 identity or partition mapping")
            if row["event_id"] in ids:
                raise ValueError("duplicate C1 identity")
            ids.add(row["event_id"])
            body = row.get("body")
            if not isinstance(body, str):
                raise ValueError("invalid C1 serialized body")
            raw = body.encode("utf-8")
            if (len(raw) != row.get("bytes") or len(raw) > MAX_RECORD_BYTES or
                    hashlib.sha256(raw).hexdigest() != row.get("payload_sha256")):
                raise ValueError("C1 serialized payload length or digest mismatch")
            event = json.loads(raw)
            if (event.get("event_id") != row["event_id"] or
                    semantic_hash(event, TENANT) != row.get("semantic_hash")):
                raise ValueError("C1 semantic identity mismatch")
            expected_offset = int(scheduled_offset("steady", index) * 1e9)
            if row.get("scheduled_offset_ns") != expected_offset:
                raise ValueError("invalid C1 manifest schedule")
            total += len(raw)
            semantic.append((row["event_id"], row["semantic_hash"], row["payload_sha256"],
                             row["tenant"], row["partition"], row["bytes"]))
        if total > MAX_TOTAL_BYTES:
            raise ValueError("C1 manifest source bytes exceed limit")
        if arm is not None and arm not in ("steady", "burst"):
            raise ValueError("invalid C1 schedule arm")
        return tuple(semantic)
    except (KeyError, TypeError, AttributeError, json.JSONDecodeError) as exc:
        raise ValueError("malformed C1 manifest") from exc


def validate_matched(steady, burst):
    if validate_manifest(steady, arm="steady") != validate_manifest(burst, arm="burst"):
        raise ValueError("C1 arms do not have matched semantic populations")
    if steady["run"] != burst["run"] or steady["timestamp"] != burst["timestamp"]:
        raise ValueError("C1 arms do not share run identity and event timestamp")
    return True


def classify_response(result):
    """Normalize injected sender result without treating ambiguity as ACK."""
    if not isinstance(result, dict):
        return "ambiguous"
    code = result.get("status")
    body = result.get("body")
    if code is None or body is None:
        return "ambiguous"
    if code in (202, 207):
        try:
            payload = json.loads(body)
            accepted = payload.get("accepted")
            errors = payload.get("errors", [])
            if type(accepted) is not int or accepted not in (0, 1) or not isinstance(errors, list):
                return "ambiguous"
            if accepted == 1 and not errors:
                return "acknowledged"
            if accepted == 0 and len(errors) == 1 and errors[0].get("index") == 0:
                return "retryable" if errors[0].get("retryable") is True else "rejected"
        except (ValueError, TypeError, AttributeError):
            pass
        return "ambiguous"
    return "retryable" if code in (429, 503) else "ambiguous"


def schedule(arm):
    if arm not in ("steady", "burst"):
        raise ValueError("invalid C1 schedule arm")
    times = [scheduled_offset(arm, i) for i in range(POPULATION)]
    if len(times) != POPULATION or any(a > b for a, b in zip(times, times[1:])):
        raise ValueError("invalid C1 schedule arithmetic")
    if times[-1] >= WINDOW_SECONDS:
        raise ValueError("C1 schedule exceeds observation window")
    return times


def run_schedule(manifest, arm, sender, *, clock=time.monotonic, sleep=time.sleep):
    """Offer records at registered offsets. Clock is relative monotonic seconds."""
    validate_manifest(manifest, arm=arm)
    offsets = schedule(arm)
    start = clock()
    receipts = []
    def failed(category, message, *, missed=None, in_flight=None):
        attempted = len(receipts) + int(in_flight is not None)
        partial_receipts = [dict(r, lateness_seconds=r["offered_monotonic"] -
                                 r["scheduled_monotonic"]) for r in receipts]
        report = {"version": 1, "status": "PARTIAL_FAILURE", "arm": arm,
                  "start_monotonic": start, "window_seconds": WINDOW_SECONDS,
                  "registered_count": POPULATION, "attempted_offers": attempted,
                  "completed_requests": len(receipts), "receipts": partial_receipts,
                  "last_completed_receipt": partial_receipts[-1] if receipts else None,
                  "first_missed_deadline": missed, "in_flight": [in_flight] if in_flight else [],
                  "unfinished_registered_count": POPULATION - len(receipts),
                  "unfinished_event_ids": [row["event_id"] for row in manifest["records"][len(receipts):]],
                  "sender_error_category": category,
                  "acknowledgement_classification_known": sum(
                      r["acknowledgement"] != "ambiguous" for r in receipts)}
        raise ScheduleFailure(message, report)
    for row, offset in zip(manifest["records"], offsets):
        deadline = start + offset
        delay = deadline - clock()
        if delay > 0:
            sleep(delay)
        actual = clock()
        # A sender that falls materially behind cannot silently turn the
        # registered rate/window into an unregistered workload. Preserve the
        # actual timestamp in receipts and fail the fixture on >250 ms drift.
        lateness = actual - deadline
        if lateness > 0.250:
            failed("deadline_late", "C1 sender exceeded the 250 ms registered-schedule lateness bound",
                   missed={"event_id": row["event_id"], "scheduled_monotonic": deadline,
                           "actual_monotonic": actual, "lateness_seconds": lateness})
        try:
            result = sender(row)
        except Exception as exc:
            failed("sender_exception_" + type(exc).__name__, "C1 sender raised before response classification",
                   in_flight={"event_id": row["event_id"], "scheduled_monotonic": deadline,
                              "offered_monotonic": actual, "lateness_seconds": lateness,
                              "acknowledgement": "ambiguous"})
        completed = clock()
        response_body = result.get("body") if isinstance(result, dict) else None
        if isinstance(response_body, str):
            response_raw = response_body.encode("utf-8")
        elif isinstance(response_body, bytes):
            response_raw = response_body
        else:
            response_raw = None
        # Individual HTTP response bodies are bounded by the production adapter.
        # Keep the exact bounded body with each disposition so later reconciliation
        # can inspect what the producer acknowledged, without retaining headers or
        # credentials.
        response_complete = response_raw is not None and len(response_raw) <= 4096
        retained_response = response_raw[:4096] if response_raw is not None else b""
        receipts.append({"event_id": row["event_id"], "scheduled_offset_seconds": offset,
                         "scheduled_monotonic": deadline, "offered_monotonic": actual,
                         "completed_monotonic": completed,
                         "acknowledgement": classify_response(result),
                         "http_status": result.get("status") if isinstance(result, dict) else None,
                         "response_bytes_observed": len(response_raw) if response_raw is not None else None,
                         "response_sha256": hashlib.sha256(response_raw).hexdigest() if response_raw is not None else None,
                         "response_complete": response_complete,
                         "response_body_base64": base64.b64encode(retained_response).decode("ascii")
                         if response_raw is not None else None,
                         "sender_error": (result.get("error_type")[:80]
                                          if isinstance(result, dict) and isinstance(result.get("error_type"), str)
                                          else None)})
    return {"version": 1, "arm": arm, "start_monotonic": start,
            "window_seconds": WINDOW_SECONDS, "receipts": receipts}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run")
    parser.add_argument("timestamp", type=int)
    parser.add_argument("output", type=Path)
    parser.add_argument("--arm", choices=("steady", "burst"), action="append")
    args = parser.parse_args()
    base = generate(args.run, args.timestamp)
    arms = args.arm or ["steady", "burst"]
    out = {"version": VERSION, "manifest": base,
           "schedules": {arm: schedule(arm) for arm in arms}}
    args.output.write_text(json.dumps(out, sort_keys=True, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
