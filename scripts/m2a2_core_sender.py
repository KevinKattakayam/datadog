#!/usr/bin/env python3
"""Execute one sequential C2a–C4 HTTP offer schedule with bounded receipts."""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

from m2a2_c1_schedule import classify_response
from m2a2_core_manifest import validate

MAX_RESPONSE_BYTES = 4096


class SenderError(ValueError):
    pass


class HttpTransport:
    def __init__(self, endpoint: str, authorization_file: Path, timeout_seconds: float,
                 *, deadline_monotonic: float | None = None, clock=time.monotonic):
        if endpoint != "http://127.0.0.1:18080/ingest":
            raise SenderError("core sender endpoint is not the registered loopback ingestor")
        if authorization_file.is_symlink() or not authorization_file.is_file():
            raise SenderError("missing or linked task authorization file")
        stat = authorization_file.stat(follow_symlinks=False)
        if stat.st_uid != os.getuid() or stat.st_mode & 0o077 or not 16 <= stat.st_size <= 4096:
            raise SenderError("unsafe task authorization file ownership or mode")
        value = authorization_file.read_text().strip()
        if not value.startswith("Authorization: Bearer ") or "\n" in value or "\r" in value:
            raise SenderError("malformed task authorization file")
        self.header = value.split(":", 1)[1].strip()
        self.endpoint = endpoint
        self.timeout_seconds = timeout_seconds
        self.deadline_monotonic = deadline_monotonic
        self.clock = clock
        self.opener = build_opener(ProxyHandler({}))

    def __call__(self, row):
        request = Request(self.endpoint, data=row["body"].encode(),
                          headers={"Authorization": self.header,
                                   "Content-Type": "application/json"}, method="POST")
        timeout = self.timeout_seconds
        if self.deadline_monotonic is not None:
            remaining = self.deadline_monotonic - self.clock()
            if remaining <= 0:
                return {"status": None, "body": None, "response_complete": False,
                        "error_type": "TaskDeadlineExceeded"}
            timeout = min(timeout, remaining)
        try:
            response = self.opener.open(request, timeout=timeout)
            with response:
                body = response.read(MAX_RESPONSE_BYTES + 1)
                return {"status": response.status, "body": body[:MAX_RESPONSE_BYTES],
                        "response_complete": len(body) <= MAX_RESPONSE_BYTES}
        except HTTPError as error:
            body = error.read(MAX_RESPONSE_BYTES + 1)
            return {"status": error.code, "body": body[:MAX_RESPONSE_BYTES],
                    "response_complete": len(body) <= MAX_RESPONSE_BYTES}
        except (URLError, TimeoutError, OSError) as error:
            return {"status": None, "body": None, "response_complete": False,
                    "error_type": type(error).__name__}


def execute(manifest: dict, registration_path: Path, transport, *, clock=time.monotonic,
            sleep=time.sleep, progress_callback=None) -> dict:
    validate(manifest, registration_path)
    population = manifest["population"]
    start = clock()
    mono_before_ns = time.monotonic_ns()
    wall_anchor_ns = time.time_ns()
    mono_after_ns = time.monotonic_ns()
    mono_anchor_ns = (mono_before_ns + mono_after_ns) // 2
    uncertainty_ns = (mono_after_ns - mono_before_ns + 1) // 2
    receipts = []
    first_missed = None
    tolerance = manifest["schedule_lateness_ms"] / 1000
    for record in manifest["records"]:
        scheduled = start + record["scheduled_offset_ns"] / 1e9
        remaining = scheduled - clock()
        if remaining > 0:
            sleep(remaining)
        offered = clock()
        lateness = offered - scheduled
        if lateness > tolerance:
            first_missed = {"event_id": record["event_id"],
                            "scheduled_monotonic": scheduled,
                            "offered_monotonic": offered,
                            "lateness_seconds": lateness}
            break
        request_started = clock()
        try:
            response = transport(record)
            status = response.get("status") if isinstance(response, dict) else None
            body = response.get("body") if isinstance(response, dict) else None
            complete = response.get("response_complete", True) if isinstance(response, dict) else False
            disposition = classify_response({"status": status, "body": body}) if complete else "ambiguous"
            if not isinstance(body, bytes):
                body = None
        except Exception as error:
            response = {"error_type": type(error).__name__}
            status, body, complete, disposition = None, None, False, "ambiguous"
        completed = clock()
        encoded_body = body or b""
        receipts.append({"index": record["index"], "event_id": record["event_id"],
                         "tenant": record["tenant"], "partition": record["partition"],
                         "payload_sha256": record["payload_sha256"],
                         "scheduled_monotonic": scheduled, "offered_monotonic": offered,
                         "request_started_monotonic": request_started,
                         "completed_monotonic": completed, "lateness_seconds": lateness,
                         "request_duration_seconds": completed - request_started,
                         "http_status": status, "acknowledgement": disposition,
                         "response_bytes_observed": len(encoded_body) if body is not None else None,
                         "response_sha256": hashlib.sha256(encoded_body).hexdigest() if body is not None else None,
                         "response_body_base64": base64.b64encode(encoded_body).decode() if body is not None else None,
                         "response_complete": bool(complete),
                         "transport_error_type": response.get("error_type") if isinstance(response, dict) else None})
        if progress_callback is not None:
            progress_callback(receipts[-1])
    acknowledged = sum(row["acknowledgement"] == "acknowledged" for row in receipts)
    complete = len(receipts) == population and first_missed is None
    return {"version": 1, "protocol_revision": manifest["protocol_revision"],
            "registration_sha256": manifest["registration_sha256"],
            "manifest_sha256": hashlib.sha256((json.dumps(manifest, sort_keys=True,
                separators=(",", ":")) + "\n").encode()).hexdigest(),
            "scenario": manifest["scenario"], "condition": manifest["condition"],
            "run": manifest["run"], "status": "SCHEDULE_COMPLETE" if complete else "SCHEDULE_INCOMPLETE",
            "registered_count": population, "attempted_offers": len(receipts),
            "acknowledged_offers": acknowledged,
            "completed_requests": len(receipts), "unfinished_event_ids":
                [row["event_id"] for row in manifest["records"][len(receipts):]],
            "first_missed_deadline": first_missed,
            "clock_anchor": {"wall_unix_ns": wall_anchor_ns, "monotonic_ns": mono_anchor_ns,
                             "uncertainty_ns": uncertainty_ns},
            "schedule_start_monotonic": start,
            "schedule_start_unix_ns": wall_anchor_ns + (round(start * 1e9) - mono_anchor_ns),
            "receipts": receipts}


def retain(report: dict, path: Path, cap: int):
    raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(raw) > cap:
        raise SenderError("sender receipt evidence exceeds the approved cap")
    parent = path.parent
    if parent.is_symlink() or not parent.is_dir():
        raise SenderError("sender evidence parent is missing or linked")
    parent_stat = parent.stat(follow_symlinks=False)
    if parent_stat.st_uid != os.getuid() or parent_stat.st_mode & 0o077:
        raise SenderError("sender evidence directory is not private task-owned storage")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--registration", required=True, type=Path)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--task-root", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    manifest = json.loads(args.manifest.read_bytes())
    validate(manifest, args.registration)
    registration = json.loads(args.registration.read_bytes())
    if (not re.fullmatch(r"m2a2-core-(?:c2a|c2b|c3|c4)-ci\.[A-Za-z0-9]{6}", args.task_id) or
            args.task_id.split("-")[2] != manifest["scenario"] or
            args.task_root != Path("/tmp") / args.task_id or args.task_root.is_symlink() or
            not args.task_root.is_dir()):
        parser.error("task identity, manifest scenario and task root disagree")
    task_marker = args.task_root / "task-id.txt"
    if (task_marker.is_symlink() or not task_marker.is_file() or
            task_marker.stat(follow_symlinks=False).st_uid != os.getuid() or
            task_marker.stat(follow_symlinks=False).st_mode & 0o077 or
            task_marker.read_text().strip() != args.task_id):
        parser.error("task-owned identity marker is missing or unsafe")
    transport = HttpTransport("http://127.0.0.1:18080/ingest",
                              args.task_root / "api.header", registration["request_timeout_ms"] / 1000)
    report = execute(manifest, args.registration, transport)
    report["task_id"] = args.task_id
    retain(report, args.output, registration["evidence_cap_bytes"])
    print(json.dumps({"status": report["status"], "attempted": report["attempted_offers"],
                      "acknowledged": report["acknowledged_offers"],
                      "registration_sha256": manifest["registration_sha256"]}, sort_keys=True))
    return 0 if report["status"] == "SCHEDULE_COMPLETE" else 1


if __name__ == "__main__":
    raise SystemExit(main())
