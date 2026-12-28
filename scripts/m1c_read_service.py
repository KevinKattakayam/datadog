#!/usr/bin/env python3
"""Opt-in, loopback-only M1C as-of and controlled-boundary read interface.

The service owns the C4 internal reader credential. Callers authenticate with
tenant tokens and never receive raw attempts, staging data or internal scope
identifiers. Strict current is available only under the C5 task quiet point.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

from m1c_broker_capture import BrokerQuietGuard
from m1c_publication import Client, PublicationError, markers, parse_json, read_revision, scope_id, stored_rebuild
from m1c_snapshot_export import CaptureError, DockerScanner, capture, verify as verify_snapshot, sha


MAX_REQUEST = 4096
MAX_RESPONSE = 262_144
MAX_ROWS = 1000
TOKEN = re.compile(r"[A-Za-z0-9_-]{24,128}\Z")
PRINCIPAL = re.compile(r"tenant_[a-z][a-z0-9_]{0,31}_ro\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")
TEXT = re.compile(r"[^\x00-\x1f\x7f]{1,128}\Z")


class ReadError(ValueError):
    def __init__(self, code: str, status: int):
        self.code, self.status = code, status
        super().__init__(code)


def private_file(path: Path) -> bytes:
    mode = path.stat()
    if (path.is_symlink() or not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.geteuid()
            or stat.S_IMODE(mode.st_mode) != 0o600):
        raise ReadError("CONFIG_UNAVAILABLE", 503)
    data = path.read_bytes()
    if len(data) > 16_384:
        raise ReadError("CONFIG_UNAVAILABLE", 503)
    return data


def credentials(path: Path) -> list[dict]:
    try:
        data = parse_json(private_file(path))
    except (PublicationError, OSError, ValueError) as exc:
        raise ReadError("CONFIG_UNAVAILABLE", 503) from exc
    if not isinstance(data, dict) or set(data) != {"version", "principals"} or data["version"] != 1:
        raise ReadError("CONFIG_UNAVAILABLE", 503)
    entries = data["principals"]
    if not isinstance(entries, list) or not 1 <= len(entries) <= 64:
        raise ReadError("CONFIG_UNAVAILABLE", 503)
    hashes, names = set(), set()
    for entry in entries:
        if (not isinstance(entry, dict) or set(entry) != {"principal", "tenant_id", "token_sha256", "password_path"}
                or not isinstance(entry["principal"], str) or not PRINCIPAL.fullmatch(entry["principal"])
                or not isinstance(entry["tenant_id"], str) or not TEXT.fullmatch(entry["tenant_id"])
                or not isinstance(entry["token_sha256"], str) or not SHA.fullmatch(entry["token_sha256"])
                or not isinstance(entry["password_path"], str)
                or not entry["password_path"].startswith("/task/m1c/")
                or not entry["password_path"].endswith(".password")
                or entry["token_sha256"] in hashes or entry["principal"] in names):
            raise ReadError("CONFIG_UNAVAILABLE", 503)
        hashes.add(entry["token_sha256"])
        names.add(entry["principal"])
    return entries


def authenticate(header: str | None, entries: list[dict], container: str) -> tuple[str, str]:
    if not isinstance(header, str) or not header.startswith("Bearer ") or not TOKEN.fullmatch(header[7:]):
        raise ReadError("UNAUTHORIZED", 401)
    digest = hashlib.sha256(header[7:].encode()).hexdigest()
    chosen = None
    for entry in entries:
        if hmac.compare_digest(digest, entry["token_sha256"]):
            chosen = entry
    if chosen is None:
        raise ReadError("UNAUTHORIZED", 401)
    try:
        actual = Client(container, chosen["principal"], chosen["password_path"]).query(
            "SELECT currentUser() FORMAT TabSeparatedRaw").decode().strip()
    except (PublicationError, UnicodeError) as exc:
        raise ReadError("AUTH_UNAVAILABLE", 503) from exc
    if actual != chosen["principal"]:
        raise ReadError("AUTH_UNAVAILABLE", 503)
    return chosen["principal"], chosen["tenant_id"]


def request_fields(raw: object) -> dict:
    if not isinstance(raw, dict) or set(raw) != {"mode", "revision", "start_ms", "end_ms", "window_kind",
                                                "metric", "unit", "host", "dimension_tags", "tag_values"}:
        raise ReadError("INVALID_REQUEST", 400)
    mode = raw["mode"]
    if mode not in ("historical", "latest_as_of", "current"):
        raise ReadError("INVALID_REQUEST", 400)
    revision = raw["revision"]
    if (mode == "historical" and (type(revision) is not int or not 1 <= revision <= 1_000_000)
            or mode != "historical" and revision is not None):
        raise ReadError("INVALID_REQUEST", 400)
    start, end = raw["start_ms"], raw["end_ms"]
    if (type(start) is not int or type(end) is not int or not -(1 << 63) <= start < end < (1 << 63)
            or end - start > 31 * 86_400_000):
        raise ReadError("INVALID_REQUEST", 400)
    if raw["window_kind"] not in ("hour", "day"):
        raise ReadError("INVALID_REQUEST", 400)
    for key in ("metric", "unit", "host"):
        if raw[key] is not None and (not isinstance(raw[key], str) or not TEXT.fullmatch(raw[key])):
            raise ReadError("INVALID_REQUEST", 400)
    dimensions, values = raw["dimension_tags"], raw["tag_values"]
    if (not isinstance(dimensions, list) or len(dimensions) > 8
            or any(not isinstance(x, str) or not TEXT.fullmatch(x) for x in dimensions)
            or dimensions != sorted(set(dimensions)) or not isinstance(values, dict)
            or len(values) > 8 or not set(values) <= set(dimensions)
            or any(value is not None and (not isinstance(value, str) or len(value.encode()) > 128)
                   for value in values.values())):
        raise ReadError("INVALID_REQUEST", 400)
    return raw


def choose_publication(reader: Client, tenant: str, query: dict) -> tuple[str, dict]:
    found = {}
    for marker in markers(reader):
        body = parse_json(marker["record_json"].encode())
        scope = body["scope"]
        if (isinstance(scope, dict) and set(scope) == {"tenant_scope", "window", "dimensions"}
                and tenant in scope["tenant_scope"]
                and scope["window"] == {"start_ms": query["start_ms"], "end_ms": query["end_ms"]}
                and scope["dimensions"] == query["dimension_tags"]):
            found[marker["scope_id"]] = marker
    if len(found) != 1:
        raise ReadError("NOT_FOUND", 404)
    return next(iter(found.items()))


def filter_rows(rows: list[dict], query: dict) -> list[dict]:
    result = []
    for row in rows:
        if row["window"] != query["window_kind"]:
            continue
        if any(query[field] is not None and row[key] != query[field]
               for field, key in (("metric", "name"), ("unit", "unit"), ("host", "host"))):
            continue
        tags = dict(row["tag_dimensions"])
        if any(tags.get(key, object()) != value for key, value in query["tag_values"].items()):
            continue
        result.append(row)
        if len(result) > MAX_ROWS:
            raise ReadError("RESPONSE_LIMIT", 413)
    return result


class ReadService:
    def __init__(self, container: str, auth_file: Path, task: Path | None = None,
                 topicid: Path | None = None, groupoffset: Path | None = None,
                 topic: str | None = None, group: str | None = None):
        self.container, self.auth_file, self.task = container, auth_file, task
        self.topicid, self.groupoffset, self.topic, self.group = topicid, groupoffset, topic, group

    def _fresh(self, envelope: dict, pinned: dict) -> dict:
        if not all((self.task, self.topicid, self.groupoffset, self.topic, self.group)):
            raise ReadError("CURRENT_UNAVAILABLE", 503)
        if not isinstance(envelope.get("broker_frontiers"), list) or not envelope["broker_frontiers"]:
            raise ReadError("CURRENT_UNAVAILABLE", 503)
        original = self.task / "exports" / ("snapshot-" + envelope["snapshot_id"])
        try:
            sealed = verify_snapshot(original)
            if (sealed["execution"].get("kind") != "broker-quiet-v1"
                    or sha((original / "manifest.json").read_bytes()) != envelope["c2_manifest_sha256"]):
                raise ReadError("CURRENT_UNAVAILABLE", 503)
            registration = (self.task / "host-process-registered.tsv").read_text()
            statuses = [Path(line.split("\t")[1]) for line in registration.splitlines()
                        if len(line.split("\t")) == 2
                        and Path(line.split("\t")[1]).name.startswith("processor-")]
            guard = BrokerQuietGuard(self.task, self.container, self.task.name + "-kafka",
                                     self.topic, self.group, self.topicid, self.groupoffset, statuses)
            scanner = DockerScanner(self.container, "/task/m1c/admin.password",
                                    sealed["semantic"]["tenant_scope"], 10_000, user="m1c")
            with tempfile.TemporaryDirectory(prefix="read-check-", dir=self.task) as scratch:
                observed = capture(scanner, guard, Path(scratch),
                                   sealed["semantic"]["tenant_scope"],
                                   (sealed["semantic"]["window"]["start_ms"],
                                    sealed["semantic"]["window"]["end_ms"]),
                                   source_revision=sealed["semantic"]["source_revision"])
                candidate = verify_snapshot(observed)
                if candidate["snapshot_id"] != pinned["snapshot_id"]:
                    raise ReadError("STALE_REVISION", 409)
                if guard.frontiers() != candidate["semantic"]["broker_frontiers"]:
                    raise ReadError("STALE_REVISION", 409)
        except ReadError:
            raise
        except (CaptureError, PublicationError, OSError, ValueError, KeyError, TypeError) as exc:
            raise ReadError("CURRENT_UNAVAILABLE", 503) from exc
        return {"state": "verified_at_observation",
                "observed_at_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds")}

    def query(self, raw: object, bearer: str | None) -> dict:
        query = request_fields(raw)
        _, tenant = authenticate(bearer, credentials(self.auth_file), self.container)
        try:
            reader = Client(self.container, "m1c_internal_reader", "/task/m1c/reader.password")
            scope, latest = choose_publication(reader, tenant, query)
            revision = query["revision"] if query["mode"] == "historical" else latest["revision"]
            selected = latest
            if query["mode"] == "historical":
                selected = next((row for row in markers(reader, scope)
                                 if row["revision"] == revision), None)
                if selected is None:
                    raise ReadError("NOT_FOUND", 404)
            pinned = read_revision(reader, scope, revision, tenant)
            if (pinned["scope_id"] != scope or pinned["revision"] != revision
                    or pinned["rebuild_id"] != selected["rebuild_id"]):
                raise ReadError("INTEGRITY_FAILURE", 500)
            stored = stored_rebuild(reader, pinned["rebuild_id"])
            if (stored is None or scope_id(stored["envelope"]) != scope
                    or stored["envelope"]["rebuild_id"] != pinned["rebuild_id"]
                    or stored["envelope"]["snapshot_id"] != pinned["snapshot_id"]
                    or tenant not in stored["envelope"]["tenant_scope"]):
                raise ReadError("INTEGRITY_FAILURE", 500)
            freshness = {"state": "not_checked"}
            if query["mode"] == "current":
                freshness = self._fresh(stored["envelope"], pinned)
                final = [row for row in markers(reader, scope) if row["scope_id"] == scope]
                if not final or final[-1]["publication_id"] != latest["publication_id"]:
                    raise ReadError("REVISION_CHANGED", 409)
            rows = filter_rows(pinned["rows"], query)
            response = {"version": 1, "mode": query["mode"], "revision": pinned["revision"],
                        "as_of": True, "freshness": freshness,
                        "window": {"start_ms": query["start_ms"], "end_ms": query["end_ms"]},
                        "window_kind": query["window_kind"], "rows": rows}
            if len(json.dumps(response, separators=(",", ":")).encode()) > MAX_RESPONSE:
                raise ReadError("RESPONSE_LIMIT", 413)
            return response
        except ReadError:
            raise
        except (PublicationError, CaptureError, OSError, ValueError, KeyError, TypeError) as exc:
            raise ReadError("INTEGRITY_FAILURE", 500) from exc


def serve(service: ReadService, port: int) -> None:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            return  # Never log bearer credentials or request content.

        def send(self, status, payload):
            body = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/health":
                self.send(200, {"status": "ready"})
            else:
                self.send(404, {"error": {"code": "NOT_FOUND"}})

        def do_POST(self):
            if self.path != "/v1/rollups/query":
                self.send(404, {"error": {"code": "NOT_FOUND"}})
                return
            try:
                length = int(self.headers.get("Content-Length", "-1"))
                if not 0 <= length <= MAX_REQUEST:
                    raise ReadError("INVALID_REQUEST", 400)
                body = self.rfile.read(length)
                if len(body) != length:
                    raise ReadError("INVALID_REQUEST", 400)
                request = parse_json(body)
                self.send(200, service.query(request, self.headers.get("Authorization")))
            except ReadError as exc:
                self.send(exc.status, {"error": {"code": exc.code}})
            except (PublicationError, UnicodeError, ValueError):
                self.send(400, {"error": {"code": "INVALID_REQUEST"}})
            except Exception:
                self.send(500, {"error": {"code": "INTEGRITY_FAILURE"}})

    server = HTTPServer(("127.0.0.1", port), Handler)
    server.timeout = 30
    server.serve_forever(poll_interval=0.2)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container", required=True)
    parser.add_argument("--auth-file", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--task-dir", type=Path)
    parser.add_argument("--topicid", type=Path)
    parser.add_argument("--groupoffset", type=Path)
    parser.add_argument("--topic")
    parser.add_argument("--group")
    args = parser.parse_args()
    if os.environ.get("M1C_AUTHORITATIVE_READ_ENABLED") != "true":
        print("M1C_READ_DISABLED", file=sys.stderr)
        return 2
    if not 1024 <= args.port <= 65535:
        print("M1C_READ_CONFIGURATION_REJECTED", file=sys.stderr)
        return 2
    try:
        credentials(args.auth_file)
        reader = Client(args.container, "m1c_internal_reader", "/task/m1c/reader.password")
        if reader.query("SELECT currentUser() FORMAT TabSeparatedRaw").decode().strip() != "m1c_internal_reader":
            raise ReadError("CONFIG_UNAVAILABLE", 503)
        if args.task_dir is not None and args.task_dir.name != args.container.removesuffix("-ch"):
            raise ReadError("CONFIG_UNAVAILABLE", 503)
        serve(ReadService(args.container, args.auth_file, args.task_dir, args.topicid,
                          args.groupoffset, args.topic, args.group), args.port)
        return 0
    except (ReadError, PublicationError, OSError, ValueError) as exc:
        print("M1C_READ_CONFIGURATION_REJECTED: " + type(exc).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
