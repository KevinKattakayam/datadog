#!/usr/bin/env python3
"""Bounded, task-owned ClickHouse attempt-ledger snapshot capture.

C2 uses an isolated networkless writer guard. C5 supplies a separate broker
quiet-point guard; both retain the accepted version-one snapshot encoding.
The C1 reference oracle is not imported here.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import struct
import sys
import tempfile
import uuid


MAX_ROWS = 10_000
MAX_BYTES = 8_000_000
# The largest registered C2a record carries 20 tags of 256 bytes. The
# canonical scan repeats them in tags and the escaped original payload.
# 1,024 rows at up to 12,190 bytes in the registered shape need 12,482,560
# bytes. Round up to the next MiB, retaining the 1 MiB sealed chunk limit.
CORE_C2_SCAN_BYTES = 12 * 1024 * 1024
CORE_C2_TASK = re.compile(r"m2a2-core-c2[ab]-ci\.[A-Za-z0-9]{6}\Z")
MAX_LINE = 262_144
MAX_CHUNK = 1_048_576
FIELDS = frozenset((
    "attempt_row_id tenant_id logical_key identity_kind event_id semantic_fingerprint "
    "payload_hash schema_version source_topic source_generation generation_known "
    "source_partition source_offset event_ts_ms ingestion_ts_ms name value unit host "
    "tags payload_json written_at_ms"
).split())
SOURCE_KEYS = ("tenant_id", "source_topic", "source_generation", "generation_known",
               "source_partition", "source_offset")
SELECT_COLUMNS = (
    "tenant_id,logical_key,identity_kind,event_id,semantic_fingerprint,payload_hash,"
    "schema_version,source_topic,source_generation,generation_known,source_partition,"
    "source_offset,event_ts_ms,ingestion_ts_ms,name,value,unit,host,tags,payload_json,"
    "toString(attempt_row_id) AS attempt_row_id,"
    "toUnixTimestamp64Milli(written_at) AS written_at_ms"
)
TASK = re.compile(r"m1c-snapshot-ci\.[A-Za-z0-9]{6}\Z")
ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}\Z")


class CaptureError(ValueError):
    pass


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def snapshot_digest(semantic: dict) -> str:
    fields = ("format_version", "input_schema_version", "hash_domain",
              "canonicalizer_version", "source_revision", "tenant_scope", "window",
              "broker_frontiers", "durable_partitions", "physical_attempt_count", "physical_scan_bytes",
              "physical_scan_sha256", "chunks", "sources",
              "canonical", "conflicts")
    if set(semantic) != set(fields):
        raise CaptureError("unknown or missing semantic manifest field")
    digest = hashlib.sha256(b"m1c.snapshot.v1\0")
    for key in fields:
        body = canonical(semantic[key])
        digest.update(len(body).to_bytes(8, "big"))
        digest.update(body)
    return digest.hexdigest()


def no_duplicates(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise CaptureError(f"duplicate JSON field: {key}")
        result[key] = value
    return result


def int_field(value, name, low=0, high=(1 << 63) - 1):
    if type(value) is str and re.fullmatch(r"-?[0-9]+", value):
        value = int(value)
    if type(value) is not int or not low <= value <= high:
        raise CaptureError(f"{name}: invalid integer")
    return value


def normalize_row(raw: object) -> dict:
    if not isinstance(raw, dict) or set(raw) != FIELDS:
        raise CaptureError("ledger row: missing or unexpected fields")
    row = dict(raw)
    try:
        ident = uuid.UUID(row["attempt_row_id"])
    except (ValueError, TypeError, AttributeError) as exc:
        raise CaptureError("ledger row: invalid attempt UUID") from exc
    if str(ident) != row["attempt_row_id"]:
        raise CaptureError("ledger row: noncanonical attempt UUID")
    for name in ("tenant_id", "logical_key", "identity_kind", "event_id",
                 "semantic_fingerprint", "payload_hash", "source_topic",
                 "source_generation", "name", "unit", "host", "payload_json"):
        if not isinstance(row[name], str):
            raise CaptureError(f"{name}: not a string")
        row[name].encode("utf-8")
    if not row["tenant_id"] or not row["source_topic"] or not row["name"] or not row["host"]:
        raise CaptureError("ledger row: empty required identity")
    for name, low, high in (("schema_version", 1, 2), ("generation_known", 0, 1),
                            ("source_partition", 0, (1 << 31) - 1),
                            ("source_offset", 0, (1 << 63) - 1),
                            ("event_ts_ms", -(1 << 63), (1 << 63) - 1),
                            ("ingestion_ts_ms", 0, (1 << 63) - 1),
                            ("written_at_ms", 0, (1 << 63) - 1)):
        row[name] = int_field(row[name], name, low, high)
    if row["event_ts_ms"] % 1000:
        raise CaptureError("event timestamp has unsupported subsecond precision")
    if row["generation_known"] != 1 or not row["source_generation"]:
        raise CaptureError("unknown topic generation")
    if row["identity_kind"] == "client":
        if not ID.fullmatch(row["event_id"]) or row["logical_key"] != "client:" + row["event_id"]:
            raise CaptureError("client logical identity mismatch")
    elif row["identity_kind"] == "source":
        topic, generation = row["source_topic"], row["source_generation"]
        expected = (f"source:{len(topic.encode())}:{topic}:{len(generation.encode())}:"
                    f"{generation}:{row['source_partition']}:{row['source_offset']}")
        if row["logical_key"] != expected:
            raise CaptureError("source logical identity mismatch")
    else:
        raise CaptureError("unknown identity kind")
    if type(row["value"]) not in (int, float):
        raise CaptureError("metric value is not numeric")
    try:
        row["value"] = float(row["value"])
    except (OverflowError, ValueError) as exc:
        raise CaptureError("metric value outside binary64") from exc
    if not math.isfinite(row["value"]):
        raise CaptureError("nonfinite metric value")
    if not isinstance(row["tags"], dict) or len(row["tags"]) > 64 or any(
            not isinstance(k, str) or not isinstance(v, str) for k, v in row["tags"].items()):
        raise CaptureError("invalid tags map")
    try:
        payload = json.loads(row["payload_json"], object_pairs_hook=no_duplicates,
                             parse_constant=lambda _: (_ for _ in ()).throw(CaptureError("nonfinite payload number")))
    except json.JSONDecodeError as exc:
        raise CaptureError("malformed original Kafka payload") from exc
    if not isinstance(payload, dict):
        raise CaptureError("original Kafka payload is not an object")
    if row["payload_hash"]:
        if (row["schema_version"] != 2 or
                not re.fullmatch(r"sha256:scalar-v2:[0-9a-f]{64}", row["payload_hash"])):
            raise CaptureError("unsupported scalar hash domain")
        def field(value):
            encoded = value.encode("utf-8")
            return struct.pack(">I", len(encoded)) + encoded
        parts = [b"dop.scalar.v2\0"]
        parts.extend(field(row[key]) for key in ("tenant_id", "name", "host", "unit"))
        parts.append(struct.pack(">q", row["event_ts_ms"] // 1000))
        parts.append(struct.pack(">d", 0.0 if row["value"] == 0 else row["value"]))
        parts.append(struct.pack(">I", len(row["tags"])))
        for key in sorted(row["tags"], key=lambda item: item.encode("utf-8")):
            parts.extend((field(key), field(row["tags"][key])))
        if row["payload_hash"] != "sha256:scalar-v2:" + sha(b"".join(parts)):
            raise CaptureError("trusted scalar fields disagree with payload hash")
        expected_fingerprint = row["payload_hash"]
    else:
        expected_fingerprint = "legacy-bytes:" + row["payload_json"]
    if row["semantic_fingerprint"] != expected_fingerprint:
        raise CaptureError("semantic fingerprint mismatch")
    return row


def run_checked(command: list[str], *, input_bytes: bytes | None = None) -> bytes:
    result = subprocess.run(command, input=input_bytes, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=45)
    if result.returncode:
        raise CaptureError(f"task command failed ({result.returncode}): "
                           f"{result.stderr.decode(errors='replace')[:300]}")
    return result.stdout


class IsolatedDockerGuard:
    """Task lock + inspected networkless container; only valid for isolated C2."""

    def __init__(self, task_dir: Path, container: str):
        self.task_dir = task_dir
        self.task_id = task_dir.name
        self.container = container
        if not TASK.fullmatch(self.task_id) or container != self.task_id + "-ch":
            raise CaptureError("invalid task-owned container identity")
        if task_dir.is_symlink() or not task_dir.is_dir() or task_dir.stat().st_uid != os.getuid():
            raise CaptureError("unowned or linked task directory")

    def verify(self) -> dict:
        info = json.loads(run_checked(["docker", "inspect", self.container]))[0]
        if (info["Name"] != "/" + self.container or not info["State"]["Running"]
                or info["Config"]["Labels"].get("m1c.task") != self.task_id
                or info["HostConfig"]["NetworkMode"] != "none"):
            raise CaptureError("isolated writer boundary not verified")
        if info.get("ExecIDs"):
            raise CaptureError("another container exec is active")
        volume = self.task_id + "-ch-data"
        volume_info = json.loads(run_checked(["docker", "volume", "inspect", volume]))[0]
        if (volume_info.get("Labels") or {}).get("m1c.task") != self.task_id:
            raise CaptureError("unowned ClickHouse storage volume")
        if not any(mount.get("Type") == "volume" and mount.get("Name") == volume
                   and mount.get("Destination") == "/var/lib/clickhouse"
                   for mount in info.get("Mounts", [])):
            raise CaptureError("task storage volume is not the ledger mount")
        return {"kind": "isolated-docker-v1", "container_id": info["Id"],
                "process_id": info["State"]["Pid"],
                "started_at": info["State"]["StartedAt"],
                "network_mode": "none", "task_id": self.task_id}

    @contextmanager
    def hold(self):
        fd = os.open(self.task_dir / "capture.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            first = self.verify()
            yield first
        except BlockingIOError as exc:
            raise CaptureError("another task capture owns the writer guard") from exc
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)


class DockerScanner:
    def __init__(self, container: str, password_path: str, tenants: list[str], max_rows: int,
                 user: str = "m1c"):
        self.container = container
        self.password_path = password_path
        self.max_rows = max_rows
        if user not in ("m1c", "m1b"):
            raise CaptureError("unsupported snapshot reader principal")
        self.user = user
        where = ",".join("unhex('" + tenant.encode().hex() + "')" for tenant in tenants)
        self.predicate = "tenant_id IN (" + where + ")"

    def command(self, query: str) -> list[str]:
        script = ('CLICKHOUSE_PASSWORD="$(cat "$1")"; export CLICKHOUSE_PASSWORD; '
                  'exec clickhouse-client --user "$2" --query "$3"')
        return ["docker", "exec", self.container, "sh", "-c", script,
                "sh", self.password_path, self.user, query]

    def count(self) -> int:
        raw = run_checked(self.command(
            "SELECT count() FROM observability.metric_event_attempts_v2 WHERE "
            + self.predicate + " FORMAT TabSeparatedRaw"))
        if len(raw) > 50:
            raise CaptureError("malformed ledger count")
        return int_field(raw.decode().strip(), "ledger count", 0, (1 << 63) - 1)

    def rows(self):
        sql = ("SELECT " + SELECT_COLUMNS + " FROM observability.metric_event_attempts_v2 WHERE "
               + self.predicate + " ORDER BY tenant_id,logical_key,source_topic,"
               "source_generation,source_partition,source_offset,payload_json,attempt_row_id "
               + f"LIMIT {self.max_rows + 1} FORMAT JSONEachRow")
        with tempfile.TemporaryFile() as error_sink:
            process = subprocess.Popen(["timeout", "60s", *self.command(sql)],
                                       stdout=subprocess.PIPE, stderr=error_sink)
            try:
                assert process.stdout is not None
                while True:
                    line = process.stdout.readline(MAX_LINE + 1)
                    if not line:
                        break
                    if len(line) > MAX_LINE or not line.endswith(b"\n"):
                        raise CaptureError("ledger row exceeds bounded line limit")
                    try:
                        yield normalize_row(json.loads(line, object_pairs_hook=no_duplicates))
                    except (UnicodeError, json.JSONDecodeError) as exc:
                        raise CaptureError("malformed ClickHouse JSONEachRow") from exc
                if process.wait(timeout=5):
                    error_sink.seek(0)
                    diagnostic = error_sink.read(300).decode(errors="replace").strip()
                    raise CaptureError("ClickHouse scan failed or timed out: " + diagnostic)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)


def write_bytes(path: Path, data: bytes) -> dict:
    with path.open("xb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    return {"path": path.name, "bytes": len(data), "sha256": sha(data)}


def sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def scan(scanner, path: Path, max_rows: int, max_bytes: int) -> tuple[list[dict], dict]:
    rows = []
    digest = hashlib.sha256()
    size = 0
    with path.open("xb") as handle:
        for raw in scanner.rows():
            row = normalize_row(raw)
            encoded = canonical(row) + b"\n"
            size += len(encoded)
            if len(rows) >= max_rows or size > max_bytes or len(encoded) > MAX_LINE:
                raise CaptureError("snapshot row or byte budget exceeded")
            handle.write(encoded)
            digest.update(encoded)
            rows.append(row)
        handle.flush()
        os.fsync(handle.fileno())
    return rows, {"count": len(rows), "bytes": size, "sha256": digest.hexdigest()}


def memberships(rows: list[dict], tenants: list[str]) -> tuple[list, list, list]:
    by_id, by_source, by_coordinate = {}, {}, {}
    for row in rows:
        if row["tenant_id"] not in tenants:
            raise CaptureError("ledger row escaped tenant scope")
        physical_id = row["attempt_row_id"]
        if physical_id in by_id:
            raise CaptureError("duplicate physical attempt UUID")
        by_id[physical_id] = row
        source = tuple(row[key] for key in SOURCE_KEYS)
        coordinate = source[1:]
        if coordinate in by_coordinate and by_coordinate[coordinate] != row["tenant_id"]:
            raise CaptureError("one broker coordinate belongs to multiple tenants")
        by_coordinate[coordinate] = row["tenant_id"]
        semantic = {key: value for key, value in row.items()
                    if key not in ("attempt_row_id", "written_at_ms")}
        if source in by_source and by_source[source] != semantic:
            raise CaptureError("incompatible attempts at one broker coordinate")
        by_source[source] = semantic
    source_set = [dict(zip(SOURCE_KEYS, source)) for source in sorted(by_source)]
    groups = {}
    for row in rows:
        groups.setdefault((row["tenant_id"], row["logical_key"]), []).append(row)
    canonical_set, conflict_set = [], []
    for (tenant, logical), candidates in sorted(groups.items()):
        fingerprints = {row["semantic_fingerprint"] for row in candidates}
        if len(fingerprints) > 1:
            conflict_set.append({"tenant_id": tenant, "logical_key": logical,
                                 "variant_count": len(fingerprints)})
            continue
        winner = min(candidates, key=lambda row: (
            row["source_topic"], row["source_generation"], row["source_partition"],
            row["source_offset"], row["payload_json"]))
        canonical_set.append({"tenant_id": tenant, "logical_key": logical,
                              "semantic_fingerprint": winner["semantic_fingerprint"],
                              "attempt_row_id": winner["attempt_row_id"]})
    return source_set, canonical_set, conflict_set


def durable_partitions(source_set: list[dict]) -> list[dict]:
    groups = {}
    for source in source_set:
        key = (source["source_topic"], source["source_generation"],
               source["generation_known"], source["source_partition"])
        groups.setdefault(key, []).append(source["source_offset"])
    return [{"source_topic": topic, "source_generation": generation,
             "generation_known": known, "source_partition": partition,
             "max_durable_offset": max(offsets), "distinct_source_count": len(offsets)}
            for (topic, generation, known, partition), offsets in sorted(groups.items())]


def validate_broker_frontiers(frontiers: object, sources: list[dict]) -> None:
    """Check independently observed offsets without treating them as membership."""
    if not isinstance(frontiers, list) or len(frontiers) > 128:
        raise CaptureError("invalid broker frontier inventory")
    expected = {tuple(s[key] for key in ("source_topic", "source_generation",
                "generation_known", "source_partition")) for s in sources}
    observed = {}
    fields = {"source_topic", "source_generation", "generation_known", "source_partition",
              "committed_next_offset", "log_end_next_offset"}
    for row in frontiers:
        if not isinstance(row, dict) or set(row) != fields:
            raise CaptureError("malformed broker frontier")
        topic, generation = row["source_topic"], row["source_generation"]
        if not isinstance(topic, str) or not topic or not isinstance(generation, str) or not re.fullmatch(r"kafka-id:[0-9a-f]{32}", generation):
            raise CaptureError("unknown broker topic generation")
        if (type(row["generation_known"]) is not int or row["generation_known"] != 1
                or type(row["source_partition"]) is not int
                or not 0 <= row["source_partition"] < (1 << 31)):
            raise CaptureError("invalid broker partition")
        commit, end = row["committed_next_offset"], row["log_end_next_offset"]
        if (type(commit) is not int or type(end) is not int or commit < -1
                or end < 0 or commit > end):
            raise CaptureError("invalid broker offsets")
        key = (topic, generation, 1, row["source_partition"])
        if key in observed:
            raise CaptureError("duplicate broker frontier")
        observed[key] = end
    if not expected <= observed.keys():
        raise CaptureError("broker observation missing a durable partition")
    for source in sources:
        key = tuple(source[k] for k in ("source_topic", "source_generation",
                    "generation_known", "source_partition"))
        if source["source_offset"] >= observed[key]:
            raise CaptureError("durable source beyond observed broker log end")


def split_chunks(scan_path: Path, directory: Path, chunk_bytes: int) -> list[dict]:
    directory.mkdir()
    chunks = []
    pending = bytearray()
    count = 0
    with scan_path.open("rb") as source:
        for line in source:
            if len(line) > chunk_bytes:
                raise CaptureError("one ledger row exceeds chunk limit")
            if pending and len(pending) + len(line) > chunk_bytes:
                item = write_bytes(directory / f"{len(chunks):04d}.jsonl", bytes(pending))
                chunks.append({**item, "path": "chunks/" + item["path"], "rows": count})
                pending, count = bytearray(), 0
            pending.extend(line)
            count += 1
    if pending:
        item = write_bytes(directory / f"{len(chunks):04d}.jsonl", bytes(pending))
        chunks.append({**item, "path": "chunks/" + item["path"], "rows": count})
    return chunks


def file_record(directory: Path, name: str, values: list) -> dict:
    data = canonical(values) + b"\n"
    item = write_bytes(directory / name, data)
    return {**item, "count": len(values)}


def verify(directory: Path, *, allow_stage: bool = False) -> dict:
    if directory.is_symlink() or not directory.is_dir():
        raise CaptureError("snapshot path is not an owned directory")
    manifest_path = directory / "manifest.json"
    if manifest_path.is_symlink():
        raise CaptureError("linked manifest refused")
    try:
        manifest = json.loads(manifest_path.read_bytes(), object_pairs_hook=no_duplicates)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise CaptureError("malformed or missing snapshot manifest") from exc
    if manifest.get("format_version") != 1 or manifest.get("status") != "sealed":
        raise CaptureError("not a sealed C2 snapshot")
    semantic = manifest.get("semantic")
    if not isinstance(semantic, dict):
        raise CaptureError("missing semantic snapshot manifest")
    snapshot_id = snapshot_digest(semantic)
    if (manifest.get("snapshot_id") != snapshot_id or
            (not allow_stage and directory.name != "snapshot-" + snapshot_id)):
        raise CaptureError("snapshot identity mismatch")
    if (directory / "chunks").is_symlink():
        raise CaptureError("linked chunk directory refused")
    rows = []
    scan_hash = hashlib.sha256()
    if not isinstance(semantic.get("chunks"), list):
        raise CaptureError("missing chunk inventory")
    for index, item in enumerate(semantic["chunks"]):
        if not isinstance(item, dict) or item.get("path") != f"chunks/{index:04d}.jsonl":
            raise CaptureError("invalid chunk path or order")
        path = directory / item["path"]
        if path.is_symlink():
            raise CaptureError("linked chunk refused")
        data = path.read_bytes()
        if len(data) != item["bytes"] or sha(data) != item["sha256"]:
            raise CaptureError("chunk truncated or corrupt")
        scan_hash.update(data)
        lines = data.splitlines(keepends=True)
        if len(lines) != item["rows"] or any(not line.endswith(b"\n") for line in lines):
            raise CaptureError("chunk membership count mismatch")
        rows.extend(normalize_row(json.loads(line, object_pairs_hook=no_duplicates)) for line in lines)
    if (len(rows) != semantic["physical_attempt_count"] or
            sum(item["bytes"] for item in semantic["chunks"]) != semantic["physical_scan_bytes"] or
            scan_hash.hexdigest() != semantic["physical_scan_sha256"]):
        raise CaptureError("physical attempt membership count mismatch")
    execution = manifest.get("execution", {})
    if any(execution.get(key) != len(rows) for key in
           ("count_before", "count_between", "count_after")):
        raise CaptureError("quiet-point count evidence mismatch")
    sources, canonical_set, conflicts = memberships(rows, semantic["tenant_scope"])
    if not isinstance(semantic.get("broker_frontiers"), list):
        raise CaptureError("missing broker frontier field")
    if semantic["broker_frontiers"]:
        validate_broker_frontiers(semantic["broker_frontiers"], sources)
    if execution.get("kind") == "broker-quiet-v1":
        if not execution.get("broker_frontiers_observed") or not semantic["broker_frontiers"]:
            raise CaptureError("broker-backed seal has no independently observed frontiers")
        before_frontiers = execution.get("broker_frontiers_before")
        validate_broker_frontiers(before_frontiers, sources)
        before_keys = [(row["source_topic"], row["source_generation"], row["source_partition"])
                       for row in before_frontiers]
        after_keys = [(row["source_topic"], row["source_generation"], row["source_partition"])
                      for row in semantic["broker_frontiers"]]
        if before_keys != after_keys or any(
                after["log_end_next_offset"] < before["log_end_next_offset"]
                or after["committed_next_offset"] != before["committed_next_offset"]
                for before, after in zip(before_frontiers, semantic["broker_frontiers"])):
            raise CaptureError("broker frontier regressed or commit changed during quiet capture")
    elif execution.get("kind") not in ("isolated-clickhouse-only", "isolated-fixture") or semantic["broker_frontiers"]:
        raise CaptureError("unsupported snapshot execution boundary")
    if semantic["durable_partitions"] != durable_partitions(sources):
        raise CaptureError("durable partition inventory mismatch")
    for name, values in (("sources", sources), ("canonical", canonical_set),
                         ("conflicts", conflicts)):
        item = semantic[name]
        if not isinstance(item, dict) or item.get("path") != name + ".json":
            raise CaptureError("invalid membership path")
        path = directory / item["path"]
        if path.is_symlink():
            raise CaptureError("linked membership file refused")
        data = path.read_bytes()
        if (len(data) != item["bytes"] or sha(data) != item["sha256"]
                or len(values) != item["count"] or data != canonical(values) + b"\n"):
            raise CaptureError(f"{name} membership mismatch")
    return manifest


def capture(scanner, guard, output_root: Path, tenants: list[str], window: tuple[int, int],
            *, max_rows=MAX_ROWS, max_bytes=MAX_BYTES, chunk_bytes=MAX_CHUNK,
            source_revision="unrecorded") -> Path:
    scan_limit = (CORE_C2_SCAN_BYTES if CORE_C2_TASK.fullmatch(getattr(guard, "task_id", ""))
                  and hasattr(guard, "frontiers") else MAX_BYTES)
    if (not tenants or tenants != sorted(set(tenants)) or any(not t for t in tenants)
            or not 0 < max_rows <= MAX_ROWS or not 0 < max_bytes <= scan_limit
            or not 0 < chunk_bytes <= MAX_CHUNK or window[0] >= window[1]
            or any(type(v) is not int or not -(1 << 63) <= v < (1 << 63) for v in window)):
        raise CaptureError("invalid bounded snapshot scope")
    if output_root.is_symlink():
        raise CaptureError("linked output root refused")
    output_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    if (output_root.stat().st_uid != os.getuid() or
            output_root.stat().st_mode & 0o077):
        raise CaptureError("snapshot output root must be private and task-owned")
    stage = output_root / (".stage-" + uuid.uuid4().hex)
    stage.mkdir(mode=0o700)
    try:
        with guard.hold() as boundary:
            broker_backed = hasattr(guard, "frontiers")
            broker_before = guard.frontiers() if broker_backed else []
            if broker_backed and not broker_before:
                raise CaptureError("broker-backed capture has no frontier observation")
            before = scanner.count()
            if before > max_rows:
                raise CaptureError("ledger count exceeds bounded row limit")
            if guard.verify() != boundary:
                raise CaptureError("isolated writer boundary changed before first scan")
            first_rows, first = scan(scanner, stage / "scan-1.jsonl", max_rows, max_bytes)
            middle = scanner.count()
            if guard.verify() != boundary:
                raise CaptureError("isolated writer boundary changed between scans")
            second_rows, second = scan(scanner, stage / "scan-2.jsonl", max_rows, max_bytes)
            after = scanner.count()
            if guard.verify() != boundary:
                raise CaptureError("isolated writer boundary changed after second scan")
            if before != middle or middle != after or first != second or first["count"] != before:
                raise CaptureError("two complete ledger scans or counts disagree")
            if first_rows != second_rows:
                raise CaptureError("physical row membership changed across scans")
            source_set, canonical_set, conflicts = memberships(first_rows, tenants)
            broker_after = guard.frontiers() if broker_backed else []
            if broker_backed and not broker_after:
                raise CaptureError("broker-backed capture lost frontier observation")
            if broker_backed:
                validate_broker_frontiers(broker_before, source_set)
                validate_broker_frontiers(broker_after, source_set)
                if [(r["source_topic"], r["source_generation"], r["source_partition"])
                    for r in broker_before] != [(r["source_topic"], r["source_generation"], r["source_partition"])
                    for r in broker_after]:
                    raise CaptureError("broker topic generation or partition inventory changed during capture")
            chunks = split_chunks(stage / "scan-1.jsonl", stage / "chunks", chunk_bytes)
            sync_directory(stage / "chunks")
            source_file = file_record(stage, "sources.json", source_set)
            canonical_file = file_record(stage, "canonical.json", canonical_set)
            conflict_file = file_record(stage, "conflicts.json", conflicts)
            semantic = {"format_version": 1, "input_schema_version": "m1b-attempt-ledger-v2",
                        "hash_domain": "dop.scalar.v2", "canonicalizer_version": 1,
                        "source_revision": source_revision, "tenant_scope": tenants,
                        "window": {"start_ms": window[0], "end_ms": window[1]},
                        "physical_attempt_count": first["count"], "physical_scan_bytes": first["bytes"],
                        "physical_scan_sha256": first["sha256"],
                        "chunks": chunks, "sources": source_file,
                        "canonical": canonical_file, "conflicts": conflict_file,
                        "broker_frontiers": broker_after,
                        "durable_partitions": durable_partitions(source_set)}
            snapshot_id = snapshot_digest(semantic)
            manifest = {"format_version": 1, "status": "sealed", "snapshot_id": snapshot_id,
                        "semantic": semantic,
                        "execution": {"kind": "broker-quiet-v1" if broker_after else "isolated-clickhouse-only",
                                      "boundary": boundary,
                                      "count_before": before, "count_between": middle,
                                      "count_after": after,
                                      "broker_frontiers_observed": bool(broker_after),
                                      "broker_frontiers_before": broker_before}}
            write_bytes(stage / "manifest.json", canonical(manifest) + b"\n")
            (stage / "scan-1.jsonl").unlink()
            (stage / "scan-2.jsonl").unlink()
            sync_directory(stage)
            verify(stage, allow_stage=True)
            if guard.verify() != boundary:
                raise CaptureError("isolated writer boundary changed during capture")
            target = output_root / ("snapshot-" + snapshot_id)
            if target.exists():
                if verify(target)["semantic"] != semantic:
                    raise CaptureError("existing snapshot ID has different content")
                shutil.rmtree(stage)
                return target
            stage.rename(target)
            sync_directory(output_root)
            return target
    except BaseException as exc:
        if stage.exists():
            failure = {"status": "failed", "reason": type(exc).__name__,
                       "detail": str(exc)[:300]}
            (stage / "failure.json").write_bytes(canonical(failure) + b"\n")
            stage.rename(output_root / (".failed-" + stage.name.removeprefix(".stage-")))
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("capture", "verify"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--task-dir", type=Path)
    parser.add_argument("--container")
    parser.add_argument("--password-path-in-container")
    parser.add_argument("--tenant", action="append")
    parser.add_argument("--start-ms", type=int)
    parser.add_argument("--end-ms", type=int)
    parser.add_argument("--source-revision", default="unrecorded")
    args = parser.parse_args()
    try:
        if args.command == "verify":
            print(json.dumps({"snapshot_id": verify(args.output)["snapshot_id"],
                              "verified": True}, sort_keys=True))
            return 0
        if (not args.task_dir or not args.container or not args.password_path_in_container
                or not args.tenant or args.start_ms is None or args.end_ms is None):
            raise CaptureError("capture requires task-owned container, credential path and scope")
        guard = IsolatedDockerGuard(args.task_dir, args.container)
        scanner = DockerScanner(args.container, args.password_path_in_container,
                                args.tenant, MAX_ROWS)
        path = capture(scanner, guard, args.output, args.tenant,
                       (args.start_ms, args.end_ms), source_revision=args.source_revision)
        print(json.dumps({"snapshot_dir": str(path), "snapshot_id": path.name.removeprefix("snapshot-")},
                         sort_keys=True))
        return 0
    except (CaptureError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
        print(f"M1C_SNAPSHOT_REJECTED: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
