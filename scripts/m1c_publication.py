#!/usr/bin/env python3
"""C4 single-host, append-only ClickHouse staging, publication and pinned reads.

This is an internal checkpoint utility, not a tenant-facing network API. It
requires one authorized publisher host and never labels a revision live-current.
"""

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import struct
import stat
import subprocess
import sys

from m1c_reference import _rollup_bytes, _row_sort_key, evaluate as reference_evaluate
from m1c_snapshot_export import verify as verify_snapshot, canonical as compact

MAX_ROWS = 20_000
MAX_BYTES = 8_000_000
MAX_MARKERS = 1_000
HEX = re.compile(r"[0-9a-f]{64}\Z")
BIT = re.compile(r"[0-9a-f]{16}\Z")
SAFE = re.compile(r"[A-Za-z0-9_.:-]{1,128}\Z")
ROW_FIELDS = frozenset(("tenant_id name unit host tag_dimensions window start_ms count "
                        "sum_bits min_bits max_bits average_bits").split())


class PublicationError(ValueError):
    pass


def fault(point: str) -> None:
    if os.environ.get("M1C_PUBLICATION_FAILPOINT") == point:
        os._exit(83)  # fixture-only real process termination, never a success


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def decode_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise PublicationError("duplicate JSON field")
        result[key] = value
    return result


def parse_json(data: bytes):
    try:
        return json.loads(data, object_pairs_hook=decode_pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(PublicationError("nonfinite JSON")))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise PublicationError("malformed JSON evidence") from exc


def reference_from_c2(snapshot: Path, c2: dict, dimensions: list[str]) -> dict:
    """Independent C1 comparison; constructed frontiers are fixture evidence only."""
    semantic = c2["semantic"]
    attempts = []
    for chunk in semantic["chunks"]:
        data = (snapshot / chunk["path"]).read_bytes()
        if len(data) != chunk["bytes"] or sha(data) != chunk["sha256"]:
            raise PublicationError("C2 chunk changed during reference comparison")
        attempts.extend(parse_json(line) for line in data.splitlines())
    source_data = (snapshot / semantic["sources"]["path"]).read_bytes()
    if len(source_data) != semantic["sources"]["bytes"] or sha(source_data) != semantic["sources"]["sha256"]:
        raise PublicationError("C2 source set changed")
    sources = parse_json(source_data)
    partitions = {}
    for source in sources:
        key = (source["source_topic"], source["source_generation"],
               source["generation_known"], source["source_partition"])
        partitions[key] = max(partitions.get(key, 0), source["source_offset"] + 1)
    frontiers = [{"source_topic": key[0], "source_generation": key[1],
                  "generation_known": key[2], "source_partition": key[3],
                  "committed_next_offset": 0, "log_end_next_offset": end}
                 for key, end in sorted(partitions.items())]
    ordered = sorted(attempts, key=lambda row: row["attempt_row_id"])
    base = {"snapshot_version": 1, "sealed": True,
            "tenant_scope": semantic["tenant_scope"], "window": semantic["window"],
            "dimension_tags": dimensions, "frontiers": frontiers, "attempts": ordered}
    fixture = dict(base, manifest={"version": 1, "physical_attempt_count": len(ordered),
                                  "attempts_sha256": sha(b"m1c.attempts.v1\0" + compact(ordered)),
                                  "source_membership": sources,
                                  "source_membership_sha256": sha(b"m1c.sources.v1\0" + compact(sources)),
                                  "fixture_sha256": sha(b"m1c.fixture.v1\0" + compact(base))})
    return reference_evaluate(fixture)


def literal(value: str) -> str:
    return "unhex('" + value.encode().hex() + "')"


class Client:
    def __init__(self, container: str, user: str, password_path: str):
        if not re.fullmatch(r"m1c-(?:publish|c5)-ci\.[A-Za-z0-9]{6}-ch", container):
            raise PublicationError("unowned C4 container")
        if user not in ("m1c_publisher", "m1c_internal_reader", "m1c") and not re.fullmatch(
                r"tenant_[a-z][a-z0-9_]{0,31}_ro", user):
            raise PublicationError("unsupported database principal")
        if not password_path.startswith("/task/m1c/") or not password_path.endswith(".password"):
            raise PublicationError("credential must be a task-mounted file")
        try:
            inspected = subprocess.run(["docker", "inspect", container], capture_output=True, timeout=15)
        except subprocess.TimeoutExpired as exc:
            raise PublicationError("task-owned ClickHouse inspection timed out") from exc
        if inspected.returncode:
            raise PublicationError("task-owned ClickHouse container unavailable")
        info = parse_json(inspected.stdout)[0]
        task_id = container.removesuffix("-ch")
        required_network = "none" if "-publish-ci." in container else task_id + "-net"
        if (info["Name"] != "/" + container or not info["State"]["Running"]
                or info["Config"]["Labels"].get("m1c.task") != task_id
                or info["HostConfig"]["NetworkMode"] != required_network):
            raise PublicationError("ClickHouse task ownership or isolation mismatch")
        self.container, self.user, self.password_path = container, user, password_path

    def query(self, sql: str, data: bytes | None = None) -> bytes:
        script = ('export CLICKHOUSE_PASSWORD="$(cat "$1")"; '
                  'exec clickhouse-client --user "$2" --query "$3"')
        command = ["docker", "exec", "-i" if data is not None else "-t", self.container,
                   "sh", "-c", script, "sh", self.password_path, self.user, sql]
        if data is None:
            command.remove("-t")
        try:
            result = subprocess.run(command, input=data, capture_output=True, timeout=45)
        except subprocess.TimeoutExpired as exc:
            raise PublicationError("database command timeout") from exc
        if result.returncode:
            raise PublicationError("database command failed: " +
                                   result.stderr.decode(errors="replace")[:250])
        if len(result.stdout) > 32_000_000:
            raise PublicationError("database response exceeds bound")
        return result.stdout

    def rows(self, table: str, where: str = "1") -> list[dict]:
        if table not in ("m1c_rebuilds_v1", "m1c_rows_v1", "m1c_publications_v1"):
            raise PublicationError("invalid C4 table")
        raw = self.query(f"SELECT * FROM observability.{table} WHERE {where} "
                         "SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow")
        result = [parse_json(line) for line in raw.splitlines()]
        if len(result) > MAX_ROWS * 4:
            raise PublicationError("database evidence exceeds row bound")
        return result

    def insert(self, table: str, rows: list[dict]) -> None:
        if not rows:
            return
        data = b"".join(compact(row) + b"\n" for row in rows)
        if len(data) > 16_000_000:
            raise PublicationError("insert exceeds byte bound")
        self.query(f"INSERT INTO observability.{table} FORMAT JSONEachRow", data)
        if os.environ.get("M1C_PUBLICATION_LOSE_ACK") == table:
            raise PublicationError("fixture withheld successful insert acknowledgement")


def validate_package(snapshot: Path, rebuild: Path) -> dict:
    c2 = verify_snapshot(snapshot)
    if rebuild.is_symlink() or rebuild.name[:8] != "rebuild-":
        raise PublicationError("invalid sealed C3 directory")
    if (rebuild / "manifest.json").is_symlink() or (rebuild / "rows.json").is_symlink():
        raise PublicationError("linked C3 package file")
    c3_bytes = (rebuild / "manifest.json").read_bytes()
    output = (rebuild / "rows.json").read_bytes()
    if len(c3_bytes) > 100_000 or len(output) > MAX_BYTES:
        raise PublicationError("C3 package exceeds bounds")
    c3 = parse_json(c3_bytes)
    if (set(c3) != {"format_version", "status", "rebuild_id", "semantic"}
            or c3["format_version"] != 1 or c3["status"] != "sealed"
            or not HEX.fullmatch(c3["rebuild_id"])
            or rebuild.name != "rebuild-" + c3["rebuild_id"]):
        raise PublicationError("unsupported or incomplete C3 manifest")
    semantic = c3["semantic"]
    if set(semantic) != {"format_version", "snapshot_id", "aggregation_contract_version",
                         "code_revision", "dimension_tags", "row_count", "output_sha256",
                         "semantic_sha256"}:
        raise PublicationError("unsupported C3 semantic manifest")
    dimensions = semantic["dimension_tags"]
    if (semantic["format_version"] != 1 or semantic["aggregation_contract_version"] != 1
            or semantic["snapshot_id"] != c2["snapshot_id"]
            or not isinstance(dimensions, list) or dimensions != sorted(set(dimensions))
            or len(dimensions) > 8 or any(not isinstance(x, str) or not SAFE.fullmatch(x)
                                         for x in dimensions)
            or not isinstance(semantic["code_revision"], str)
            or not SAFE.fullmatch(semantic["code_revision"])):
        raise PublicationError("C3 configuration or snapshot mismatch")
    identity = {key: semantic[key] for key in ("format_version", "snapshot_id",
                "aggregation_contract_version", "code_revision", "dimension_tags")}
    body = json.dumps(identity, ensure_ascii=False, separators=(",", ":")).encode()
    if c3["rebuild_id"] != sha(b"m1c.rebuild.v1\0" + body):
        raise PublicationError("C3 rebuild identity mismatch")
    if sha(output) != semantic["output_sha256"]:
        raise PublicationError("C3 output file hash mismatch")
    result = parse_json(output)
    if set(result) != {"rows", "semantic_sha256"} or not isinstance(result["rows"], list):
        raise PublicationError("malformed C3 output")
    if len(result["rows"]) != semantic["row_count"] or len(result["rows"]) > MAX_ROWS:
        raise PublicationError("C3 output membership count mismatch")
    scope = c2["semantic"]["tenant_scope"]
    normalized, seen = [], set()
    for row in result["rows"]:
        if not isinstance(row, dict) or set(row) != ROW_FIELDS or row["tenant_id"] not in scope:
            raise PublicationError("C3 row escaped scope or has malformed fields")
        if row["window"] not in ("hour", "day") or type(row["count"]) is not int or row["count"] <= 0:
            raise PublicationError("invalid aggregate window or count")
        if type(row["start_ms"]) is not int:
            raise PublicationError("invalid aggregate start")
        if not isinstance(row["tag_dimensions"], list) or len(row["tag_dimensions"]) != len(dimensions):
            raise PublicationError("invalid aggregate dimensions")
        if (any(not isinstance(pair, list) or len(pair) != 2
                or not isinstance(pair[0], str)
                or (pair[1] is not None and not isinstance(pair[1], str))
                for pair in row["tag_dimensions"])
                or [pair[0] for pair in row["tag_dimensions"]] != dimensions):
            raise PublicationError("dimension names disagree")
        converted = {key: row[key] for key in ("tenant_id", "name", "unit", "host",
                                            "tag_dimensions", "window", "start_ms", "count")}
        for name in ("sum", "min", "max", "average"):
            bits = row[name + "_bits"]
            if not isinstance(bits, str) or not BIT.fullmatch(bits):
                raise PublicationError("invalid binary64 bits")
            value = struct.unpack(">d", bytes.fromhex(bits))[0]
            if not math.isfinite(value) or (value == 0 and bits != "0000000000000000"):
                raise PublicationError("noncanonical binary64 output")
            converted[name + "_hex"] = value.hex()
        key = _row_sort_key(converted)
        if key in seen:
            raise PublicationError("duplicate aggregate key")
        seen.add(key)
        normalized.append(converted)
    if normalized != sorted(normalized, key=_row_sort_key):
        raise PublicationError("C3 output ordering mismatch")
    semantic_sha = sha(_rollup_bytes(normalized))
    if result["semantic_sha256"] != semantic_sha or semantic["semantic_sha256"] != semantic_sha:
        raise PublicationError("C3 normative semantic checksum mismatch")
    reference = reference_from_c2(snapshot, c2, dimensions)
    if reference["rows"] != normalized or reference["semantic_sha256"] != semantic_sha:
        raise PublicationError("C3 output disagrees with independent C1 reference")
    if verify_snapshot(snapshot) != c2 or (rebuild / "manifest.json").read_bytes() != c3_bytes or (rebuild / "rows.json").read_bytes() != output:
        raise PublicationError("input package changed during C4 validation")
    c2_semantic = c2["semantic"]
    envelope = {"version": 1, "rebuild_id": c3["rebuild_id"],
                "snapshot_id": c2["snapshot_id"], "tenant_scope": scope,
                "window": c2_semantic["window"], "dimensions": dimensions,
                "dimension_sha256": sha(b"m1c.dimensions.v1\0" + compact(dimensions)),
                "window_kinds": ["hour", "day"],
                "aggregation_contract_version": 1,
                "code_revision": semantic["code_revision"],
                "input_schema_version": c2_semantic["input_schema_version"],
                "hash_domain": c2_semantic["hash_domain"],
                "canonicalizer_version": c2_semantic["canonicalizer_version"],
                "physical_attempt_count": c2_semantic["physical_attempt_count"],
                "physical_scan_sha256": c2_semantic["physical_scan_sha256"],
                "source_inventory": c2_semantic["sources"],
                "canonical_inventory": c2_semantic["canonical"],
                "conflict_inventory": c2_semantic["conflicts"],
                "chunk_inventory": c2_semantic["chunks"],
                "durable_partitions": c2_semantic["durable_partitions"],
                "broker_frontiers": c2_semantic["broker_frontiers"],
                "c2_manifest_sha256": sha((snapshot / "manifest.json").read_bytes()),
                "c3_manifest_sha256": sha(c3_bytes),
                "output_sha256": sha(output), "semantic_sha256": semantic_sha,
                "row_count": len(normalized)}
    return {"envelope": envelope, "rows": result["rows"], "rows_json": output.decode(),
            "manifest_json": compact(envelope).decode(), "snapshot": snapshot}


def scope_id(envelope: dict) -> str:
    body = {key: envelope[key] for key in ("tenant_scope", "window", "dimensions")}
    return sha(b"m1c.scope.v1\0" + compact(body))


def verify_stored_semantics(rows: list[dict], envelope: dict) -> None:
    if len(rows) != envelope["row_count"] or len(rows) > MAX_ROWS:
        raise PublicationError("stored output row count mismatch")
    converted, seen = [], set()
    dimensions = envelope["dimensions"]
    for row in rows:
        if not isinstance(row, dict) or set(row) != ROW_FIELDS or row["tenant_id"] not in envelope["tenant_scope"]:
            raise PublicationError("stored output tenant or fields invalid")
        if (row["window"] not in ("hour", "day") or type(row["count"]) is not int
                or row["count"] <= 0 or type(row["start_ms"]) is not int
                or not isinstance(row["tag_dimensions"], list)
                or any(not isinstance(pair, list) or len(pair) != 2
                       or not isinstance(pair[0], str)
                       or (pair[1] is not None and not isinstance(pair[1], str))
                       for pair in row["tag_dimensions"])
                or [pair[0] for pair in row["tag_dimensions"]] != dimensions):
            raise PublicationError("stored output key invalid")
        converted_row = {key: row[key] for key in ("tenant_id", "name", "unit", "host",
                                                 "tag_dimensions", "window", "start_ms", "count")}
        for name in ("sum", "min", "max", "average"):
            bits = row[name + "_bits"]
            if not isinstance(bits, str) or not BIT.fullmatch(bits):
                raise PublicationError("stored numeric bits invalid")
            value = struct.unpack(">d", bytes.fromhex(bits))[0]
            if not math.isfinite(value) or (value == 0 and bits != "0000000000000000"):
                raise PublicationError("stored numeric value invalid")
            converted_row[name + "_hex"] = value.hex()
        key = _row_sort_key(converted_row)
        if key in seen:
            raise PublicationError("stored output duplicate key")
        seen.add(key)
        converted.append(converted_row)
    if converted != sorted(converted, key=_row_sort_key):
        raise PublicationError("stored output order invalid")
    if sha(_rollup_bytes(converted)) != envelope["semantic_sha256"]:
        raise PublicationError("stored semantic checksum mismatch")


@contextmanager
def owner_lock(root: Path):
    if root.is_symlink():
        raise PublicationError("linked owner root")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.stat().st_uid != os.getuid() or root.stat().st_mode & 0o077:
        raise PublicationError("owner root must be private and task-owned")
    fd = os.open(root / "publisher.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PublicationError("another single-host publisher owns the lock") from exc
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def stored_rebuild(client: Client, rebuild_id: str) -> dict | None:
    found = client.rows("m1c_rebuilds_v1", "rebuild_id=" + literal(rebuild_id))
    if not found:
        return None
    first = found[0]
    if any(row != first for row in found):
        raise PublicationError("conflicting metadata under rebuild identity")
    output = first["rows_json"].encode()
    if sha(output) != first["output_sha256"] or first["manifest_sha256"] != sha(first["manifest_json"].encode()):
        raise PublicationError("stored rebuild bytes corrupted")
    envelope = parse_json(first["manifest_json"].encode())
    if (envelope["rebuild_id"] != rebuild_id or envelope["output_sha256"] != first["output_sha256"]
            or envelope["semantic_sha256"] != first["semantic_sha256"]
            or envelope["row_count"] != first["row_count"]):
        raise PublicationError("stored rebuild manifest mismatch")
    result = parse_json(output)
    if result["semantic_sha256"] != first["semantic_sha256"] or len(result["rows"]) != first["row_count"]:
        raise PublicationError("stored rebuild output mismatch")
    verify_stored_semantics(result["rows"], envelope)
    expected = [dict(rebuild_id=rebuild_id, ordinal=i, tenant_id=row["tenant_id"],
                     row_json=compact(row).decode(), row_sha256=sha(compact(row)))
                for i, row in enumerate(result["rows"])]
    actual = client.rows("m1c_rows_v1", "rebuild_id=" + literal(rebuild_id))
    by_ordinal = {}
    for row in actual:
        index = row["ordinal"]
        if type(index) is not int or index < 0 or index >= len(expected):
            raise PublicationError("unexpected stored aggregate ordinal")
        if row != expected[index]:
            raise PublicationError("stored aggregate row differs")
        by_ordinal[index] = row
    if len(by_ordinal) != len(expected):
        raise PublicationError("stored aggregate membership incomplete")
    return {"record": first, "envelope": envelope, "rows": result["rows"]}


def stage_rebuild(client: Client, package: dict) -> dict:
    envelope = package["envelope"]
    rebuild_id = envelope["rebuild_id"]
    metadata = {"rebuild_id": rebuild_id, "snapshot_id": envelope["snapshot_id"],
                "manifest_json": package["manifest_json"],
                "rows_json": package["rows_json"],
                "manifest_sha256": sha(package["manifest_json"].encode()),
                "output_sha256": envelope["output_sha256"],
                "semantic_sha256": envelope["semantic_sha256"],
                "row_count": envelope["row_count"]}
    found = client.rows("m1c_rebuilds_v1", "rebuild_id=" + literal(rebuild_id))
    if found and any(row != metadata for row in found):
        raise PublicationError("rebuild identity already has different metadata")
    if not found:
        try:
            client.insert("m1c_rebuilds_v1", [metadata])
        except PublicationError:
            observed = client.rows("m1c_rebuilds_v1", "rebuild_id=" + literal(rebuild_id))
            if not observed or any(row != metadata for row in observed):
                raise
    fault("after_metadata")
    expected = [dict(rebuild_id=rebuild_id, ordinal=i, tenant_id=row["tenant_id"],
                     row_json=compact(row).decode(), row_sha256=sha(compact(row)))
                for i, row in enumerate(package["rows"])]
    current = client.rows("m1c_rows_v1", "rebuild_id=" + literal(rebuild_id))
    for row in current:
        if row["ordinal"] >= len(expected) or row != expected[row["ordinal"]]:
            raise PublicationError("conflicting staged aggregate row")
    present = {row["ordinal"] for row in current}
    missing = [row for row in expected if row["ordinal"] not in present]
    if missing:
        try:
            client.insert("m1c_rows_v1", missing)
        except PublicationError:
            # Reconciliation below distinguishes a lost acknowledgement from
            # a genuinely incomplete insert. Never blindly replay the batch.
            pass
    fault("after_rows")
    verified = stored_rebuild(client, rebuild_id)
    if verified is None or verified["record"] != metadata or verified["rows"] != package["rows"]:
        raise PublicationError("staged rebuild did not reconcile exactly")
    return verified


def markers(client: Client, target_scope: str | None = None) -> list[dict]:
    where = "1" if target_scope is None else "scope_id=" + literal(target_scope)
    records = client.rows("m1c_publications_v1", where)
    if len(records) > MAX_MARKERS:
        raise PublicationError("publication inventory limit exceeded")
    by_key = {}
    for row in records:
        record = parse_json(row["record_json"].encode())
        if row["publication_id"] != sha(b"m1c.publication.v1\0" + compact(record)):
            raise PublicationError("publication record identity mismatch")
        if (record["scope_id"] != row["scope_id"] or record["revision"] != row["revision"]
                or record["predecessor"] != row["predecessor"] or record["rebuild_id"] != row["rebuild_id"]
                or record["kind"] != row["kind"] or record["actor"] != row["actor"]):
            raise PublicationError("publication column mismatch")
        key = (row["scope_id"], row["revision"])
        if key in by_key and by_key[key] != row:
            raise PublicationError("conflicting publication revision")
        by_key[key] = row
    deduped = sorted(by_key.values(), key=lambda row: (row["scope_id"], row["revision"]))
    for scope in {row["scope_id"] for row in deduped}:
        sequence = [row for row in deduped if row["scope_id"] == scope]
        for expected, row in enumerate(sequence, 1):
            if row["revision"] != expected or row["predecessor"] != expected - 1:
                raise PublicationError("publication predecessor chain broken")
    return deduped


def overlap(left: dict, right: dict) -> bool:
    return (bool(set(left["tenant_scope"]) & set(right["tenant_scope"]))
            and left["window"]["start_ms"] < right["window"]["end_ms"]
            and right["window"]["start_ms"] < left["window"]["end_ms"])


def append_publication(client: Client, target: dict, expected_predecessor: int,
                       actor: str, kind: str, owner_root: Path) -> dict:
    if not SAFE.fullmatch(actor) or kind not in ("publish", "rollback"):
        raise PublicationError("invalid publication actor or kind")
    scope = scope_id(target["envelope"])
    with owner_lock(owner_root):
        all_records = markers(client)
        for row in all_records:
            if row["scope_id"] != scope:
                other = parse_json(row["record_json"].encode())["scope"]
                if overlap(target["envelope"], other):
                    raise PublicationError("overlapping publication scope")
        own = [row for row in all_records if row["scope_id"] == scope]
        current = own[-1] if own else None
        if current is not None and current["predecessor"] == expected_predecessor and current["rebuild_id"] == target["envelope"]["rebuild_id"] and current["kind"] == kind:
            if stored_rebuild(client, current["rebuild_id"]) is None:
                raise PublicationError("idempotent target missing")
            return current
        frontier = current["revision"] if current else 0
        if frontier != expected_predecessor:
            raise PublicationError("stale expected predecessor")
        checked = stored_rebuild(client, target["envelope"]["rebuild_id"])
        if checked is None or checked["envelope"] != target["envelope"]:
            raise PublicationError("publication target is not validated and retained")
        revision = frontier + 1
        body = {"scope_id": scope, "scope": {key: target["envelope"][key] for key in
                ("tenant_scope", "window", "dimensions")}, "revision": revision,
                "predecessor": frontier, "rebuild_id": target["envelope"]["rebuild_id"],
                "kind": kind, "actor": actor}
        item = {"scope_id": scope, "revision": revision, "predecessor": frontier,
                "rebuild_id": target["envelope"]["rebuild_id"],
                "publication_id": sha(b"m1c.publication.v1\0" + compact(body)),
                "kind": kind, "actor": actor, "record_json": compact(body).decode()}
        try:
            client.insert("m1c_publications_v1", [item])
        except PublicationError:
            if item not in client.rows("m1c_publications_v1", "scope_id=" + literal(scope)):
                raise
        fault("after_marker")
        observed = markers(client, scope)
        if not observed or observed[-1] != item:
            raise PublicationError("publication acknowledgement did not reconcile")
        return item


def read_revision(client: Client, scope: str, revision: int | None = None,
                  tenant: str | None = None) -> dict:
    sequence = markers(client, scope)
    if not sequence:
        raise PublicationError("no validated publication")
    chosen = sequence[-1] if revision is None else next(
        (row for row in sequence if row["revision"] == revision), None)
    if chosen is None:
        raise PublicationError("requested historical revision absent")
    barrier = os.environ.get("M1C_PUBLICATION_READ_BARRIER")
    if barrier:
        from time import monotonic, sleep
        path = Path(barrier)
        path.with_suffix(".ready").write_text(str(chosen["revision"]))
        deadline = monotonic() + 15
        while not path.with_suffix(".continue").exists():
            if monotonic() > deadline:
                raise PublicationError("pinned-read fixture barrier expired")
            sleep(0.05)
    stored = stored_rebuild(client, chosen["rebuild_id"])
    if stored is None:
        raise PublicationError("published rebuild missing")
    if scope_id(stored["envelope"]) != scope:
        raise PublicationError("published rebuild scope mismatch")
    rows = stored["rows"] if tenant is None else [row for row in stored["rows"] if row["tenant_id"] == tenant]
    if tenant is not None and tenant not in stored["envelope"]["tenant_scope"]:
        raise PublicationError("authenticated tenant absent from publication scope")
    return {"scope_id": scope, "revision": chosen["revision"],
            "rebuild_id": chosen["rebuild_id"], "kind": chosen["kind"],
            "snapshot_id": stored["envelope"]["snapshot_id"], "as_of": True,
            "rows": rows}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("stage", "publish", "rollback", "read", "tenant-read"))
    parser.add_argument("--container", required=True)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--rebuild", type=Path)
    parser.add_argument("--owner-root", type=Path)
    parser.add_argument("--scope-id")
    parser.add_argument("--expected-predecessor", type=int)
    parser.add_argument("--revision", type=int)
    parser.add_argument("--tenant-user")
    parser.add_argument("--tenant-password-path")
    parser.add_argument("--tenant-map", type=Path)
    args = parser.parse_args()
    try:
        writer = Client(args.container, "m1c_publisher", "/task/m1c/publisher.password")
        reader = Client(args.container, "m1c_internal_reader", "/task/m1c/reader.password")
        actor = None
        if args.action in ("publish", "rollback"):
            actor = writer.query("SELECT currentUser() FORMAT TabSeparatedRaw").decode().strip()
            if actor != "m1c_publisher":
                raise PublicationError("publisher authentication identity mismatch")
        if args.action in ("stage", "publish"):
            if args.snapshot is None or args.rebuild is None:
                raise PublicationError("snapshot and rebuild packages required")
            if args.owner_root is None:
                raise PublicationError("task-owned single-host lock directory required")
            package = validate_package(args.snapshot, args.rebuild)
            if args.action == "stage":
                with owner_lock(args.owner_root):
                    stage_rebuild(writer, package)
                result = {"staged_rebuild_id": package["envelope"]["rebuild_id"]}
            else:
                with owner_lock(args.owner_root):
                    stage_rebuild(writer, package)
                if validate_package(args.snapshot, args.rebuild)["envelope"] != package["envelope"]:
                    raise PublicationError("input package changed before publication")
                result = append_publication(writer, package, args.expected_predecessor,
                                            actor, "publish", args.owner_root)
        elif args.action == "rollback":
            if not args.scope_id or args.owner_root is None or args.expected_predecessor is None or args.revision is None:
                raise PublicationError("rollback needs scope, target revision and predecessor")
            history = markers(writer, args.scope_id)
            old = next((row for row in history if row["revision"] == args.revision), None)
            if old is None:
                raise PublicationError("rollback target is not a published revision")
            target = stored_rebuild(writer, old["rebuild_id"])
            if target is None:
                raise PublicationError("rollback target is missing")
            result = append_publication(writer, target, args.expected_predecessor,
                                        actor, "rollback", args.owner_root)
        elif args.action == "tenant-read":
            if not args.tenant_user or not args.tenant_password_path or not args.scope_id or args.tenant_map is None:
                raise PublicationError("authenticated tenant identity and scope required")
            principal = Client(args.container, args.tenant_user, args.tenant_password_path)
            confirmed = principal.query("SELECT currentUser() FORMAT TabSeparatedRaw").decode().strip()
            if confirmed != args.tenant_user or not re.fullmatch(r"tenant_([a-z][a-z0-9_]{0,31})_ro", confirmed):
                raise PublicationError("tenant authentication identity mismatch")
            mode = args.tenant_map.stat()
            if (args.tenant_map.is_symlink() or not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.geteuid()
                    or stat.S_IMODE(mode.st_mode) != 0o600):
                raise PublicationError("operator tenant map is not private")
            mapping = parse_json(args.tenant_map.read_bytes())
            if not isinstance(mapping, dict) or confirmed not in mapping or not isinstance(mapping[confirmed], str):
                raise PublicationError("authenticated principal has no operator tenant mapping")
            tenant = mapping[confirmed]
            result = read_revision(reader, args.scope_id, args.revision, tenant)
        else:
            if not args.scope_id:
                raise PublicationError("scope ID required")
            result = read_revision(reader, args.scope_id, args.revision)
        print(compact(result).decode())
        return 0
    except (PublicationError, OSError, KeyError, TypeError, ValueError) as exc:
        print(f"M1C_PUBLICATION_REJECTED: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
