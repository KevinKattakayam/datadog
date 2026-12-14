#!/usr/bin/env python3
"""Bounded, offline M1C reference oracle. No database or production reducer imports."""

from __future__ import annotations

import argparse
from collections import defaultdict
from fractions import Fraction
import hashlib
import json
import math
from pathlib import Path
import re
import struct
import sys
import uuid


MAX_BYTES = 8_000_000
MAX_ATTEMPTS = 10_000
I64_MIN, I64_MAX = -(1 << 63), (1 << 63) - 1
U64_MAX = (1 << 64) - 1
HASH_PATTERN = re.compile(r"sha256:scalar-v2:[0-9a-f]{64}\Z")
ATTEMPT_FIELDS = frozenset((
    "attempt_row_id tenant_id logical_key identity_kind event_id semantic_fingerprint "
    "payload_hash schema_version source_topic source_generation generation_known "
    "source_partition source_offset event_ts_ms ingestion_ts_ms name value unit host "
    "tags payload_json written_at_ms"
).split())
FRONTIER_FIELDS = frozenset((
    "source_topic source_generation generation_known source_partition committed_next_offset "
    "log_end_next_offset"
).split())


class OracleError(ValueError):
    """Invalid or inconsistent sealed reference evidence."""


def _reject_constant(value: str) -> None:
    raise OracleError(f"non-finite JSON number: {value}")


def _unique_pairs(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise OracleError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _json_bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def _fields(value: object, expected: frozenset[str], label: str) -> dict:
    if not isinstance(value, dict) or set(value) != expected:
        raise OracleError(f"{label}: required fields differ")
    return value


def _string(value: object, label: str, *, nonempty: bool = False) -> str:
    if not isinstance(value, str) or (nonempty and not value):
        raise OracleError(f"{label}: expected {'nonempty ' if nonempty else ''}string")
    try:
        value.encode("utf-8")
    except UnicodeError as exc:
        raise OracleError(f"{label}: invalid UTF-8") from exc
    return value


def _int(value: object, label: str, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise OracleError(f"{label}: integer out of range")
    return value


def _text(raw: str) -> bytes:
    encoded = raw.encode("utf-8")
    if len(encoded) > (1 << 32) - 1:
        raise OracleError("string too long")
    return struct.pack(">I", len(encoded)) + encoded


def _scalar_hash(row: dict) -> str:
    """Independent interpretation of EVENT_CONTRACT scalar-v2 bytes."""
    parts = [b"dop.scalar.v2\0"]
    parts.extend(_text(row[key]) for key in ("tenant_id", "name", "host", "unit"))
    parts.append(struct.pack(">q", row["event_ts_ms"] // 1000))
    value = 0.0 if row["value"] == 0 else row["value"]
    parts.append(struct.pack(">d", value))
    tags = row["tags"]
    parts.append(struct.pack(">I", len(tags)))
    for key in sorted(tags, key=lambda k: k.encode("utf-8")):
        parts.extend((_text(key), _text(tags[key])))
    return "sha256:scalar-v2:" + hashlib.sha256(b"".join(parts)).hexdigest()


def _source(row: dict) -> tuple:
    return tuple(row[key] for key in (
        "tenant_id", "source_topic", "source_generation", "generation_known",
        "source_partition", "source_offset"
    ))


def _source_dict(source: tuple) -> dict:
    return dict(zip((
        "tenant_id", "source_topic", "source_generation", "generation_known",
        "source_partition", "source_offset"
    ), source))


def _source_sort(source: tuple) -> tuple:
    return (source[0].encode(), source[1].encode(), source[2].encode(), *source[3:])


def _validate_attempt(raw: object) -> dict:
    row = dict(_fields(raw, ATTEMPT_FIELDS, "attempt"))
    try:
        parsed_id = uuid.UUID(row["attempt_row_id"])
    except (TypeError, ValueError, AttributeError) as exc:
        raise OracleError("attempt_row_id: invalid UUID") from exc
    if str(parsed_id) != row["attempt_row_id"]:
        raise OracleError("attempt_row_id: require canonical lowercase UUID")
    for key in ("tenant_id", "logical_key", "identity_kind", "event_id",
                "semantic_fingerprint", "payload_hash", "source_topic",
                "source_generation", "name", "unit", "host", "payload_json"):
        _string(row[key], key, nonempty=key in (
            "tenant_id", "logical_key", "semantic_fingerprint", "source_topic", "name", "host"
        ))
    if row["identity_kind"] not in ("client", "source"):
        raise OracleError("identity_kind: unsupported")
    for key, low, high in (
        ("schema_version", 1, 2), ("generation_known", 0, 1),
        ("source_partition", 0, (1 << 31) - 1), ("source_offset", 0, I64_MAX),
        ("event_ts_ms", I64_MIN, I64_MAX), ("ingestion_ts_ms", 0, I64_MAX),
        ("written_at_ms", 0, I64_MAX)
    ):
        _int(row[key], key, low, high)
    if row["event_ts_ms"] % 1000:
        raise OracleError("event_ts_ms: M1B source timestamps have second precision")
    if bool(row["source_generation"]) != bool(row["generation_known"]):
        raise OracleError("source generation: known flag and value disagree")
    if row["generation_known"] != 1:
        raise OracleError("source generation: unknown historical incarnation")
    if row["identity_kind"] == "client":
        if (not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", row["event_id"])
                or row["logical_key"] != "client:" + row["event_id"]):
            raise OracleError("client logical identity mismatch")
    else:
        topic, generation = row["source_topic"], row["source_generation"]
        expected = (f"source:{len(topic.encode())}:{topic}:{len(generation.encode())}:"
                    f"{generation}:{row['source_partition']}:{row['source_offset']}")
        if row["logical_key"] != expected:
            raise OracleError("source logical identity mismatch")
    if type(row["value"]) not in (int, float):
        raise OracleError("value: expected finite binary64")
    try:
        row["value"] = float(row["value"])
    except (OverflowError, ValueError) as exc:
        raise OracleError("value: outside binary64 range") from exc
    if not math.isfinite(row["value"]):
        raise OracleError("value: non-finite")
    if not isinstance(row["tags"], dict) or len(row["tags"]) > 64:
        raise OracleError("tags: expected bounded map")
    for key, value in row["tags"].items():
        _string(key, "tag key")
        _string(value, "tag value")
    try:
        payload = json.loads(row["payload_json"], parse_constant=_reject_constant)
    except (json.JSONDecodeError, OracleError) as exc:
        raise OracleError("payload_json: malformed JSON") from exc
    if not isinstance(payload, dict):
        raise OracleError("payload_json: expected object")
    if row["payload_hash"]:
        if row["schema_version"] != 2 or not HASH_PATTERN.fullmatch(row["payload_hash"]):
            raise OracleError("payload_hash: unsupported domain or version")
        if row["payload_hash"] != _scalar_hash(row):
            raise OracleError("payload_hash: trusted scalar fields disagree")
        expected_fingerprint = row["payload_hash"]
    else:
        expected_fingerprint = "legacy-bytes:" + row["payload_json"]
    if row["semantic_fingerprint"] != expected_fingerprint:
        raise OracleError("semantic_fingerprint: disagrees with M1B classification")
    return row


def _validate_frontiers(raw: object) -> dict[tuple, dict]:
    if not isinstance(raw, list):
        raise OracleError("frontiers: expected list")
    found = {}
    for item in raw:
        row = _fields(item, FRONTIER_FIELDS, "frontier")
        _string(row["source_topic"], "frontier topic", nonempty=True)
        _string(row["source_generation"], "frontier generation")
        _int(row["generation_known"], "frontier generation_known", 0, 1)
        _int(row["source_partition"], "frontier partition", 0, (1 << 31) - 1)
        _int(row["committed_next_offset"], "committed frontier", -1, I64_MAX)
        _int(row["log_end_next_offset"], "log end", 0, I64_MAX)
        if row["committed_next_offset"] > row["log_end_next_offset"]:
            raise OracleError("frontier: commit exceeds log end")
        if bool(row["source_generation"]) != bool(row["generation_known"]):
            raise OracleError("frontier: generation mismatch")
        key = tuple(row[field] for field in (
            "source_topic", "source_generation", "generation_known", "source_partition"
        ))
        if key in found:
            raise OracleError("frontier: duplicate partition")
        found[key] = row
    return found


def _rollup_bytes(rows: list[dict]) -> bytes:
    encoded = []
    for row in rows:
        key = _row_key_bytes(row)
        measure = struct.pack(">Q", row["count"])
        measure += b"".join(struct.pack(">d", float.fromhex(row[field]))
                            for field in ("sum_hex", "min_hex", "max_hex", "average_hex"))
        encoded.append((_row_sort_key(row), key + measure))
    encoded.sort(key=lambda item: item[0])
    return b"m1c.rollup.v1\0" + struct.pack(">Q", len(encoded)) + b"".join(item[1] for item in encoded)


def _row_key_bytes(row: dict) -> bytes:
    key = b"".join(_text(row[field]) for field in ("tenant_id", "name", "unit", "host"))
    key += struct.pack(">I", len(row["tag_dimensions"]))
    for name, value in row["tag_dimensions"]:
        key += _text(name) + (b"\0" if value is None else b"\1" + _text(value))
    key += (b"\1" if row["window"] == "hour" else b"\2")
    return key + struct.pack(">q", row["start_ms"])


def _row_sort_key(row: dict) -> tuple:
    return (
        *(row[field].encode("utf-8") for field in ("tenant_id", "name", "unit", "host")),
        tuple((name.encode("utf-8"), value is not None,
               b"" if value is None else value.encode("utf-8"))
              for name, value in row["tag_dimensions"]),
        1 if row["window"] == "hour" else 2, row["start_ms"]
    )


def evaluate(snapshot: object) -> dict:
    root = _fields(snapshot, frozenset((
        "snapshot_version sealed tenant_scope window dimension_tags frontiers attempts manifest"
    ).split()), "snapshot")
    if type(root["snapshot_version"]) is not int or root["snapshot_version"] != 1:
        raise OracleError("snapshot_version: unsupported")
    if root["sealed"] is not True:
        raise OracleError("snapshot: not sealed")
    tenants = root["tenant_scope"]
    if not isinstance(tenants, list) or not tenants or len(tenants) > 64:
        raise OracleError("tenant_scope: expected bounded nonempty list")
    for tenant in tenants:
        _string(tenant, "tenant_scope item", nonempty=True)
    if tenants != sorted(set(tenants), key=lambda x: x.encode()):
        raise OracleError("tenant_scope: require unique byte ordering")
    window = _fields(root["window"], frozenset(("start_ms", "end_ms")), "window")
    start = _int(window["start_ms"], "window start", I64_MIN, I64_MAX)
    end = _int(window["end_ms"], "window end", I64_MIN, I64_MAX)
    if start >= end:
        raise OracleError("window: empty or reversed range")
    dimensions = root["dimension_tags"]
    if not isinstance(dimensions, list) or len(dimensions) > 16:
        raise OracleError("dimension_tags: expected bounded list")
    for name in dimensions:
        _string(name, "dimension tag", nonempty=True)
    if dimensions != sorted(set(dimensions), key=lambda x: x.encode()):
        raise OracleError("dimension_tags: require unique byte ordering")
    frontiers = _validate_frontiers(root["frontiers"])
    raw_attempts = root["attempts"]
    if not isinstance(raw_attempts, list) or len(raw_attempts) > MAX_ATTEMPTS:
        raise OracleError("attempts: expected bounded list")
    attempts = [_validate_attempt(raw) for raw in raw_attempts]
    ids = [row["attempt_row_id"] for row in attempts]
    if len(set(ids)) != len(ids):
        raise OracleError("attempts: duplicate physical row ID")
    physical = sorted(attempts, key=lambda row: row["attempt_row_id"])
    physical_hash = hashlib.sha256(b"m1c.attempts.v1\0" + _json_bytes(physical)).hexdigest()
    sources = {}
    coordinate_tenants = {}
    groups = defaultdict(list)
    for row in attempts:
        if row["tenant_id"] not in tenants:
            raise OracleError("attempt: tenant outside authenticated scope")
        source = _source(row)
        coordinate = source[1:]
        prior_tenant = coordinate_tenants.setdefault(coordinate, row["tenant_id"])
        if prior_tenant != row["tenant_id"]:
            raise OracleError("source coordinate: belongs to multiple tenants")
        frontier = frontiers.get(source[1:5])
        if frontier is None or row["source_offset"] >= frontier["log_end_next_offset"]:
            raise OracleError("attempt: missing source partition or beyond log end")
        semantic = {key: value for key, value in row.items()
                    if key not in ("attempt_row_id", "written_at_ms")}
        prior = sources.setdefault(source, semantic)
        if prior != semantic:
            raise OracleError("source coordinate: incompatible physical attempts")
        groups[(row["tenant_id"], row["logical_key"])].append(row)
    source_list = [_source_dict(item) for item in sorted(sources, key=_source_sort)]
    source_hash = hashlib.sha256(b"m1c.sources.v1\0" + _json_bytes(source_list)).hexdigest()
    fixture_hash = hashlib.sha256(b"m1c.fixture.v1\0" + _json_bytes({
        "snapshot_version": 1, "sealed": True, "tenant_scope": tenants,
        "window": {"start_ms": start, "end_ms": end}, "dimension_tags": dimensions,
        "frontiers": [frontiers[key] for key in sorted(frontiers)],
        "attempts": physical
    })).hexdigest()
    manifest = _fields(root["manifest"], frozenset((
        "version physical_attempt_count attempts_sha256 source_membership "
        "source_membership_sha256 fixture_sha256"
    ).split()), "manifest")
    if type(manifest["version"]) is not int or manifest["version"] != 1:
        raise OracleError("manifest: unsupported version")
    if type(manifest["physical_attempt_count"]) is not int or manifest["physical_attempt_count"] != len(attempts):
        raise OracleError("manifest: physical attempt count mismatch")
    if manifest["attempts_sha256"] != physical_hash:
        raise OracleError("manifest: physical membership checksum mismatch")
    if manifest["source_membership"] != source_list or manifest["source_membership_sha256"] != source_hash:
        raise OracleError("manifest: exact source membership mismatch")
    if manifest["fixture_sha256"] != fixture_hash:
        raise OracleError("manifest: fixture metadata checksum mismatch")
    canonical, conflicts = {}, []
    for identity, candidates in groups.items():
        if len({row["semantic_fingerprint"] for row in candidates}) > 1:
            conflicts.append(identity)
            continue
        first = candidates[0]
        semantic = (first["event_ts_ms"], first["name"], first["value"],
                    first["unit"], first["host"], first["tags"])
        for candidate in candidates[1:]:
            other = (candidate["event_ts_ms"], candidate["name"], candidate["value"],
                     candidate["unit"], candidate["host"], candidate["tags"])
            if other != semantic:
                raise OracleError("identity: same fingerprint has divergent scalar fields")
        canonical[identity] = min(candidates, key=lambda row: (
            row["source_topic"], row["source_generation"], row["source_partition"],
            row["source_offset"], row["payload_json"]
        ))
    values = defaultdict(list)
    for row in canonical.values():
        timestamp = row["event_ts_ms"]
        if not start <= timestamp < end:
            continue
        dims = tuple((name, row["tags"].get(name)) for name in dimensions)
        for kind, width in (("hour", 3_600_000), ("day", 86_400_000)):
            key = (row["tenant_id"], row["name"], row["unit"], row["host"],
                   dims, kind, timestamp // width * width)
            values[key].append(row["value"])
    output = []
    for key, numbers in values.items():
        if len(numbers) > U64_MAX:
            raise OracleError("aggregate: count overflow")
        exact = sum((Fraction(*number.as_integer_ratio()) for number in numbers), Fraction(0))
        try:
            total, average = float(exact), float(exact / len(numbers))
        except OverflowError as exc:
            raise OracleError("aggregate: binary64 overflow") from exc
        if not math.isfinite(total) or not math.isfinite(average):
            raise OracleError("aggregate: binary64 overflow")
        normalize = lambda value: (0.0 if value == 0 else value).hex()
        output.append({
            "tenant_id": key[0], "name": key[1], "unit": key[2], "host": key[3],
            "tag_dimensions": [list(item) for item in key[4]], "window": key[5],
            "start_ms": key[6], "count": len(numbers), "sum_hex": normalize(total),
            "min_hex": normalize(min(numbers)), "max_hex": normalize(max(numbers)),
            "average_hex": normalize(average)
        })
    output.sort(key=_row_sort_key)
    return {
        "oracle_version": 1, "physical_attempt_count": len(attempts),
        "source_record_count": len(source_list), "attempts_sha256": physical_hash,
        "source_membership_sha256": source_hash, "fixture_sha256": fixture_hash,
        "canonical_identities": [list(item) for item in sorted(canonical)],
        "conflicting_identities": [list(item) for item in sorted(conflicts)],
        "rows": output,
        "semantic_sha256": hashlib.sha256(_rollup_bytes(output)).hexdigest()
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--expected-semantic-sha256", help="fail if output checksum differs")
    args = parser.parse_args()
    try:
        if args.snapshot.stat().st_size > MAX_BYTES:
            raise OracleError("snapshot: exceeds 8 MB fixture limit")
        raw = args.snapshot.read_bytes()
        if len(raw) > MAX_BYTES:
            raise OracleError("snapshot: exceeds 8 MB fixture limit")
        snapshot = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant)
        result = evaluate(snapshot)
        if args.expected_semantic_sha256 and result["semantic_sha256"] != args.expected_semantic_sha256:
            raise OracleError("expected semantic checksum mismatch")
    except (OSError, UnicodeError, json.JSONDecodeError, OracleError) as exc:
        print(f"M1C_ORACLE_REJECTED: {exc}", file=sys.stderr)
        return 2
    print(_json_bytes(result).decode("utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
