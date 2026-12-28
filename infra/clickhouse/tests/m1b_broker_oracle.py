#!/usr/bin/env python3
"""Independent exact-membership oracle for the bounded one-partition M1B fixture.

Inputs are HTTP acknowledgement manifest and ClickHouse JSONEachRow exports.
No database access or production hashing code is used by this oracle.
"""
import argparse
import hashlib
import json
import struct
from pathlib import Path


def rows(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line]


def semantic_hash(payload, tenant):
    def field(s):
        b = s.encode("utf-8", errors="strict")
        return struct.pack(">I", len(b)) + b

    b = bytearray(b"dop.scalar.v2\0")
    for s in (tenant, payload["name"], payload["host"], payload.get("unit", "")):
        b.extend(field(s))
    b.extend(struct.pack(">q", payload["timestamp"]))
    v = 0.0 if payload["value"] == 0 else float(payload["value"])
    b.extend(struct.pack(">d", v))
    tags = payload.get("tags") or {}
    b.extend(struct.pack(">I", len(tags)))
    for k in sorted(tags):
        b.extend(field(k))
        b.extend(field(tags[k]))
    return "sha256:scalar-v2:" + hashlib.sha256(b).hexdigest()


p = argparse.ArgumentParser()
p.add_argument("manifest")
p.add_argument("attempts")
p.add_argument("canonical")
p.add_argument("conflicts")
a = p.parse_args()
manifest = json.loads(Path(a.manifest).read_text())
attempts, canonical, conflicts = rows(a.attempts), rows(a.canonical), rows(a.conflicts)
assert [m["http_status"] for m in manifest] == [202] * 4
source_rows = {}
for row in attempts:
    key = (row["source_partition"], int(row["source_offset"]))
    if key in source_rows:
        assert row["payload_json"] == source_rows[key]["payload_json"]
        assert row["payload_hash"] == source_rows[key]["payload_hash"]
    else:
        source_rows[key] = row
assert sorted(source_rows) == [(0, i) for i in range(5)], source_rows
sources = [source_rows[(0, i)] for i in range(5)]
legacy = sources[0]
assert (legacy["tenant_id"], legacy["identity_kind"], legacy["source_generation"]) == ("default", "source", "")
assert json.loads(legacy["payload_json"]) == {"name": "m1b.legacy", "value": 1, "timestamp": 1797000000000, "host": "m1b-host"}
for i, m in enumerate(manifest, 1):
    row, sent = sources[i], m["payload"]
    assert (row["tenant_id"], row["event_id"], row["source_generation"]) == ("tenant-a", sent["event_id"], "m1bsmall-gen-01")
    assert row["payload_hash"] == semantic_hash(sent, "tenant-a")
    stored = json.loads(row["payload_json"])
    for key in ("name", "value", "unit", "tags", "timestamp", "host"):
        assert stored[key] == sent[key], (i, key)
    assert stored["tenant_id"] == "tenant-a"  # forged input cannot win
assert sources[1]["payload_hash"] == sources[2]["payload_hash"] == sources[3]["payload_hash"]
assert sources[4]["payload_hash"] != sources[1]["payload_hash"]
assert {(r["tenant_id"], r["logical_key"]) for r in canonical} == {
    ("default", legacy["logical_key"]), ("tenant-a", "client:event:runtime-2")
}
assert {(r["tenant_id"], r["logical_key"], int(r["variant_count"]), int(r["source_records"])) for r in conflicts} == {
    ("tenant-a", "client:event:runtime-1", 2, 3)
}
print(f"PASS: 5 exact source records across {len(attempts)} physical rows, 2 canonical identities, 1 conflict, trusted tenant and independent hashes")
