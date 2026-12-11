#!/usr/bin/env python3
"""Compare exact SQL result rows from the isolated ledger_v2.sql fixture."""
import argparse
import json
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("canonical", type=Path)
p.add_argument("conflicts", type=Path)
p.add_argument("--replayed", action="store_true")
a = p.parse_args()

def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]

scale = 2 if a.replayed else 1
payload = '{"name":"cpu"}'
expected_canonical = {
    ("t", "client:b"): (payload, "h1", 1, 1 * scale),
    ("t", "source:3:raw:2:g1:0:5"): (payload, "", 1, 1 * scale),
    ("t", "source:3:raw:2:g2:0:5"): (payload, "", 1, 1 * scale),
    ("u", "client:a"): (payload, "h1", 1, 1 * scale),
}
actual_canonical = {
    (r["tenant_id"], r["logical_key"]): (
        r["canonical_payload_json"], r["payload_hash"],
        int(r["source_records"]), int(r["physical_writes"])
    ) for r in rows(a.canonical)
}
expected_conflicts = {
    ("t", "client:a"): (2, 4 * scale, 3),
    ("t", "client:c"): (2, 2 * scale, 2),
}
actual_conflicts = {
    (r["tenant_id"], r["logical_key"]): (
        int(r["variant_count"]), int(r["physical_writes"]), int(r["source_records"])
    ) for r in rows(a.conflicts)
}
assert actual_canonical == expected_canonical, (actual_canonical, expected_canonical)
assert actual_conflicts == expected_conflicts, (actual_conflicts, expected_conflicts)
print(f"PASS exact canonical={len(actual_canonical)} conflicts={len(actual_conflicts)} replayed={a.replayed}")
