#!/usr/bin/env python3
"""Small pinned-ClickHouse C2 fixture inputs and independent C1 comparison."""

import copy
import json
from pathlib import Path
import sys
import uuid

from m1c_reference import evaluate
from m1c_snapshot_export import verify
from test_m1c_reference import attempt, expected, sealed


def inputs():
    first = attempt(1, "stable", 1, offset=0)
    retry = copy.deepcopy(first)
    retry["attempt_row_id"] = str(uuid.UUID(int=5))
    second_source = attempt(2, "stable", 1, generation="g2", offset=0)
    late = attempt(3, "late", 2, offset=1)
    other = attempt(4, "stable", 3, tenant="tenant-b", offset=2)
    conflict = attempt(6, "late", 4, offset=3, timestamp=3_600_000)
    older_retry = copy.deepcopy(first)
    older_retry["attempt_row_id"] = str(uuid.UUID(int=7))
    return [first, retry, second_source, late, other], [conflict, older_retry]


def rows_at(path):
    manifest = verify(path)
    rows = []
    for chunk in manifest["semantic"]["chunks"]:
        rows.extend(json.loads(line) for line in (path / chunk["path"]).read_text().splitlines())
    return rows, manifest


def validate(first_path, second_path):
    first, added = inputs()
    expected_sets = ((first, 5, 4, 3, 0), (first + added, 7, 5, 2, 1))
    expected_output = (
        [expected(count=2, total=3, low=1, high=2, average=1.5),
         expected(window="day", count=2, total=3, low=1, high=2, average=1.5),
         expected("tenant-b", total=3, low=3, high=3, average=3),
         expected("tenant-b", window="day", total=3, low=3, high=3, average=3)],
        [expected(), expected(window="day"),
         expected("tenant-b", total=3, low=3, high=3, average=3),
         expected("tenant-b", window="day", total=3, low=3, high=3, average=3)])
    summaries = []
    for path, (source, attempts, sources, canonical, conflicts), output in zip(
            (first_path, second_path), expected_sets, expected_output):
        rows, manifest = rows_at(path)
        by_uuid = {row["attempt_row_id"]: row for row in rows}
        assert len(by_uuid) == attempts == len(rows)
        for original in source:
            actual = by_uuid[original["attempt_row_id"]]
            for key, value in original.items():
                if key != "written_at_ms":
                    assert actual[key] == value, (key, actual[key], value)
            assert actual["payload_json"].encode() == original["payload_json"].encode()
        semantic = manifest["semantic"]
        assert semantic["physical_attempt_count"] == attempts
        assert semantic["sources"]["count"] == sources
        assert semantic["canonical"]["count"] == canonical
        assert semantic["conflicts"]["count"] == conflicts
        assert manifest["execution"]["broker_frontiers_observed"] is False
        assert semantic["broker_frontiers"] == []
        # C1's fixture helper supplies synthetic frontiers only to validate the
        # offline oracle; these are never presented as broker observations.
        oracle = evaluate(sealed(rows, tenants=["tenant-a", "tenant-b"],
                                 start=0, end=3_600_000, committed=0))
        assert oracle["rows"] == output, oracle["rows"]
        summaries.append({"snapshot_id": manifest["snapshot_id"], "attempts": attempts,
                          "sources": sources, "canonical": canonical,
                          "conflicts": conflicts,
                          "oracle_semantic_checksum": oracle["semantic_sha256"]})
    assert summaries[0]["snapshot_id"] != summaries[1]["snapshot_id"]
    assert verify(first_path)["snapshot_id"] == summaries[0]["snapshot_id"]
    return summaries


def main():
    if sys.argv[1] == "seed":
        root = Path(sys.argv[2])
        root.mkdir(parents=True, exist_ok=True)
        for name, rows in zip(("initial", "late"), inputs()):
            with (root / (name + ".jsonl")).open("w") as handle:
                for row in rows:
                    stored = {key: value for key, value in row.items() if key != "written_at_ms"}
                    handle.write(json.dumps(stored, sort_keys=True, separators=(",", ":")) + "\n")
        return
    if sys.argv[1] == "validate":
        summaries = validate(Path(sys.argv[2]), Path(sys.argv[3]))
        Path(sys.argv[4]).write_text(json.dumps(summaries, indent=2, sort_keys=True) + "\n")
        return
    raise SystemExit("usage: m1c_snapshot_fixture.py seed DIR | validate A B OUT")


if __name__ == "__main__":
    main()
