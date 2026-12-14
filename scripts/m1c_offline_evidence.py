#!/usr/bin/env python3
"""Emit bounded synthetic C1 evidence after the independent oracle suite runs."""

import copy
import json
from pathlib import Path
import sys
import uuid

from m1c_reference import evaluate
from test_m1c_reference import attempt, expected, sealed


def require(condition, message):
    if not condition:
        raise ValueError(message)


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: m1c_offline_evidence.py OUTPUT_DIR", file=sys.stderr)
        return 2
    directory = Path(sys.argv[1])
    directory.mkdir(parents=True, exist_ok=True)

    baseline = evaluate(sealed([attempt(i, str(i), i) for i in (1, 2, 3)]))
    require(baseline["rows"] == [
        expected(count=3, total=6, low=1, high=3, average=2),
        expected(window="day", count=3, total=6, low=1, high=3, average=2)
    ], "baseline hand-calculated aggregate mismatch")
    require(baseline["canonical_identities"] == [
        ["tenant-a", "client:1"], ["tenant-a", "client:2"],
        ["tenant-a", "client:3"]
    ], "baseline canonical membership mismatch")

    first = attempt(1, "replay", 2, offset=0)
    retry = copy.deepcopy(first)
    retry["attempt_row_id"] = str(uuid.UUID(int=2))
    retry["written_at_ms"] = 2
    replay_a = evaluate(sealed([first], committed=0))
    replay_b = evaluate(sealed([first, retry], committed=0))
    require((replay_a["physical_attempt_count"], replay_b["physical_attempt_count"]) == (1, 2),
            "physical replay count mismatch")
    require(replay_a["source_record_count"] == replay_b["source_record_count"] == 1,
            "source replay membership mismatch")
    require(replay_a["source_membership_sha256"] == replay_b["source_membership_sha256"]
            and replay_a["attempts_sha256"] != replay_b["attempts_sha256"],
            "physical and source membership digests disagree")
    require(replay_a["semantic_sha256"] == replay_b["semantic_sha256"],
            "replay changed authoritative checksum")

    conflict = attempt(2, "replay", 9, offset=1, timestamp=3_600_000)
    conflict_b = evaluate(sealed([first, conflict], committed=0))
    require(conflict_b["rows"] == [] and conflict_b["conflicting_identities"] == [
        ["tenant-a", "client:replay"]
    ], "late conflict retained a canonical effect")
    require(replay_a["rows"] == [
        expected(total=2, low=2, high=2, average=2),
        expected(window="day", total=2, low=2, high=2, average=2)
    ], "earlier as-of revision changed")

    samples = {
        "baseline": baseline, "physical-retry-before": replay_a,
        "physical-retry-after": replay_b, "late-conflict-after": conflict_b
    }
    for name, result in samples.items():
        (directory / f"{name}.json").write_text(
            json.dumps(result, sort_keys=True, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8"
        )
    (directory / "assertions.txt").write_text(
        "baseline=PASS\ncanonical-membership=PASS\nphysical-retry=PASS\n"
        "source-membership=PASS\nphysical-source-digests=PASS\n"
        "replay-semantic-checksum=PASS\nlate-conflict=PASS\n"
        "historical-as-of=PASS\n", encoding="utf-8"
    )
    print("M1C representative evidence: 8/8 assertions passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
