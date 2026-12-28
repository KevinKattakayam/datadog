"""Hand-specified offline M1C fixtures; no production reducer or database."""

import copy
import hashlib
import json
import math
from pathlib import Path
import random
import struct
import sys
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).parent))
from m1c_reference import OracleError, evaluate


def fixture_hash(row):
    """Fixture-side interpretation of scalar-v2, independent of the oracle."""
    def field(value):
        raw = value.encode("utf-8")
        return len(raw).to_bytes(4, "big") + raw
    raw = b"dop.scalar.v2\0"
    raw += b"".join(field(row[key]) for key in ("tenant_id", "name", "host", "unit"))
    # event_ts_ms is seconds * 1000 in the stored M1B ledger.
    raw += (row["event_ts_ms"] // 1000).to_bytes(8, "big", signed=True)
    raw += struct.pack(">d", 0.0 if row["value"] == 0 else row["value"])
    raw += len(row["tags"]).to_bytes(4, "big")
    for key in sorted(row["tags"], key=lambda item: item.encode()):
        raw += field(key) + field(row["tags"][key])
    return "sha256:scalar-v2:" + hashlib.sha256(raw).hexdigest()


def attempt(number, event_id="a", value=1.0, *, tenant="tenant-a", offset=None,
            generation="g1", timestamp=0, name="cpu", unit="1", host="h",
            tags=None, kind="client", topic="metrics.raw"):
    offset = number - 1 if offset is None else offset
    row = {
        "attempt_row_id": str(uuid.UUID(int=number)), "tenant_id": tenant,
        "logical_key": "", "identity_kind": kind, "event_id": event_id,
        "semantic_fingerprint": "", "payload_hash": "", "schema_version": 2,
        "source_topic": topic, "source_generation": generation,
        "generation_known": 1, "source_partition": 0, "source_offset": offset,
        "event_ts_ms": timestamp, "ingestion_ts_ms": 1000, "name": name,
        "value": float(value), "unit": unit, "host": host, "tags": tags or {},
        "payload_json": json.dumps({"id": event_id, "value": value}, separators=(",", ":")),
        "written_at_ms": number
    }
    if kind == "client":
        row["logical_key"] = "client:" + event_id
        row["payload_hash"] = fixture_hash(row)
        row["semantic_fingerprint"] = row["payload_hash"]
    else:
        row["event_id"] = ""
        row["schema_version"] = 1
        row["logical_key"] = (f"source:{len(topic.encode())}:{topic}:"
                              f"{len(generation.encode())}:{generation}:0:{offset}")
        row["semantic_fingerprint"] = "legacy-bytes:" + row["payload_json"]
    return row


def sealed(rows, *, tenants=None, start=-1000, end=86_400_000, dimensions=(),
           committed=None):
    rows = copy.deepcopy(rows)
    tenants = sorted(tenants or {row["tenant_id"] for row in rows} or {"tenant-a"})
    sources = [dict(zip((
        "tenant_id", "source_topic", "source_generation", "generation_known",
        "source_partition", "source_offset"
    ), key)) for key in sorted({(
        r["tenant_id"], r["source_topic"], r["source_generation"],
        r["generation_known"], r["source_partition"], r["source_offset"]
    ) for r in rows})]
    parts = {}
    for row in rows:
        key = (row["source_topic"], row["source_generation"],
               row["generation_known"], row["source_partition"])
        parts[key] = max(parts.get(key, 0), row["source_offset"] + 1)
    frontiers = [{
        "source_topic": key[0], "source_generation": key[1],
        "generation_known": key[2], "source_partition": key[3],
        "committed_next_offset": (end_offset if committed is None else committed),
        "log_end_next_offset": end_offset
    } for key, end_offset in sorted(parts.items())]
    compact = lambda value: json.dumps(value, sort_keys=True, ensure_ascii=False,
                                       separators=(",", ":"), allow_nan=False).encode()
    attempts_hash = hashlib.sha256(b"m1c.attempts.v1\0" + compact(sorted(
        rows, key=lambda row: row["attempt_row_id"]))).hexdigest()
    source_hash = hashlib.sha256(b"m1c.sources.v1\0" + compact(sources)).hexdigest()
    fixture_hash = hashlib.sha256(b"m1c.fixture.v1\0" + compact({
        "snapshot_version": 1, "sealed": True, "tenant_scope": tenants,
        "window": {"start_ms": start, "end_ms": end},
        "dimension_tags": list(dimensions), "frontiers": frontiers,
        "attempts": sorted(rows, key=lambda row: row["attempt_row_id"])
    })).hexdigest()
    return {
        "snapshot_version": 1, "sealed": True, "tenant_scope": tenants,
        "window": {"start_ms": start, "end_ms": end},
        "dimension_tags": list(dimensions), "frontiers": frontiers, "attempts": rows,
        "manifest": {"version": 1, "physical_attempt_count": len(rows),
                     "attempts_sha256": attempts_hash, "source_membership": sources,
                     "source_membership_sha256": source_hash,
                     "fixture_sha256": fixture_hash}
    }


def expected(tenant="tenant-a", *, name="cpu", unit="1", host="h", window="hour",
             start=0, count=1, total=1.0, low=1.0, high=1.0, average=1.0,
             dimensions=()):
    return {
        "tenant_id": tenant, "name": name, "unit": unit, "host": host,
        "tag_dimensions": [list(pair) for pair in dimensions], "window": window,
        "start_ms": start, "count": count, "sum_hex": float(total).hex(),
        "min_hex": float(low).hex(), "max_hex": float(high).hex(),
        "average_hex": float(average).hex()
    }


class M1CReferenceFixtures(unittest.TestCase):
    def assert_rejects(self, snapshot, part):
        with self.assertRaisesRegex(OracleError, part):
            evaluate(snapshot)

    def test_unique_events_and_hand_calculated_hour_day(self):
        rows = [attempt(i, str(i), float(i), offset=i - 1) for i in (1, 2, 3)]
        result = evaluate(sealed(rows))
        self.assertEqual(result["rows"], [
            expected(count=3, total=6, low=1, high=3, average=2),
            expected(window="day", count=3, total=6, low=1, high=3, average=2)
        ])
        self.assertEqual((result["physical_attempt_count"], result["source_record_count"]), (3, 3))
        self.assertEqual(result["canonical_identities"],
                         [["tenant-a", "client:1"], ["tenant-a", "client:2"],
                          ["tenant-a", "client:3"]])

    def test_documented_scalar_v2_golden_hash(self):
        row = attempt(1, "event:basic", 1, tenant="t1", timestamp=1_700_000_000_000,
                      name="cpu.usage", unit="", host="web-01")
        self.assertEqual(row["payload_hash"],
                         "sha256:scalar-v2:8ede778dc1e378a32110340048cdd58eb090c2176050b3626c395f149eacde3b")
        result = evaluate(sealed([row], tenants=["t1"],
                                 start=1_700_000_000_000, end=1_700_000_001_000))
        self.assertEqual(len(result["rows"]), 2)

    def test_single_value_checksum_against_hand_encoded_rows(self):
        result = evaluate(sealed([attempt(1)]))
        text_field = lambda value: len(value.encode()).to_bytes(4, "big") + value.encode()
        group = b"".join(text_field(value) for value in ("tenant-a", "cpu", "1", "h"))
        group += bytes(4)  # no configured tag dimensions
        measures = (1).to_bytes(8, "big") + struct.pack(">d", 1.0) * 4
        hour = group + b"\x01" + (0).to_bytes(8, "big", signed=True) + measures
        day = group + b"\x02" + (0).to_bytes(8, "big", signed=True) + measures
        manually_encoded = b"m1c.rollup.v1\0" + (2).to_bytes(8, "big") + hour + day
        self.assertEqual(result["semantic_sha256"],
                         hashlib.sha256(manually_encoded).hexdigest())

    def test_physical_retry_new_source_and_repeated_replay(self):
        first = attempt(1, offset=0)
        duplicate = copy.deepcopy(first)
        duplicate["attempt_row_id"] = str(uuid.UUID(int=2))
        duplicate["written_at_ms"] = 2
        new_source = attempt(3, offset=1)
        replay = copy.deepcopy(new_source)
        replay["attempt_row_id"] = str(uuid.UUID(int=4))
        replay["written_at_ms"] = 4
        baseline = evaluate(sealed([first], committed=0))
        retry = evaluate(sealed([first, duplicate], committed=0))
        multi = evaluate(sealed([first, duplicate, new_source, replay], committed=0))
        self.assertEqual(baseline["rows"], retry["rows"])
        self.assertEqual(retry["rows"], multi["rows"])
        self.assertEqual([baseline["source_record_count"], retry["source_record_count"],
                          multi["source_record_count"]], [1, 1, 2])
        self.assertEqual([baseline["physical_attempt_count"], retry["physical_attempt_count"],
                          multi["physical_attempt_count"]], [1, 2, 4])
        self.assertEqual(len({baseline["semantic_sha256"], retry["semantic_sha256"],
                              multi["semantic_sha256"]}), 1)
        self.assertNotEqual(baseline["attempts_sha256"], retry["attempts_sha256"])

    def test_late_conflict_is_new_revision_not_mutation(self):
        original = attempt(1, "same", 2, offset=0)
        a = sealed([original])
        before = evaluate(a)
        conflict = attempt(2, "same", 9, offset=1, timestamp=3_600_000)
        b = sealed([original, conflict])
        after = evaluate(b)
        self.assertEqual(before["rows"], [
            expected(count=1, total=2, low=2, high=2, average=2),
            expected(window="day", count=1, total=2, low=2, high=2, average=2)
        ])
        self.assertEqual(after["rows"], [])
        self.assertEqual(after["conflicting_identities"], [["tenant-a", "client:same"]])
        self.assertEqual(evaluate(a), before)
        self.assertNotEqual(before["semantic_sha256"], after["semantic_sha256"])

    def test_after_seal_old_coordinate_retry_only_changes_later_physical_membership(self):
        first = attempt(1, offset=0)
        a = sealed([first], committed=1)
        old_result = evaluate(a)
        late = copy.deepcopy(first)
        late["attempt_row_id"] = str(uuid.UUID(int=2))
        late["written_at_ms"] = 2
        b = sealed([first, late], committed=1)
        new_result = evaluate(b)
        self.assertEqual(evaluate(a), old_result)
        self.assertEqual(new_result["source_record_count"], 1)
        self.assertEqual(new_result["physical_attempt_count"], 2)
        self.assertEqual(old_result["rows"], new_result["rows"])
        self.assertEqual(old_result["semantic_sha256"], new_result["semantic_sha256"])
        self.assertNotEqual(old_result["attempts_sha256"], new_result["attempts_sha256"])

    def test_new_event_after_seal_has_only_later_revision_effect(self):
        first = attempt(1, "first", 2, offset=0)
        snapshot_a = sealed([first], committed=1)
        result_a = evaluate(snapshot_a)
        later = attempt(2, "later", 3, offset=1)
        result_b = evaluate(sealed([first, later], committed=1))
        self.assertEqual(evaluate(snapshot_a), result_a)
        self.assertEqual(result_a["rows"], [
            expected(count=1, total=2, low=2, high=2, average=2),
            expected(window="day", count=1, total=2, low=2, high=2, average=2)
        ])
        self.assertEqual(result_b["rows"], [
            expected(count=2, total=5, low=2, high=3, average=2.5),
            expected(window="day", count=2, total=5, low=2, high=3, average=2.5)
        ])

    def test_out_of_order_utc_hour_and_day_boundaries(self):
        rows = [attempt(i, str(i), 1, timestamp=ts) for i, ts in (
            (1, -1000), (2, 0), (3, 3_599_000), (4, 3_600_000),
            (5, 86_399_000), (6, 86_400_000))]
        result = evaluate(sealed(list(reversed(rows)), start=-1000, end=86_401_000))
        self.assertEqual(result["rows"], [
            expected(start=-3_600_000),
            expected(start=0, count=2, total=2),
            expected(start=3_600_000),
            expected(start=82_800_000),
            expected(start=86_400_000),
            expected(window="day", start=-86_400_000),
            expected(window="day", start=0, count=4, total=4),
            expected(window="day", start=86_400_000)
        ])

    def test_cross_tenant_identity_and_topic_generation(self):
        rows = [attempt(1, "same", 2, tenant="tenant-a", offset=0, generation="g1"),
                attempt(2, "same", 2, tenant="tenant-a", offset=0, generation="g2"),
                attempt(3, "same", 3, tenant="tenant-b", offset=1, generation="g1")]
        result = evaluate(sealed(rows, tenants=["tenant-a", "tenant-b"]))
        self.assertEqual(result["source_record_count"], 3)
        self.assertEqual(result["canonical_identities"],
                         [["tenant-a", "client:same"], ["tenant-b", "client:same"]])
        self.assertEqual(result["rows"], [
            expected(total=2, low=2, high=2, average=2),
            expected(window="day", total=2, low=2, high=2, average=2),
            expected("tenant-b", total=3, low=3, high=3, average=3),
            expected("tenant-b", window="day", total=3, low=3, high=3, average=3)
        ])
        legacy = evaluate(sealed([attempt(4, kind="source", generation="g1", offset=4),
                                  attempt(5, kind="source", generation="g2", offset=4)]))
        self.assertEqual(len(legacy["canonical_identities"]), 2)

    def test_fractional_negative_zero_and_extreme_supported_values(self):
        rows = [attempt(1, "a", -0.0), attempt(2, "b", .1),
                attempt(3, "c", .2), attempt(4, "d", .3)]
        result = evaluate(sealed(rows))
        self.assertEqual(result["rows"], [
            expected(count=4, total=.6, low=0, high=.3, average=.15),
            expected(window="day", count=4, total=.6, low=0, high=.3, average=.15)
        ])
        extreme = sys.float_info.max
        one = evaluate(sealed([attempt(5, "large", extreme)]))
        self.assertEqual(one["rows"][0]["sum_hex"], extreme.hex())
        self.assert_rejects(sealed([attempt(6, "large-a", extreme),
                                    attempt(7, "large-b", extreme)]), "overflow")

    def test_negative_and_zero_scalar_values(self):
        rows = [attempt(1, "negative", -2), attempt(2, "zero", 0),
                attempt(3, "positive", 2)]
        self.assertEqual(evaluate(sealed(rows))["rows"], [
            expected(count=3, total=0, low=-2, high=2, average=0),
            expected(window="day", count=3, total=0, low=-2, high=2, average=0)
        ])

    def test_empty_snapshot_empty_window_and_checksum(self):
        empty = evaluate(sealed([]))
        self.assertEqual(empty["rows"], [])
        self.assertEqual(empty["semantic_sha256"], hashlib.sha256(
            b"m1c.rollup.v1\0" + bytes(8)).hexdigest())
        outside = evaluate(sealed([attempt(1, timestamp=3600_000)], start=0, end=1000))
        self.assertEqual(outside["rows"], [])
        self.assertEqual(outside["source_record_count"], 1)

    def test_tag_dimension_missing_and_empty_are_distinct(self):
        rows = [attempt(1, "missing", 1, tags={}),
                attempt(2, "empty", 2, tags={"zone": ""})]
        result = evaluate(sealed(rows, dimensions=("zone",)))
        self.assertEqual(result["rows"], [
            expected(dimensions=(("zone", None),)),
            expected(dimensions=(("zone", None),), window="day"),
            expected(dimensions=(("zone", ""),), total=2, low=2, high=2, average=2),
            expected(dimensions=(("zone", ""),), window="day", total=2, low=2, high=2, average=2)
        ])

    def test_permutation_and_rebuild_properties(self):
        rows = [attempt(i, str(i), i % 5 - 2, offset=i) for i in range(1, 14)]
        expected_result = evaluate(sealed(rows))
        rng = random.Random(4103)
        for _ in range(32):
            permuted = rows[:]
            rng.shuffle(permuted)
            self.assertEqual(evaluate(sealed(permuted)), expected_result)
        self.assertEqual(evaluate(sealed(rows)), expected_result)

    def test_manifest_source_and_input_rejections(self):
        base = sealed([attempt(1)])
        edits = [
            (lambda s: s["manifest"].update(physical_attempt_count=2), "physical attempt count"),
            (lambda s: s["manifest"].update(attempts_sha256="0" * 64), "physical membership"),
            (lambda s: s["manifest"].update(source_membership=[]), "source membership"),
            (lambda s: s.update(sealed=False), "not sealed"),
            (lambda s: s.update(snapshot_version=2), "snapshot_version"),
            (lambda s: s["attempts"][0].update(schema_version=3), "schema_version"),
            (lambda s: s["attempts"][0].update(tenant_id="tenant-b"), "payload_hash"),
            (lambda s: s["attempts"][0].update(payload_hash="bad"), "payload_hash"),
            (lambda s: s["attempts"][0].update(event_ts_ms=1), "second precision"),
            (lambda s: s["frontiers"][0].update(log_end_next_offset=0,
                                                 committed_next_offset=0), "beyond log end"),
            (lambda s: s["frontiers"][0].update(committed_next_offset=0),
             "fixture metadata checksum"),
            (lambda s: s["attempts"][0].update(source_generation="g2"), "source partition"),
            (lambda s: s["attempts"][0].update(source_generation="",
                                               generation_known=0), "unknown historical"),
            (lambda s: s["attempts"][0].update(payload_json="{"), "payload_json"),
            (lambda s: s["attempts"][0].update(event_id="bad id"), "client logical"),
            (lambda s: s.update(unexpected=1), "required fields"),
        ]
        for edit, reason in edits:
            with self.subTest(reason=reason):
                bad = copy.deepcopy(base)
                edit(bad)
                self.assert_rejects(bad, reason)
        self.assert_rejects(sealed([attempt(2, tenant="tenant-b")],
                                   tenants=["tenant-a"]), "tenant outside")
        duplicate = copy.deepcopy(base)
        duplicate["attempts"].append(copy.deepcopy(duplicate["attempts"][0]))
        self.assert_rejects(duplicate, "duplicate physical")

    def test_incompatible_same_source_and_malformed_value(self):
        original = attempt(1, offset=0)
        changed = attempt(2, "different", 2, offset=0)
        self.assert_rejects(sealed([original, changed]), "incompatible physical")
        cross_tenant_same_coordinate = attempt(2, tenant="tenant-b", offset=0)
        self.assert_rejects(sealed([original, cross_tenant_same_coordinate],
                                   tenants=["tenant-a", "tenant-b"]), "multiple tenants")
        bad = sealed([attempt(1)])
        bad["attempts"][0]["value"] = math.inf
        self.assert_rejects(bad, "non-finite")


if __name__ == "__main__":
    unittest.main()
