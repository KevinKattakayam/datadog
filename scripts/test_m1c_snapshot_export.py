"""Host-only C2 snapshot lifecycle and independent C1 reconciliation tests."""

import copy
from contextlib import contextmanager
import json
from pathlib import Path
import sys
import tempfile
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).parent))
from m1c_reference import evaluate
from m1c_snapshot_export import CaptureError, capture, verify
from test_m1c_reference import attempt, expected, sealed


class Scanner:
    def __init__(self, first, second=None, *, interrupt=False):
        self.scans = [copy.deepcopy(first), copy.deepcopy(first if second is None else second)]
        self.calls = 0
        self.interrupt = interrupt

    def count(self):
        return len(self.scans[0 if self.calls < 2 else 1])

    def rows(self):
        rows = sorted(self.scans[min(self.calls, 1)], key=lambda row: (
            row["tenant_id"], row["logical_key"], row["source_topic"],
            row["source_generation"], row["source_partition"], row["source_offset"],
            row["payload_json"], row["attempt_row_id"]))
        self.calls += 1
        for index, row in enumerate(rows):
            yield copy.deepcopy(row)
            if self.interrupt and index == 0:
                raise CaptureError("injected scan interruption")


class Guard:
    def __init__(self, *, active=False, change=False):
        self.active = active
        self.change = change
        self.checks = 0
        self.boundary = {"kind": "isolated-fixture", "task_id": "test"}

    def verify(self):
        self.checks += 1
        if self.active:
            raise CaptureError("writer activity is unverified")
        if self.change and self.checks > 2:
            return {"kind": "changed", "task_id": "test"}
        return self.boundary

    @contextmanager
    def hold(self):
        if self.active:
            raise CaptureError("writer activity is unverified")
        yield self.boundary


def snapshot_rows(path):
    manifest = verify(path)
    rows = []
    for chunk in manifest["semantic"]["chunks"]:
        rows.extend(json.loads(line) for line in (path / chunk["path"]).read_text().splitlines())
    return rows, manifest


class SnapshotExportTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="m1c-snapshot-test-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / "exports"

    def export(self, rows, *, second=None, guard=None, **kwargs):
        return capture(Scanner(rows, second), guard or Guard(), self.root,
                       kwargs.pop("tenants", ["tenant-a"]), kwargs.pop("window", (0, 3_600_000)),
                       **kwargs)

    def test_unique_retry_and_distinct_source_match_independent_oracle(self):
        first = attempt(1, "same", 2, offset=0)
        retry = copy.deepcopy(first)
        retry["attempt_row_id"] = str(uuid.UUID(int=2))
        retry["written_at_ms"] = 2
        new_source = attempt(3, "same", 2, generation="g2", offset=0)
        path = self.export([first, retry, new_source], chunk_bytes=1024)
        rows, manifest = snapshot_rows(path)
        self.assertEqual(manifest["semantic"]["physical_attempt_count"], 3)
        self.assertEqual(manifest["semantic"]["sources"]["count"], 2)
        self.assertEqual(manifest["semantic"]["canonical"]["count"], 1)
        self.assertEqual(manifest["semantic"]["conflicts"]["count"], 0)
        oracle = evaluate(sealed(rows, start=0, end=3_600_000, committed=0))
        self.assertEqual(oracle["rows"], [
            expected(total=2, low=2, high=2, average=2),
            expected(window="day", total=2, low=2, high=2, average=2)
        ])
        self.assertEqual(oracle["canonical_identities"], [["tenant-a", "client:same"]])
        again = self.export([new_source, first, retry], chunk_bytes=1024)
        self.assertEqual(path, again)
        self.assertEqual(verify(path), manifest)

    def test_late_conflicts_outside_range_and_old_coordinate_retry(self):
        first = attempt(1, "kept", 1, offset=0)
        inside = attempt(2, "invalidated", 6, offset=1)
        other_tenant = attempt(3, "kept", 3, tenant="tenant-b", offset=2)
        a = self.export([first, inside, other_tenant], tenants=["tenant-a", "tenant-b"])
        original = verify(a)
        late_conflict = attempt(4, "invalidated", 8, offset=3, timestamp=3_600_000)
        old_coordinate = copy.deepcopy(first)
        old_coordinate["attempt_row_id"] = str(uuid.UUID(int=5))
        old_coordinate["written_at_ms"] = 5
        b = self.export([first, inside, other_tenant, late_conflict, old_coordinate],
                        tenants=["tenant-a", "tenant-b"])
        self.assertNotEqual(a, b)
        self.assertEqual(verify(a), original)
        rows_a, manifest_a = snapshot_rows(a)
        rows_b, manifest_b = snapshot_rows(b)
        oracle_a = evaluate(sealed(rows_a, tenants=["tenant-a", "tenant-b"],
                                   start=0, end=3_600_000, committed=0))
        oracle_b = evaluate(sealed(rows_b, tenants=["tenant-a", "tenant-b"],
                                   start=0, end=3_600_000, committed=0))
        self.assertEqual(oracle_a["rows"], [
            expected(count=2, total=7, low=1, high=6, average=3.5),
            expected(window="day", count=2, total=7, low=1, high=6, average=3.5),
            expected("tenant-b", total=3, low=3, high=3, average=3),
            expected("tenant-b", window="day", total=3, low=3, high=3, average=3)
        ])
        self.assertEqual(oracle_b["rows"], [
            expected(), expected(window="day"),
            expected("tenant-b", total=3, low=3, high=3, average=3),
            expected("tenant-b", window="day", total=3, low=3, high=3, average=3)
        ])
        self.assertEqual(manifest_a["semantic"]["sources"]["count"], 3)
        self.assertEqual(manifest_b["semantic"]["sources"]["count"], 4)
        self.assertEqual(manifest_b["semantic"]["physical_attempt_count"], 5)
        self.assertEqual(manifest_b["semantic"]["conflicts"]["count"], 1)

    def test_durable_uncommitted_source_is_included(self):
        path = self.export([attempt(1, offset=0)])
        manifest = verify(path)
        self.assertEqual(manifest["semantic"]["sources"]["count"], 1)
        self.assertEqual(manifest["semantic"]["broker_frontiers"], [])
        self.assertFalse(manifest["execution"]["broker_frontiers_observed"])

    def test_scan_mismatch_count_change_and_writer_activity_fail_closed(self):
        first = attempt(1)
        changed = attempt(2, "changed", 2, offset=1)
        with self.assertRaisesRegex(CaptureError, "scans or counts disagree"):
            self.export([first], second=[first, changed])
        self.assertTrue(list(self.root.glob(".failed-*")))
        with self.assertRaisesRegex(CaptureError, "writer activity"):
            self.export([first], guard=Guard(active=True))
        with self.assertRaisesRegex(CaptureError, "boundary changed"):
            self.export([first], guard=Guard(change=True))
        self.assertFalse(list(self.root.glob("snapshot-*")))

    def test_incompatible_source_unknown_generation_and_limits(self):
        first = attempt(1, offset=0)
        different = attempt(2, "different", 2, offset=0)
        with self.assertRaisesRegex(CaptureError, "incompatible"):
            self.export([first, different])
        unknown = copy.deepcopy(first)
        unknown["source_generation"] = ""
        unknown["generation_known"] = 0
        with self.assertRaisesRegex(CaptureError, "unknown topic generation"):
            self.export([unknown])
        with self.assertRaisesRegex(CaptureError, "row limit"):
            self.export([first, attempt(3, offset=2)], max_rows=1)
        with self.assertRaisesRegex(CaptureError, "byte budget"):
            self.export([first], max_bytes=10)

    def test_corruption_missing_chunk_and_manifest_mismatch(self):
        path = self.export([attempt(1)])
        manifest = verify(path)
        chunk = path / manifest["semantic"]["chunks"][0]["path"]
        original = chunk.read_bytes()
        chunk.write_bytes(original[:-1])
        with self.assertRaisesRegex(CaptureError, "chunk truncated or corrupt"):
            verify(path)
        chunk.write_bytes(original)
        chunk.unlink()
        with self.assertRaises(OSError):
            verify(path)

    def test_interrupted_stage_is_not_sealed_and_retry_succeeds(self):
        row = attempt(1)
        with self.assertRaisesRegex(CaptureError, "injected scan interruption"):
            capture(Scanner([row], interrupt=True), Guard(), self.root,
                    ["tenant-a"], (0, 3_600_000))
        failed = list(self.root.glob(".failed-*"))
        self.assertEqual(len(failed), 1)
        self.assertFalse((failed[0] / "manifest.json").exists())
        self.assertEqual(json.loads((failed[0] / "failure.json").read_text())["status"], "failed")
        path = self.export([row])
        self.assertEqual(verify(path)["semantic"]["physical_attempt_count"], 1)

    def test_trusted_scalar_hash_and_tenant_scope_rejected(self):
        row = attempt(1)
        altered = copy.deepcopy(row)
        altered["value"] = 99.0
        with self.assertRaisesRegex(CaptureError, "trusted scalar fields disagree"):
            self.export([altered])
        with self.assertRaisesRegex(CaptureError, "escaped tenant scope"):
            self.export([row], tenants=["tenant-b"])

    def test_manifest_identity_binds_durable_partition_inventory(self):
        path = self.export([attempt(1)])
        manifest_path = path / "manifest.json"
        original = manifest_path.read_bytes()
        manifest = json.loads(original)
        self.assertEqual(manifest["semantic"]["durable_partitions"][0]["max_durable_offset"], 0)
        manifest["semantic"]["durable_partitions"][0]["max_durable_offset"] = 9
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(CaptureError, "snapshot identity mismatch"):
            verify(path)
        manifest_path.write_bytes(original)
        self.assertEqual(verify(path)["snapshot_id"], manifest["snapshot_id"])


if __name__ == "__main__":
    unittest.main()
