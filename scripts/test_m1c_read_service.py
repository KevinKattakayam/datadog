"""C6 host-only read contract checks; pinned database/broker gates are separate."""

import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
import m1c_read_service as read
from m1c_publication import scope_id


WINDOW = {"start_ms": 0, "end_ms": 3_600_000}


def query(mode="latest_as_of", revision=None, **changes):
    value = {"mode": mode, "revision": revision, **WINDOW, "window_kind": "hour",
             "metric": "m", "unit": None, "host": None, "dimension_tags": [], "tag_values": {}}
    value.update(changes)
    return value


class FakeClient:
    def query(self, _sql):
        return b"tenant_tenanta_ro\n"


class ReadTests(unittest.TestCase):
    def test_default_disabled_before_database_access(self):
        with patch.object(sys, "argv", ["reader", "--container", "m1c-c5-ci.ABC123-ch",
                                        "--auth-file", "/absent"]), patch.dict("os.environ", {}, clear=True):
            self.assertEqual(read.main(), 2)

    def test_token_registry_and_authentication_reject_missing_wrong_and_bad_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "auth.json"
            token = "a" * 32
            data = {"version": 1, "principals": [{"principal": "tenant_tenanta_ro",
                    "tenant_id": "tenant-a", "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
                    "password_path": "/task/m1c/alpha.password"}]}
            path.write_text(json.dumps(data))
            path.chmod(0o600)
            registry = read.credentials(path)
            for header in (None, "Bearer invalid", "Bearer " + "b" * 32):
                with self.assertRaises(read.ReadError) as error:
                    read.authenticate(header, registry, "m1c-c5-ci.ABC123-ch")
                self.assertEqual(error.exception.code, "UNAUTHORIZED")
            with patch.object(read, "Client", return_value=FakeClient()):
                self.assertEqual(read.authenticate("Bearer " + token, registry,
                                                   "m1c-c5-ci.ABC123-ch"),
                                 ("tenant_tenanta_ro", "tenant-a"))
            path.chmod(0o644)
            with self.assertRaisesRegex(read.ReadError, "CONFIG_UNAVAILABLE"):
                read.credentials(path)

    def test_request_bounds_and_tenant_override_rejection(self):
        self.assertEqual(read.request_fields(query()), query())
        bad = [query(tenant_id="tenant-b"), query(mode="historical"),
               query(mode="current", revision=1), query(start_ms=3, end_ms=2),
               query(end_ms=32 * 86_400_000), query(dimension_tags=["z", "a"]),
               query(dimension_tags=["zone"], tag_values={"other": "x"}),
               query(window_kind="week")]
        for item in bad:
            with self.subTest(item=item), self.assertRaises(read.ReadError):
                read.request_fields(item)

    def test_exact_filters_keep_missing_distinct_from_empty(self):
        rows = [{"tenant_id": "tenant-a", "window": "hour", "name": "m", "unit": "1",
                 "host": "h", "tag_dimensions": [["zone", None]]},
                {"tenant_id": "tenant-a", "window": "hour", "name": "m", "unit": "1",
                 "host": "h", "tag_dimensions": [["zone", ""]]}]
        self.assertEqual(read.filter_rows(rows, query(dimension_tags=["zone"],
                                                      tag_values={"zone": None})), rows[:1])
        self.assertEqual(read.filter_rows(rows, query(dimension_tags=["zone"],
                                                      tag_values={"zone": ""})), rows[1:])
        self.assertEqual(read.filter_rows(rows, query(metric="other")), [])

    def fixture(self):
        envelope = {"tenant_scope": ["tenant-a", "tenant-b"], "window": WINDOW,
                    "dimensions": [], "snapshot_id": "s", "broker_frontiers": [{}]}
        scope = scope_id(envelope)
        body = {"scope": {key: envelope[key] for key in ("tenant_scope", "window", "dimensions")}}
        marker = {"scope_id": scope, "revision": 2, "publication_id": "p2",
                  "rebuild_id": "b2", "record_json": json.dumps(body)}
        row = {"tenant_id": "tenant-a", "window": "hour", "name": "m", "unit": "1",
               "host": "h", "tag_dimensions": [], "sum_bits": "4000000000000000"}
        pinned = {"revision": 2, "rebuild_id": "b2", "snapshot_id": "s", "rows": [row]}
        return scope, marker, pinned, envelope

    def test_latest_and_historical_pin_one_revision_without_scope_leak(self):
        scope, marker, pinned, envelope = self.fixture()
        service = read.ReadService("m1c-c5-ci.ABC123-ch", Path("/private"))
        with patch.object(read, "credentials", return_value=[]), patch.object(read, "authenticate", return_value=("tenant_tenanta_ro", "tenant-a")), \
             patch.object(read, "Client", return_value=FakeClient()), patch.object(read, "markers", return_value=[marker]), \
             patch.object(read, "read_revision", return_value=pinned) as selected, \
             patch.object(read, "stored_rebuild", return_value={"envelope": envelope}):
            result = service.query(query(), "Bearer " + "a" * 32)
            self.assertEqual(result["revision"], 2)
            self.assertTrue(result["as_of"])
            self.assertNotIn("scope_id", result)
            self.assertNotIn("snapshot_id", result)
            self.assertEqual(result["rows"], pinned["rows"])
            self.assertEqual(selected.call_args.args[2:], (2, "tenant-a"))
            service.query(query("historical", 1), "Bearer " + "a" * 32)
            self.assertEqual(selected.call_args.args[2:], (1, "tenant-a"))
            with self.assertRaisesRegex(read.ReadError, "NOT_FOUND"):
                service.query(query(start_ms=3_600_000, end_ms=7_200_000), "Bearer " + "a" * 32)

    def test_current_unavailable_stale_and_pinned_publication_change(self):
        _, marker, pinned, envelope = self.fixture()
        service = read.ReadService("m1c-c5-ci.ABC123-ch", Path("/private"))
        with patch.object(read, "credentials", return_value=[]), patch.object(read, "authenticate", return_value=("tenant_tenanta_ro", "tenant-a")), \
             patch.object(read, "Client", return_value=FakeClient()), patch.object(read, "markers", return_value=[marker]), \
             patch.object(read, "read_revision", return_value=pinned), \
             patch.object(read, "stored_rebuild", return_value={"envelope": envelope}):
            with self.assertRaisesRegex(read.ReadError, "CURRENT_UNAVAILABLE"):
                service.query(query("current"), "Bearer " + "a" * 32)
        with patch.object(read, "credentials", return_value=[]), patch.object(read, "authenticate", return_value=("tenant_tenanta_ro", "tenant-a")), \
             patch.object(read, "Client", return_value=FakeClient()), patch.object(read, "markers", side_effect=[[marker], [{**marker, "publication_id": "p3"}]]), \
             patch.object(read, "read_revision", return_value=pinned), \
             patch.object(read, "stored_rebuild", return_value={"envelope": envelope}), \
             patch.object(service, "_fresh", return_value={"state": "verified_at_observation"}):
            with self.assertRaisesRegex(read.ReadError, "REVISION_CHANGED"):
                service.query(query("current"), "Bearer " + "a" * 32)

    def test_current_capture_compares_exact_snapshot_and_broker_observation(self):
        with tempfile.TemporaryDirectory() as directory:
            task = Path(directory)
            original = task / "exports" / "snapshot-s"
            original.mkdir(parents=True)
            (original / "manifest.json").write_bytes(b"sealed\n")
            (task / "host-process-registered.tsv").write_text("123\t" + str(task / "processor-a-status.json") + "\n")
            envelope = {"snapshot_id": "s", "broker_frontiers": [{"log_end_next_offset": 1}],
                        "c2_manifest_sha256": hashlib.sha256(b"sealed\n").hexdigest()}
            sealed = {"execution": {"kind": "broker-quiet-v1"},
                      "semantic": {"tenant_scope": ["tenant-a"], "window": WINDOW,
                                   "source_revision": "rev", "broker_frontiers": envelope["broker_frontiers"]}}
            candidate = {"snapshot_id": "s", "semantic": {"broker_frontiers": envelope["broker_frontiers"]}}
            guard = type("Guard", (), {"frontiers": lambda _self: envelope["broker_frontiers"]})()
            service = read.ReadService("m1c-c5-ci.ABC123-ch", task / "auth.json", task,
                                       Path("topicid"), Path("groupoffset"), "topic", "group")
            with patch.object(read, "verify_snapshot", side_effect=[sealed, candidate]), \
                 patch.object(read, "BrokerQuietGuard", return_value=guard), \
                 patch.object(read, "DockerScanner"), patch.object(read, "capture", return_value=original):
                result = service._fresh(envelope, {"snapshot_id": "s"})
                self.assertEqual(result["state"], "verified_at_observation")
            with patch.object(read, "verify_snapshot", side_effect=[sealed, {**candidate, "snapshot_id": "changed"}]), \
                 patch.object(read, "BrokerQuietGuard", return_value=guard), \
                 patch.object(read, "DockerScanner"), patch.object(read, "capture", return_value=original):
                with self.assertRaisesRegex(read.ReadError, "STALE_REVISION"):
                    service._fresh(envelope, {"snapshot_id": "s"})
            with patch.object(read, "verify_snapshot", side_effect=read.CaptureError("broker query failed")):
                with self.assertRaisesRegex(read.ReadError, "CURRENT_UNAVAILABLE"):
                    service._fresh(envelope, {"snapshot_id": "s"})


if __name__ == "__main__":
    unittest.main()
