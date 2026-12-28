from dataclasses import replace
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import secrets
import tempfile
import threading
import time
import unittest

import m2a2_core_response_proxy as proxy


class UpstreamHandler(BaseHTTPRequestHandler):
    received = []
    ready = threading.Event()

    def do_POST(self):
        size = int(self.headers["Content-Length"])
        body = self.rfile.read(size)
        type(self).received.append((self.path, self.headers.get("Authorization"), body))
        type(self).ready.set()
        self.send_response(200)
        self.send_header("X-Test-Response", "preserved")
        self.send_header("Content-Type", "application/octet-stream")
        self.end_headers()
        self.wfile.write(b"real-clickhouse-response\x00\xff")

    def log_message(self, *_args):
        pass


class CoreResponseProxyTests(unittest.TestCase):
    def setUp(self):
        suffix = "".join(secrets.choice("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") for _ in range(6))
        self.task_id = "m2a2-core-c3-ci." + suffix
        self.root = Path("/tmp") / self.task_id
        if self.root.exists() or self.root.is_symlink():
            self.fail("task test path already exists")
        self.root.mkdir(mode=0o700)
        marker = self.root / "task-id.txt"
        marker.write_text(self.task_id + "\n")
        marker.chmod(0o600)
        UpstreamHandler.received = []
        UpstreamHandler.ready = threading.Event()
        try:
            self.upstream = HTTPServer(("127.0.0.1", 0), UpstreamHandler)
            self.upstream_thread = threading.Thread(target=self.upstream.serve_forever, daemon=True)
            self.upstream_thread.start()
            cfg = proxy.load_config(self.task_id, self.root,
                                    f"http://127.0.0.1:{self.upstream.server_port}", 40, 1, 500)
            self.server = proxy.CoreResponseProxy(("127.0.0.1", 0), cfg)
        except PermissionError as exc:
            if hasattr(self, "upstream"):
                self.upstream.server_close()
            for item in self.root.iterdir():
                item.unlink()
            self.root.rmdir()
            self.skipTest(f"local sandbox denied loopback sockets: {exc}")
        self.server_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.server_thread.start()

    def tearDown(self):
        if hasattr(self, "server"):
            self.server.shutdown()
            self.server.server_close()
            self.server_thread.join(2)
            self.upstream.shutdown()
            self.upstream.server_close()
            self.upstream_thread.join(2)
            for item in self.root.iterdir():
                item.unlink()
            self.root.rmdir()

    def _wait_for_receipts(self, expected_count, timeout=2):
        path = self.root / "core-response-proxy.jsonl"
        deadline = time.monotonic() + timeout
        rows = []
        while time.monotonic() < deadline:
            rows = path.read_text().splitlines()
            if len(rows) >= expected_count:
                return rows
            time.sleep(0.01)
        self.fail(f"expected {expected_count} proxy receipt(s) within {timeout}s; observed {len(rows)}")

    def test_forwards_authenticated_real_request_and_preserves_response_bytes(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
        connection.request("POST", "/?query=INSERT%20INTO%20observability.metric_event_attempts_v2", b"insert-payload",
                           {"Authorization": "Basic private-test-token",
                            "Content-Type": "application/octet-stream"})
        response = connection.getresponse()
        body = response.read()
        connection.close()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.getheader("X-Test-Response"), "preserved")
        self.assertEqual(body, b"real-clickhouse-response\x00\xff")
        self.assertEqual(UpstreamHandler.received,
                         [("/?query=INSERT%20INTO%20observability.metric_event_attempts_v2",
                           "Basic private-test-token", b"insert-payload")])
        receipt = json.loads(self._wait_for_receipts(1)[0])
        self.assertEqual(receipt["result"], "forwarded")
        self.assertEqual(receipt["request_bytes"], len(b"insert-payload"))
        self.assertEqual(receipt["response_bytes"], len(body))
        self.assertEqual(receipt["configured_hold_ms"], 40)
        self.assertIs(receipt["hold_eligible"], True)
        self.assertNotIn("private-test-token", json.dumps(receipt))
        self.assertGreaterEqual(receipt["hold_completed_monotonic_ns"] - receipt["hold_started_monotonic_ns"],
                                30_000_000)

    def test_body_bytes_cannot_nominate_unrelated_insert_for_ack_loss(self):
        self.server.config = replace(self.server.config, drop_ack=True)
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
        try:
            connection.request("POST", "/?query=INSERT%20INTO%20observability.metrics",
                               b"contains INSERT and metric_event_attempts_v2")
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            response.read()
        finally:
            connection.close()
        receipt = json.loads(self._wait_for_receipts(1)[0])
        self.assertFalse(receipt["hold_eligible"])
        self.assertEqual(receipt["result"], "forwarded")

    def test_chunked_insert_reaches_upstream_before_ack_is_dropped(self):
        self.server.config = replace(self.server.config, drop_ack=True)
        target = "/?query=INSERT%20INTO%20observability.metric_event_attempts_v2"
        for attempt in range(2):
            connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
            try:
                connection.request("POST", target, iter((b"insert", b"-payload")), encode_chunked=True)
                if attempt == 0:
                    with self.assertRaises(http.client.RemoteDisconnected):
                        connection.getresponse()
                else:
                    response = connection.getresponse()
                    self.assertEqual(response.status, 200)
                    response.read()
            finally:
                connection.close()
        rows = [json.loads(line) for line in self._wait_for_receipts(2)]
        self.assertEqual([row["result"] for row in rows], ["ack_dropped", "forwarded"])
        self.assertEqual([row["upstream_status"] for row in rows], [200, 200])
        self.assertEqual(rows[0]["request_sha256"], rows[1]["request_sha256"])
        self.assertEqual([request[2] for request in UpstreamHandler.received],
                         [b"insert-payload", b"insert-payload"])

    def test_client_cancellation_during_hold_is_recorded(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
        connection.request("POST", "/?query=INSERT%20INTO%20observability.metric_event_attempts_v2", b"payload")
        self.assertTrue(UpstreamHandler.ready.wait(1))
        time.sleep(0.02)
        connection.close()
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            rows = (self.root / "core-response-proxy.jsonl").read_text().splitlines()
            if rows:
                break
            time.sleep(0.01)
        self.assertTrue(rows)
        self.assertEqual(json.loads(rows[0])["result"], "client_cancelled")

    def test_readiness_select_is_forwarded_without_consuming_registered_insert_hold(self):
        for target, body in (("/?query=SELECT%201", b"select"),
                             ("/?query=INSERT%20INTO%20observability.metric_event_attempts_v2", b"insert")):
            connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
            connection.request("POST", target, body)
            response = connection.getresponse(); response.read(); connection.close()
        rows = [json.loads(line) for line in self._wait_for_receipts(2)]
        self.assertEqual(len(rows), 2)
        self.assertEqual([row["hold_eligible"] for row in rows], [False, True])
        self.assertEqual([row["configured_hold_ms"] for row in rows], [0, 40])

class ProxyConfigurationTests(unittest.TestCase):
    def test_fault_bounds_and_task_identity_fail_closed_before_binding(self):
        suffix = "".join(secrets.choice("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") for _ in range(6))
        task = "m2a2-core-c3-ci." + suffix
        root = Path("/tmp") / task
        if root.exists() or root.is_symlink():
            self.fail("task test path already exists")
        root.mkdir(mode=0o700)
        self.addCleanup(root.rmdir)
        marker = root / "task-id.txt"
        marker.write_text(task + "\n")
        marker.chmod(0o600)
        self.addCleanup(marker.unlink)
        for args in ((task, root, "http://127.0.0.1:8123", 500, 1, 500),
                     ("m2a2-c1-steady-ci.Abc123", root, "http://127.0.0.1:8123", 10, 1, 500),
                     (task, root, "http://user:secret@127.0.0.1:8123", 10, 1, 500),
                     (task, root, "http://unrelated.example:8123", 10, 1, 500)):
            with self.assertRaises(proxy.ProxyError):
                proxy.load_config(*args)

    def test_receipt_cap_fails_closed_without_creating_an_overflow_file(self):
        with tempfile.TemporaryDirectory() as temp:
            receipt_path = Path(temp) / "receipts.jsonl"
            receipt_path.touch(mode=0o600)
            config = proxy.Config("m2a2-core-c3-ci.Def456", Path(temp), "127.0.0.1", 8123,
                                  10, 1, 500, receipt_path)
            instance = object.__new__(proxy.CoreResponseProxy)
            instance.config = config
            instance.lock = threading.Lock()
            instance.receipt_bytes = proxy.MAX_RECEIPTS
            with self.assertRaises(proxy.ProxyError):
                instance.retain({"small": True})
            self.assertEqual(receipt_path.stat().st_size, 0)

    def test_task_bound_proxy_configuration_creates_private_receipt(self):
        suffix = "".join(secrets.choice("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") for _ in range(6))
        task = "m2a2-core-c3-ci." + suffix
        root = Path("/tmp") / task
        root.mkdir(mode=0o700)
        marker = root / "task-id.txt"
        marker.write_text(task + "\n")
        marker.chmod(0o600)
        self.addCleanup(root.rmdir)
        self.addCleanup(lambda: marker.unlink(missing_ok=True))
        config = proxy.load_config(task, root, "http://127.0.0.1:8123", 10, 1, 500)
        self.addCleanup(lambda: config.receipts.unlink(missing_ok=True))
        self.assertEqual(config.task_id, task)
        self.assertTrue(config.receipts.is_file())
        self.assertEqual(config.receipts.stat().st_mode & 0o777, 0o600)


if __name__ == "__main__":
    unittest.main()
