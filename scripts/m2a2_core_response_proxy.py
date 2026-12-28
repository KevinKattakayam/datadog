#!/usr/bin/env python3
"""Bounded task-owned HTTP response fault for C3 rehearsals.

This proxy forwards each request once and preserves the complete upstream
status, end-to-end headers and body. A configured response delay begins only
after the upstream has completed. It does not retry writes or synthesize a
ClickHouse response. In acknowledgement-loss mode it closes the selected
connection after the upstream confirms success.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import http.client
import json
import os
from pathlib import Path
import re
import select
import signal
import socket
from socketserver import ThreadingMixIn
import threading
import time
from urllib.parse import parse_qs, urlsplit

TASK = re.compile(r"m2a2-core-(?:c2a|c2b|c3|c4)-ci\.[A-Za-z0-9]{6}\Z")
MAX_REQUEST = 4 << 20
MAX_RESPONSE = 8 << 20
MAX_RECEIPTS = 1 << 20
MAX_REQUESTS = 4096
WORKERS = 4
HOP = {"connection", "expect", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailers", "transfer-encoding", "upgrade"}


class ProxyError(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    task_id: str
    task_root: Path
    upstream_host: str
    upstream_port: int
    hold_ms: int
    hold_after: int
    timeout_ms: int
    receipts: Path
    drop_ack: bool = False


class CoreResponseProxy(ThreadingMixIn, HTTPServer):
    allow_reuse_address = False
    daemon_threads = False

    def __init__(self, address, config: Config):
        self.config = config
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.slots = threading.BoundedSemaphore(WORKERS)
        self.sequence = 0
        self.eligible_sequence = 0
        self.receipt_bytes = 0
        super().__init__(address, ProxyHandler)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()

    def next_sequence(self):
        with self.lock:
            self.sequence += 1
            if self.sequence > MAX_REQUESTS:
                raise ProxyError("request_count_cap")
            return self.sequence

    def next_eligible_sequence(self, target: str):
        # The pinned ClickHouse client puts the INSERT statement in the query
        # parameter. Arbitrary bytes in a RowBinary body cannot nominate a fault.
        queries = parse_qs(urlsplit(target).query).get("query", [])
        if len(queries) != 1 or not re.match(
                r"(?i)^\s*INSERT\s+INTO\s+(?:`?observability`?\.)?"
                r"`?metric_event_attempts_v2`?(?=\s|\(|$)", queries[0]):
            return None
        with self.lock:
            self.eligible_sequence += 1
            return self.eligible_sequence

    def retain(self, row):
        raw = (json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n").encode()
        with self.lock:
            if self.receipt_bytes + len(raw) > MAX_RECEIPTS:
                raise ProxyError("receipt_cap")
            fd = os.open(self.config.receipts, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
            try:
                os.write(fd, raw)
                os.fsync(fd)
            finally:
                os.close(fd)
            self.receipt_bytes += len(raw)


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: CoreResponseProxy

    def log_message(self, _fmt, *_args):
        # Never retain paths, authorization headers, SQL or ClickHouse errors.
        return

    def _send_small_error(self, status, code):
        body = (json.dumps({"error": code}, separators=(",", ":")) + "\n").encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        self.close_connection = True

    def _request_body(self):
        transfer = self.headers.get_all("Transfer-Encoding", [])
        lengths = self.headers.get_all("Content-Length", [])
        if transfer:
            if lengths or len(transfer) != 1 or transfer[0].lower() != "chunked":
                raise ProxyError("invalid_request_framing")
            body = bytearray()
            while True:
                line = self.rfile.readline(128)
                if not re.fullmatch(rb"[0-9a-fA-F]{1,16}\r\n", line):
                    raise ProxyError("invalid_chunk_size")
                size = int(line, 16)
                if size > MAX_REQUEST - len(body):
                    raise ProxyError("request_size_cap")
                if size == 0:
                    if self.rfile.read(2) != b"\r\n":
                        raise ProxyError("unexpected_chunk_trailers")
                    return bytes(body)
                chunk = self.rfile.read(size)
                if len(chunk) != size or self.rfile.read(2) != b"\r\n":
                    raise ProxyError("incomplete_request_body")
                body.extend(chunk)
        if not lengths and self.command == "GET":
            return b""
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,8}", lengths[0]):
            raise ProxyError("invalid_content_length")
        size = int(lengths[0])
        if size > MAX_REQUEST:
            raise ProxyError("request_size_cap")
        body = self.rfile.read(size)
        if len(body) != size:
            raise ProxyError("incomplete_request_body")
        return body

    def do_GET(self):
        self._forward()

    def do_POST(self):
        self._forward()

    def _forward(self):
        cfg = self.server.config
        started = time.monotonic_ns()
        seq = None
        eligible_seq = None
        request_body = b""
        response_body = b""
        upstream_status = None
        hold_started = None
        hold_finished = None
        upstream_completed = None
        result = "failed"
        try:
            seq = self.server.next_sequence()
            self.connection.settimeout(cfg.timeout_ms / 1000)
            request_body = self._request_body()
            if self.command == "POST":
                eligible_seq = self.server.next_eligible_sequence(self.path)
            headers = {}
            connection_tokens = {part.strip().lower() for part in
                                 self.headers.get("Connection", "").split(",")}
            for key, value in self.headers.items():
                if key.lower() not in HOP | connection_tokens | {"host", "content-length"}:
                    headers[key] = value
            headers["Content-Length"] = str(len(request_body))
            path = self.path
            if not path.startswith("/") or "\r" in path or "\n" in path:
                raise ProxyError("invalid_request_target")
            connection = http.client.HTTPConnection(cfg.upstream_host, cfg.upstream_port,
                                                    timeout=cfg.timeout_ms / 1000)
            upstream_deadline = threading.Timer(cfg.timeout_ms / 1000, connection.close)
            upstream_deadline.daemon = True
            upstream_deadline.start()
            try:
                connection.request(self.command, path, body=request_body, headers=headers)
                upstream = connection.getresponse()
                upstream_status = upstream.status
                response_headers = upstream.getheaders()
                response_body = upstream.read(MAX_RESPONSE + 1)
                if len(response_body) > MAX_RESPONSE:
                    raise ProxyError("response_size_cap")
                upstream_completed = time.monotonic_ns()
            finally:
                upstream_deadline.cancel()
                connection.close()
            if self.server.stop_event.is_set():
                raise ProxyError("proxy_stopping")
            if eligible_seq == cfg.hold_after:
                hold_started = time.monotonic_ns()
                deadline = time.monotonic() + cfg.hold_ms / 1000
                while time.monotonic() < deadline:
                    if self.server.stop_event.is_set():
                        raise ProxyError("proxy_stopping")
                    readable, _, _ = select.select([self.connection], [], [], 0.05)
                    if readable:
                        try:
                            if self.connection.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT) == b"":
                                raise ProxyError("client_cancelled")
                        except (ConnectionResetError, OSError):
                            raise ProxyError("client_cancelled")
                hold_finished = time.monotonic_ns()
                if cfg.drop_ack and upstream_status == 200:
                    result = "ack_dropped"
                    return
            self.send_response(upstream_status)
            blocked = {part.strip().lower() for key, value in response_headers
                       if key.lower() == "connection" for part in value.split(",")}
            for key, value in response_headers:
                if key.lower() not in HOP | blocked | {"content-length", "date", "server"}:
                    self.send_header(key, value)
            self.send_header("Content-Length", str(len(response_body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(response_body)
            result = "forwarded"
        except ProxyError as exc:
            result = str(exc)
            self._send_small_error(504 if result in ("proxy_stopping", "client_cancelled") else 502, result)
        except (OSError, http.client.HTTPException, TimeoutError) as exc:
            result = "upstream_" + type(exc).__name__
            self._send_small_error(502, "upstream_failure")
        finally:
            completed = time.monotonic_ns()
            if seq is not None:
                row = {"version": 1, "task_id": cfg.task_id, "sequence": seq,
                       "result": result, "request_started_monotonic_ns": started,
                       "hold_eligible": eligible_seq is not None,
                       "hold_eligible_sequence": eligible_seq,
                       "upstream_status": upstream_status,
                       "upstream_completed_monotonic_ns": upstream_completed,
                       "hold_started_monotonic_ns": hold_started,
                       "hold_completed_monotonic_ns": hold_finished,
                       "response_completed_monotonic_ns": completed,
                       "request_bytes": len(request_body),
                       "request_target_sha256": hashlib.sha256(self.path.encode()).hexdigest(),
                       "request_sha256": hashlib.sha256(request_body).hexdigest(),
                       "response_bytes": len(response_body),
                       "response_sha256": hashlib.sha256(response_body).hexdigest(),
                       "response_headers_sha256": hashlib.sha256(json.dumps(
                           [(k.lower(), v) for k, v in response_headers
                            if k.lower() not in HOP | {"content-length", "date", "server"}],
                           separators=(",", ":")).encode()).hexdigest() if upstream_status is not None else None,
                       "configured_hold_ms": cfg.hold_ms if eligible_seq == cfg.hold_after else 0}
                try:
                    self.server.retain(row)
                except (OSError, ProxyError):
                    self.server.stop_event.set()
            self.close_connection = True


def load_config(task_id: str, root: Path, upstream: str, hold_ms: int,
                hold_after: int, timeout_ms: int, drop_ack: bool = False) -> Config:
    if not TASK.fullmatch(task_id) or root != Path("/tmp") / task_id or root.is_symlink() or not root.is_dir():
        raise ProxyError("unsafe_task_identity")
    info = root.stat(follow_symlinks=False)
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ProxyError("unsafe_task_directory")
    marker = root / "task-id.txt"
    if marker.is_symlink() or not marker.is_file():
        raise ProxyError("task_marker_mismatch")
    marker_stat = marker.stat(follow_symlinks=False)
    if (marker_stat.st_uid != os.getuid() or marker_stat.st_mode & 0o077 or
            marker.read_text().strip() != task_id):
        raise ProxyError("task_marker_mismatch")
    parts = urlsplit(upstream)
    if (parts.scheme != "http" or not parts.hostname or parts.username or parts.password or
            parts.path not in ("", "/") or parts.query or parts.fragment):
        raise ProxyError("invalid_upstream")
    if parts.hostname not in ("127.0.0.1", "localhost", task_id + "-ch"):
        raise ProxyError("upstream_is_not_the_task_owned_clickhouse_endpoint")
    if (type(hold_ms) is not int or not 1 <= hold_ms <= 120_000 or
            type(hold_after) is not int or not 1 <= hold_after <= MAX_REQUESTS or
            type(timeout_ms) is not int or not hold_ms < timeout_ms <= 300_000):
        raise ProxyError("invalid_fault_bounds")
    receipts = root / "core-response-proxy.jsonl"
    fd = os.open(receipts, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    return Config(task_id, root, parts.hostname, parts.port or 80,
                  hold_ms, hold_after, timeout_ms, receipts, drop_ack)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--task-root", required=True, type=Path)
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--hold-ms", required=True, type=int)
    parser.add_argument("--hold-after", required=True, type=int)
    parser.add_argument("--request-timeout-ms", required=True, type=int)
    parser.add_argument("--drop-ack", action="store_true")
    parser.add_argument("--listen-port", required=True, type=int)
    args = parser.parse_args(argv)
    try:
        config = load_config(args.task_id, args.task_root, args.upstream,
                             args.hold_ms, args.hold_after, args.request_timeout_ms, args.drop_ack)
        if not 1 <= args.listen_port <= 65535:
            raise ProxyError("invalid_listen_port")
        server = CoreResponseProxy(("127.0.0.1", args.listen_port), config)
    except (OSError, ProxyError) as exc:
        parser.error(str(exc))
    def stop(_signum, _frame):
        server.stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        server.serve_forever(poll_interval=0.1)
    finally:
        server.stop_event.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
