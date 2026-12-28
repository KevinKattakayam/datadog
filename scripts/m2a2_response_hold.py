#!/usr/bin/env python3
"""Task-only loopback diagnostic: forward one ledger INSERT, hold its real reply."""
import argparse
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time


class HoldServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, port, upstream_port, evidence, hold, ready):
        self.upstream_port, self.evidence, self.hold = upstream_port, evidence, hold
        self.ready, self.selected = ready, False
        self.lock = threading.Lock()
        super().__init__(('127.0.0.1', port), Handler)


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *_):
        pass

    def do_GET(self):
        self.forward()

    def do_POST(self):
        self.forward()

    def forward(self):
        srv = self.server
        if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
            chunks = []
            while True:
                length = int(self.rfile.readline().split(b';', 1)[0], 16)
                if length == 0:
                    while self.rfile.readline() not in (b'\r\n', b'\n'):
                        pass
                    break
                if sum(map(len, chunks)) + length > 4 << 20:
                    self.send_error(413)
                    return
                chunks.append(self.rfile.read(length))
                self.rfile.read(2)
            body = b''.join(chunks)
        else:
            length = int(self.headers.get('Content-Length', '0'))
            if length > 4 << 20:
                self.send_error(413)
                return
            body = self.rfile.read(length)
        if len(body) > 4 << 20:
            self.send_error(413)
            return
        ledger = self.command == 'POST' and (b'metric_event_attempts_v2' in body or
                 'metric_event_attempts_v2' in self.path)
        with srv.lock:
            selected = ledger and not srv.selected
            if selected:
                srv.selected = True
        event = {'selected': selected, 'ledger': ledger, 'arrival_unix_ns': time.time_ns(),
                 'request_bytes': len(body), 'request_sha256': hashlib.sha256(body).hexdigest()}
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ('host', 'content-length', 'transfer-encoding', 'connection')}
        upstream = http.client.HTTPConnection('127.0.0.1', srv.upstream_port, timeout=5)
        try:
            upstream.request(self.command, self.path, body, headers)
            response = upstream.getresponse()
            response_headers = [(key, value) for key, value in response.getheaders()
                                if key.lower() not in ('connection', 'content-length',
                                                       'transfer-encoding')]
            data = response.read((4 << 20) + 1)
            if len(data) > 4 << 20:
                raise ValueError('upstream response exceeds diagnostic bound')
            event.update(upstream_complete_unix_ns=time.time_ns(), upstream_status=response.status,
                         response_sha256=hashlib.sha256(data).hexdigest())
            if selected:
                srv.ready.write_text(json.dumps(event, sort_keys=True)+'\n')
                time.sleep(srv.hold)
            event['release_unix_ns'] = time.time_ns()
            with srv.evidence.open('a') as out:
                out.write(json.dumps(event, sort_keys=True)+'\n')
            self.send_response_only(response.status, response.reason)
            for key, value in response_headers:
                self.send_header(key, value)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        finally:
            upstream.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--listen-port', type=int, required=True)
    parser.add_argument('--upstream-port', type=int, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--ready-file', type=Path, required=True)
    parser.add_argument('--hold-seconds', type=float, default=22)
    args = parser.parse_args()
    if not 0 < args.hold_seconds <= 22 or args.listen_port == args.upstream_port:
        parser.error('invalid bounded hold')
    HoldServer(args.listen_port, args.upstream_port, args.evidence,
               args.hold_seconds, args.ready_file).serve_forever()


if __name__ == '__main__':
    main()
