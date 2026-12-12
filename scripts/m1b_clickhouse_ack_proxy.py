#!/usr/bin/env python3
"""One-shot local fault proxy: persist a ledger INSERT, then lose its HTTP reply.

Task fixture only. Listen on loopback; forward to a task-owned ClickHouse port.
"""
import argparse
import hashlib
import http.client
import json
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument('--listen-port', type=int, required=True)
p.add_argument('--upstream-port', type=int, required=True)
p.add_argument('--evidence', type=Path, required=True)
p.add_argument('--ready-file', type=Path)
a = p.parse_args()
lost = False

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *_):
        pass

    def do_GET(self):
        self.forward()

    def do_POST(self):
        self.forward()

    def forward(self):
        global lost
        if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
            parts = []
            while True:
                size = int(self.rfile.readline().split(b';', 1)[0], 16)
                if size == 0:
                    while self.rfile.readline() not in (b'\r\n', b'\n'):
                        pass
                    break
                parts.append(self.rfile.read(size))
                self.rfile.read(2)
            body = b''.join(parts)
        else:
            body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ('host', 'content-length', 'transfer-encoding', 'connection')}
        upstream = http.client.HTTPConnection('127.0.0.1', a.upstream_port, timeout=15)
        upstream.request(self.command, self.path, body, headers)
        response = upstream.getresponse()
        data = response.read()
        ledger = b'metric_event_attempts_v2' in body or 'metric_event_attempts_v2' in self.path
        event = {'ledger': ledger, 'request_bytes': len(body),
                 'request_sha256': hashlib.sha256(body).hexdigest(),
                 'upstream_status': response.status, 'reply_lost': False}
        if ledger and response.status == 200 and not lost:
            lost = True
            event['reply_lost'] = True
            with a.evidence.open('a') as out:
                out.write(json.dumps(event) + '\n')
            self.connection.shutdown(socket.SHUT_RDWR)
            self.connection.close()
        else:
            self.send_response(response.status)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            with a.evidence.open('a') as out:
                out.write(json.dumps(event) + '\n')
        upstream.close()

server = ThreadingHTTPServer(('127.0.0.1', a.listen_port), Handler)
if a.ready_file:
    a.ready_file.write_text('bound\n')
server.serve_forever()
