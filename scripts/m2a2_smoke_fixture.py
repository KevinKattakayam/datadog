#!/usr/bin/env python3
"""Frozen M2A-2 smoke inputs and per-event HTTP acknowledgement receipts.

Host-only generation never assumes offered records were acknowledged. The
broker-backed oracle resolves actual coordinates independently.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import struct
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

SEED = b'm2a2-smoke-v1'
COUNTS = {'s0': 96, 's1': 1024}
ID = re.compile(r'm2a2:(s0|s1):[A-Za-z0-9]{6}:[0-9]{4}\Z')


def expand(label, width):
    result = ''
    for counter in range((width + 63) // 64):
        result += hashlib.sha256(SEED + b'\0' + label.encode() + b'\0' +
                                 counter.to_bytes(4, 'big')).hexdigest()
    return result[:width]


def compact(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(',', ':'), allow_nan=False).encode() + b'\n'


def semantic_hash(event, tenant):
    def field(value):
        body = value.encode('utf-8')
        return struct.pack('>I', len(body)) + body
    data = bytearray(b'dop.scalar.v2\0')
    for value in (tenant, event['name'], event['host'], event['unit']):
        data.extend(field(value))
    data.extend(struct.pack('>q', event['timestamp']))
    value = float(event['value'])
    data.extend(struct.pack('>d', 0.0 if value == 0 else value))
    data.extend(struct.pack('>I', len(event['tags'])))
    for key in sorted(event['tags'], key=lambda item: item.encode('utf-8')):
        data.extend(field(key)); data.extend(field(event['tags'][key]))
    return 'sha256:scalar-v2:' + hashlib.sha256(data).hexdigest()


def generate(mode, run, timestamp, now=None):
    if mode not in COUNTS or not re.fullmatch(r'[A-Za-z0-9]{6}', run):
        raise ValueError('invalid smoke mode or run identity')
    now = int(time.time()) if now is None else now
    if not now - 86400 < timestamp <= now + 60:
        raise ValueError('expired or future fixture timestamp')
    records = []
    for index in range(COUNTS[mode]):
        ident = f'm2a2:{mode}:{run}:{index:04d}'
        assert ID.fullmatch(ident)
        if mode == 's0':
            width = (0, 64, 192)[index // 32]
            tags = {} if width == 0 else {'shape': expand(f'{mode}:{index}', width)}
        else:
            tags = {f'shape{i}': expand(f'{mode}:{index}:{i}', 128) for i in range(8)}
        event = {'schema_version': 2, 'event_id': ident, 'name': 'm2a2.smoke.scalar',
                 'host': 'm2-smoke-host', 'unit': 'count', 'value': 1,
                 'timestamp': timestamp, 'tags': tags}
        body = compact(event)
        if len(body) > 5 << 20:
            raise ValueError('oversized ingestion request')
        records.append({'event_id': ident, 'body': body.decode(), 'bytes': len(body),
                        'sha256': hashlib.sha256(body).hexdigest(),
                        'semantic_hash': semantic_hash(event, 'tenant-a')})
    if len({r['event_id'] for r in records}) != COUNTS[mode]:
        raise ValueError('duplicate fixture identity')
    if mode == 's1' and sum(r['bytes'] for r in records) > 2 << 20:
        raise ValueError('S1 serialized source exceeds 2 MiB')
    return {'version': 1, 'seed': SEED.decode(), 'mode': mode, 'run': run,
            'timestamp': timestamp, 'tenant': 'tenant-a', 'count': COUNTS[mode],
            'serialized_bytes': sum(r['bytes'] for r in records), 'records': records}


def disposition(code, response, count=1):
    """Classify every item; an unreadable HTTP response is ambiguous."""
    if code is None or response is None:
        return ['ambiguous'] * count
    if code not in (202, 207):
        return ['retryable'] * count if code in (429, 503) else ['ambiguous'] * count
    try:
        data = json.loads(response)
        errors = {item['index']: item for item in data.get('errors', [])}
        if (type(data.get('accepted')) is not int or
                data['accepted'] + data.get('rejected', 0) + data.get('skipped', 0) != count or
                any(type(i) is not int or i < 0 or i >= count for i in errors) or
                len(errors) != data.get('rejected', 0) + data.get('skipped', 0)):
            raise ValueError('inconsistent ingestion response')
        return [('retryable' if errors[i].get('retryable') else 'rejected') if i in errors
                else 'acknowledged' for i in range(count)]
    except (ValueError, KeyError, TypeError, AttributeError):
        return ['ambiguous'] * count


def submit(manifest, header, output, *, interval=0):
    receipts = []
    start = time.monotonic()
    for index, record in enumerate(manifest['records']):
        if interval:
            delay = start + index * interval - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        code = response = None
        offered = time.monotonic_ns()
        try:
            request = Request('http://127.0.0.1:18080/ingest', data=record['body'].encode(),
                              headers={'Authorization': header.strip().split(': ', 1)[1],
                                       'Content-Type': 'application/json'}, method='POST')
            with urlopen(request, timeout=10) as result:
                code, response = result.status, result.read(65537)
        except HTTPError as exc:
            code, response = exc.code, exc.read(65537)
        except (URLError, TimeoutError, OSError):
            pass
        state = disposition(code, response)[0]
        receipts.append({'event_id': record['event_id'], 'outcome': state,
                         'http_status': code, 'response_sha256': hashlib.sha256(response).hexdigest()
                         if response is not None else None, 'offered_monotonic_ns': offered,
                         'completed_monotonic_ns': time.monotonic_ns()})
    output.write_bytes(compact({'version': 1, 'receipts': receipts}))
    return receipts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=COUNTS)
    parser.add_argument('run')
    parser.add_argument('timestamp', type=int)
    parser.add_argument('output', type=Path)
    parser.add_argument('--submit', action='store_true')
    parser.add_argument('--header', type=Path)
    parser.add_argument('--receipts', type=Path)
    args = parser.parse_args()
    manifest = generate(args.mode, args.run, args.timestamp)
    args.output.write_bytes(compact(manifest))
    if args.submit:
        if not args.header or not args.receipts:
            parser.error('submission needs header and receipts')
        receipts = submit(manifest, args.header.read_text(), args.receipts,
                          interval=0.125 if args.mode == 's0' else 0)
        if any(row['outcome'] != 'acknowledged' for row in receipts):
            raise SystemExit('smoke population not completely acknowledged')


if __name__ == '__main__':
    main()
