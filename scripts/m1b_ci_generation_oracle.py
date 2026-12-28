#!/usr/bin/env python3
"""Independent exact membership oracle for broker UUID/recreation fixture."""
import hashlib
import json
import struct
import sys
from pathlib import Path


def semantic_hash(payload, tenant):
    def field(text):
        b = text.encode('utf-8', errors='strict')
        return struct.pack('>I', len(b)) + b
    raw = bytearray(b'dop.scalar.v2\0')
    for value in (tenant, payload['name'], payload['host'], payload.get('unit', '')):
        raw.extend(field(value))
    raw.extend(struct.pack('>q', payload['timestamp']))
    value = 0.0 if payload['value'] == 0 else float(payload['value'])
    raw.extend(struct.pack('>d', value))
    tags = payload.get('tags') or {}
    raw.extend(struct.pack('>I', len(tags)))
    for key in sorted(tags):
        raw.extend(field(key))
        raw.extend(field(tags[key]))
    return 'sha256:scalar-v2:' + hashlib.sha256(raw).hexdigest()


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def validate_forged_source(directory):
    d = Path(directory)
    payload = json.loads((d/'forged-source.json').read_text())
    source = json.loads((d/'input.json').read_text())
    assert payload['tenant_id'] == 'tenant-a' and payload['event_id'] == source['event_id']
    assert payload['payload_hash'] == semantic_hash(source, 'tenant-a')
    assert all(payload[k] == source[k] for k in ('name', 'value', 'unit', 'tags', 'timestamp', 'host'))


def main(directory, topic, first, second):
    d = Path(directory)
    input_payload = json.loads((d/'input.json').read_text())
    a, c = rows(d/'attempts.jsonl'), rows(d/'canonical.jsonl')
    expected_sources = {(first, 0), (first, 1), (second, 0)}
    assert (d/'http-acks.txt').read_text().splitlines() == ['first 202', 'restart 202', 'recreated 202']
    assert len(a) >= 3 and len(c) == 1, (a, c)
    actual_sources = {(r['source_generation'], int(r['source_offset'])) for r in a}
    assert actual_sources == expected_sources, actual_sources
    expected_hash = semantic_hash(input_payload, 'tenant-a')
    for r in a:
        assert (r['tenant_id'], r['source_topic'], int(r['source_partition']), r['event_id'], r['payload_hash']) == ('tenant-a', topic, 0, input_payload['event_id'], expected_hash)
        actual = json.loads(r['payload_json'])
        assert actual['tenant_id'] == 'tenant-a'
        for field in ('name', 'value', 'unit', 'tags', 'timestamp', 'host', 'event_id'):
            assert actual[field] == input_payload[field], (field, actual)
    assert (c[0]['tenant_id'], c[0]['logical_key'], int(c[0]['source_records'])) == ('tenant-a', 'client:event:topic-reused', 3)
    assert json.loads(c[0]['canonical_payload_json'])['payload_hash'] == expected_hash
    assert first != second
    print('PASS exact 3 acknowledged sources, 2 broker generations, 1 canonical identity, forged offset uncommitted')


if __name__ == '__main__':
    main(*sys.argv[1:])
