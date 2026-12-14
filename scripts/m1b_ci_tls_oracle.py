#!/usr/bin/env python3
"""Exact one-source TLS fixture reconciliation; independent of HTTP 202 alone."""
import json
import sys
from pathlib import Path
from m1b_ci_generation_oracle import semantic_hash


def check(directory, topic, generation):
    d = Path(directory)
    payload = json.loads((d / 'input.json').read_text())
    attempts = [json.loads(x) for x in (d / 'attempts.jsonl').read_text().splitlines() if x]
    canonical = [json.loads(x) for x in (d / 'canonical.jsonl').read_text().splitlines() if x]
    assert (d / 'http-code.txt').read_text().strip() == '202'
    assert len(attempts) == len(canonical) == 1
    row, effect = attempts[0], canonical[0]
    expected_hash = semantic_hash(payload, 'tenant-a')
    assert (row['tenant_id'], row['source_topic'], row['source_generation'],
            int(row['source_partition']), int(row['source_offset'])) == ('tenant-a', topic, generation, 0, 0)
    assert (row['event_id'], row['payload_hash']) == (payload['event_id'], expected_hash)
    stored = json.loads(row['payload_json'])
    assert stored['tenant_id'] == 'tenant-a' and stored['payload_hash'] == expected_hash
    for field in ('name', 'value', 'unit', 'tags', 'timestamp', 'host', 'event_id'):
        assert stored[field] == payload[field], field
    assert (effect['tenant_id'], effect['logical_key'], int(effect['source_records']),
            int(effect['physical_writes'])) == ('tenant-a', f"client:{payload['event_id']}", 1, 1)
    assert json.loads(effect['canonical_payload_json']) == stored
    print('PASS exact TLS source, tenant, payload, semantic hash and canonical identity')


if __name__ == '__main__':
    check(*sys.argv[1:])
