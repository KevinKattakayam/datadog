#!/usr/bin/env python3
"""Fail closed on actual cooperative transfer and exact two-partition replay."""
import json
import re
import sys
from collections import Counter
from pathlib import Path


RELEASE_MESSAGE = 'released uncommitted batch for a partition we no longer own; new owner replays it'


def consumer_fields(log, message):
    level = 'WARN' if message == RELEASE_MESSAGE else 'INFO'
    for line in log.splitlines():
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if (isinstance(record, dict) and record.get('target') == 'processor::consumer'
                and record.get('level') == level
                and isinstance(record.get('fields'), dict)
                and record['fields'].get('message') == message):
            yield record['fields']


def callback_partitions(log, event):
    if event not in ('assigned', 'revoked'):
        raise ValueError(event)
    result = []
    for fields in consumer_fields(log, f'partitions {event}'):
        raw = fields.get('partitions')
        if not isinstance(raw, str):
            continue
        try:
            parts = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if (isinstance(parts, list) and all(type(p) is int and p >= 0 for p in parts)
                and len(parts) == len(set(parts))):
            result.append(set(parts))
    return result


def released_partition(log, partition):
    return any(type(fields.get('partition')) is int and fields['partition'] == partition
               and type(fields.get('records')) is int and fields['records'] > 0
               for fields in consumer_fields(log, RELEASE_MESSAGE))


def transfer(directory, topic):
    d = Path(directory)
    old = (d/'processor-old.txt').read_text()
    new = (d/'processor-new.txt').read_text()
    assignments = callback_partitions(old, 'assigned')
    assert {0, 1} in assignments, 'old owner never held both partitions'
    revoked = set().union(*callback_partitions(old, 'revoked'))
    acquired = set().union(*callback_partitions(new, 'assigned'))
    assert revoked and revoked <= {0, 1} and revoked <= acquired, (revoked, acquired)
    assert acquired <= {0, 1}, acquired
    members = (d/'group-members.txt').read_text()
    broker_assignments = re.findall(re.escape(topic) + r'\(([^)]*)\)', members)
    assert len(broker_assignments) == 2 and all(len(re.findall(r'\d+', value)) == 1 for value in broker_assignments), broker_assignments
    broker = Counter(int(part) for assignment in broker_assignments for part in re.findall(r'\d+', assignment))
    assert broker == Counter({0: 1, 1: 1}), broker
    return revoked


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def main(directory, topic):
    d = Path(directory)
    revoked = transfer(d, topic)
    old = (d/'processor-old.txt').read_text()
    for part in revoked:
        assert released_partition(old, part), part
    payloads = {int(x['partition']): x['payload'] for x in rows(d/'acknowledged-sources.jsonl')}
    assert set(payloads) == {0, 1}
    before = rows(d/'attempts-before-revoke.jsonl')
    after = rows(d/'attempts.jsonl')
    canonical = rows(d/'canonical.jsonl')
    def source(row):
        return int(row['source_partition']), int(row['source_offset'])
    assert len(before) == 2 and Counter(map(source, before)) == Counter({(0, 0): 1, (1, 0): 1})
    assert all(row['tenant_id'] == 'default' and row['source_topic'] == topic and json.loads(row['payload_json']) == payloads[source(row)[0]] for row in before + after)
    counts = Counter(map(source, after))
    assert set(counts) == {(0, 0), (1, 0)}
    assert all(counts[(part, 0)] >= 2 if part in revoked else counts[(part, 0)] == 1 for part in (0, 1)), counts
    assert len(canonical) == 2 and all(int(row['source_records']) == 1 for row in canonical)
    assert {json.loads(row['canonical_payload_json'])['name'] for row in canonical} == {p['name'] for p in payloads.values()}
    lines = (d/'broker-after-rebalance.txt').read_text().splitlines()
    frontiers = {}
    for line in lines:
        fields = line.split()
        if len(fields) >= 6 and fields[1] == topic and fields[2] in ('0', '1'):
            frontiers[int(fields[2])] = fields[3:5]
    assert frontiers == {0: ['1', '1'], 1: ['1', '1']}, frontiers
    print('PASS actual transfer, revoked replay, retained work, exact canonical membership and broker frontiers')


if __name__ == '__main__':
    main(*sys.argv[1:])
