#!/usr/bin/env python3
"""Independent, exact M2A-2 smoke membership and C1 reducer reconciliation."""
import base64
import hashlib
import json
from pathlib import Path
import struct
import sys

from m1c_publication import reference_from_c2, validate_package
from m1c_snapshot_export import verify
from m2a2_smoke_fixture import COUNTS


def load(path):
    return json.loads(Path(path).read_bytes())


def rows(path):
    return [json.loads(line) for line in Path(path).read_bytes().splitlines() if line]


def reconcile(root, snapshot, rebuild, topic, generation):
    manifest, receipts = load(root/'smoke-manifest.json'), load(root/'receipts.json')['receipts']
    mode = manifest['mode']
    if (mode not in COUNTS or manifest['count'] != COUNTS[mode] or
            len(manifest['records']) != COUNTS[mode] or len(receipts) != COUNTS[mode]):
        raise ValueError('registered smoke population differs')
    expected = {item['event_id']: item for item in manifest['records']}
    observed_ack = {item['event_id'] for item in receipts if item['outcome'] == 'acknowledged'}
    if (len(expected) != COUNTS[mode] or len({r['event_id'] for r in receipts}) != COUNTS[mode]
            or observed_ack != set(expected) or any(r['outcome'] != 'acknowledged' for r in receipts)):
        raise ValueError('incomplete or ambiguous acknowledged event population')
    broker = rows(root/'broker-sources.jsonl')
    if len(broker) != COUNTS[mode]:
        raise ValueError('broker population differs from acknowledged manifest')
    broker_by_offset = {}
    for item in broker:
        if (item['topic'] != topic or item['partition'] != 0 or
                type(item['offset']) is not int or item['offset'] < 0 or
                item['offset'] in broker_by_offset):
            raise ValueError('unexpected or duplicate broker coordinate')
        original = base64.b64decode(item['payload_base64'], validate=True)
        event = json.loads(original)
        ident = event['event_id']
        if ident not in expected or event['tenant_id'] != manifest['tenant']:
            raise ValueError('broker tenant or identity escaped manifest')
        submitted = json.loads(expected[ident]['body'])
        if any(event.get(field, {} if field == 'tags' else None) != submitted[field] for field in
               ('event_id', 'name', 'host', 'unit', 'value', 'timestamp', 'tags', 'schema_version')):
            raise ValueError('broker semantic event differs from submission')
        if event.get('payload_hash') != expected[ident]['semantic_hash']:
            raise ValueError('broker trusted semantic hash differs from manifest')
        headers = {key: base64.b64decode(value, validate=True).decode()
                   for key, value in item['headers_base64'].items()}
        if headers != {'tenant_id': manifest['tenant'], 'schema_version': '2',
                       'source_topic_generation': generation}:
            raise ValueError('broker trusted headers or generation differ')
        broker_by_offset[item['offset']] = (ident, original)
    if {ident for ident, _ in broker_by_offset.values()} != observed_ack:
        raise ValueError('broker identity membership differs from acknowledgements')
    if mode == 's1' and sum(len(original) for _, original in broker_by_offset.values()) > 2 << 20:
        raise ValueError('actual serialized Kafka source bytes exceed 2 MiB')
    c2 = verify(snapshot)
    physical = [json.loads(line) for entry in c2['semantic']['chunks']
                for line in (snapshot/entry['path']).read_bytes().splitlines()]
    sources, canonical, conflicts = (load(snapshot/(name+'.json')) for name in
                                     ('sources', 'canonical', 'conflicts'))
    if (len(sources) != COUNTS[mode] or len(canonical) != COUNTS[mode] or conflicts):
        raise ValueError('durable/canonical membership or conflict differs')
    source_offsets = {row['source_offset'] for row in sources}
    if source_offsets != set(broker_by_offset):
        raise ValueError('durable source coordinates differ from broker')
    if any((row['tenant_id'], row['source_topic'], row['source_generation'],
            row['generation_known'], row['source_partition']) !=
           (manifest['tenant'], topic, generation, 1, 0) for row in sources):
        raise ValueError('durable source tenant or provenance differs')
    physical_ids = set()
    for row in physical:
        offset = row['source_offset']
        if (offset not in broker_by_offset or row['source_topic'] != topic or
                row['source_generation'] != generation or row['source_partition'] != 0 or
                row['tenant_id'] != manifest['tenant'] or row['event_id'] != broker_by_offset[offset][0] or
                row['payload_hash'] != expected[row['event_id']]['semantic_hash'] or
                row['payload_json'].encode() != broker_by_offset[offset][1]):
            raise ValueError('physical ledger attempt differs from broker source')
        physical_ids.add(row['event_id'])
    if physical_ids != observed_ack:
        raise ValueError('missing logical identity in physical ledger')
    if {r['logical_key'] for r in canonical} != {'client:'+ident for ident in observed_ack}:
        raise ValueError('canonical identity set differs')
    frontier = c2['semantic']['broker_frontiers']
    if (len(frontier) != 1 or frontier[0]['source_topic'] != topic or
            frontier[0]['source_generation'] != generation or
            frontier[0]['source_partition'] != 0 or
            frontier[0]['committed_next_offset'] != frontier[0]['log_end_next_offset'] or
            frontier[0]['log_end_next_offset'] <= max(broker_by_offset)):
        raise ValueError('broker frontier is not fully drained')
    package = validate_package(snapshot, rebuild)
    result = load(rebuild/'rows.json')
    reference = reference_from_c2(snapshot, c2, [])
    if result['semantic_sha256'] != reference['semantic_sha256']:
        raise ValueError('reducer checksum differs from independent C1 reference')
    aggregate = result['rows']
    if (len(aggregate) != 2 or {r['window'] for r in aggregate} != {'hour', 'day'} or
            any(r['count'] != COUNTS[mode] or
                struct.unpack('>d', bytes.fromhex(r['sum_bits']))[0] != float(COUNTS[mode])
                for r in aggregate)):
        raise ValueError('aggregate count or numerical bits differ')
    if load(root/'dlq-end.json')['offset'] != 0:
        raise ValueError('unexpected durable rejection')
    return {'status': 'PASS', 'mode': mode, 'source_count': len(sources),
            'physical_attempts': len(physical), 'canonical_count': len(canonical),
            'source_offsets_sha256': hashlib.sha256(json.dumps(sorted(source_offsets)).encode()).hexdigest(),
            'semantic_sha256': result['semantic_sha256'], 'snapshot_id': c2['snapshot_id'],
            'frontier': frontier[0]}


if __name__ == '__main__':
    root, snap, rebuild, topic, generation = sys.argv[1:]
    print(json.dumps(reconcile(Path(root), Path(snap), Path(rebuild), topic, generation), sort_keys=True))
