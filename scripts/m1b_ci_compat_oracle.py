#!/usr/bin/env python3
"""Exact source and canonical membership for the bounded runtime rollout matrix."""
import json
import sys
from pathlib import Path
from m1b_ci_generation_oracle import semantic_hash


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def main(directory, topic, generation):
    d = Path(directory)
    assert (d/'http-acks.txt').read_text().splitlines() == ['legacy-client 202', 'v2-client 202']
    assert 'acknowledged' in (d/'retained-legacy-ack.txt').read_text()
    before = rows(d/'attempts-before-old.jsonl')
    after = rows(d/'attempts-after-old.jsonl')
    final = rows(d/'attempts-final.jsonl')
    canonical = rows(d/'canonical.jsonl')
    assert len(before)==len(after)==len(final)==len(canonical)==3
    assert {(r['source_topic'],int(r['source_partition']),int(r['source_offset'])) for r in before} == {(topic,0,i) for i in range(3)}
    assert {(r['tenant_id'],r['logical_key'],r['source_topic'],int(r['source_offset'])) for r in after} == {(r['tenant_id'],r['logical_key'],r['source_topic'],int(r['source_offset'])) for r in before}
    assert {(r['tenant_id'],r['logical_key'],r['source_topic'],int(r['source_offset'])) for r in final} == {(r['tenant_id'],r['logical_key'],r['source_topic'],int(r['source_offset'])) for r in before}
    by_offset = {int(r['source_offset']):r for r in before}
    for offset,label in enumerate(('old-ingestor','legacy-client','v2-client')):
        row=by_offset[offset]
        payload=json.loads((d/('retained-legacy-source.json' if offset==0 else f'input-{label}.json')).read_text())
        stored=json.loads(row['payload_json'])
        assert row['tenant_id']=='tenant-a' and stored['tenant_id']=='tenant-a'
        assert (stored['name'],stored['value'],stored['timestamp'],stored['host']) == (payload['name'],payload['value'],payload['timestamp'],payload['host'])
        if offset==0:
            assert row['identity_kind']=='source' and not row['event_id'] and row['source_generation']=='' and not row['payload_hash']
        else:
            assert row['source_generation']==generation and row['payload_hash']==semantic_hash(payload,'tenant-a')
            assert row['identity_kind']==('source' if offset==1 else 'client')
            assert row['event_id']==('' if offset==1 else payload['event_id'])
    assert {(r['tenant_id'],r['logical_key']) for r in canonical} == {('tenant-a',by_offset[0]['logical_key']),('tenant-a',by_offset[1]['logical_key']),('tenant-a','client:event:compat-v2')}
    assert all(int(r['source_records'])==1 for r in canonical)
    for r in canonical:
        assert json.loads(r['canonical_payload_json'])['name'] in {json.loads(row['payload_json'])['name'] for row in before}
    old_counts={r['name']:int(r['rows']) for r in rows(d/'legacy-metrics-before-old.jsonl')}
    new_counts={r['name']:int(r['rows']) for r in rows(d/'legacy-metrics.jsonl')}
    assert set(old_counts)==set(new_counts)=={f'm1b.compat.{name}' for name in ('old-ingestor','legacy-client','v2-client')}
    assert new_counts==old_counts, 'baseline processor reached protected topic'
    assert (d/'dlq-original.txt').read_text().strip()==(d/'invalid-source.json').read_text().strip()
    print('PASS exact three authorized sources, retained legacy parsing, baseline clients denied on secured broker, unsupported-version DLQ')


if __name__=='__main__':
    main(*sys.argv[1:])
