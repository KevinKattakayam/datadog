#!/usr/bin/env python3
"""Exact source and canonical membership for the bounded runtime rollout matrix."""
import json
import base64
import sys
from pathlib import Path
from m1b_ci_generation_oracle import semantic_hash


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def compat_input_path(directory, label):
    if label == 'oldingestor':
        return Path(directory)/'retained-legacy-source.json'
    if label not in ('legacy-client', 'v2-client'):
        raise ValueError(f'unknown compatibility input: {label}')
    return Path(directory)/f'input-{label}.json'


def check_dlq(d, topic):
    d = Path(d)
    assert (d/'dlq-end-offsets.txt').read_text().strip()==f'{topic.removesuffix(".raw")}.dlq:0:1'
    observed=json.loads((d/'dlq-observed.json').read_text())
    assert set(observed)=={'topic','partition','offset','payload_base64','headers'}
    assert (observed['partition'],observed['offset'])==(0,0)
    assert observed['topic']==topic.removesuffix('.raw')+'.dlq'
    original=(d/'invalid-source.json').read_bytes()
    assert base64.b64decode(observed['payload_base64'],validate=True)==original, 'DLQ payload bytes differ'
    headers=observed['headers']
    assert headers['dlq.reason']=='deserialize_error'
    assert headers['dlq.detail']=='unsupported schema_version'
    assert (headers['dlq.source_topic'],headers['dlq.source_partition'],headers['dlq.source_offset'])==(topic,'0','3')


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
    for offset,label in enumerate(('oldingestor','legacy-client','v2-client')):
        row=by_offset[offset]
        payload=json.loads(compat_input_path(d,label).read_text())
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
    assert set(old_counts)==set(new_counts)=={f'm1b.compat.{name}' for name in ('oldingestor','legacyclient','v2client')}
    assert new_counts==old_counts, 'baseline processor reached protected topic'
    check_dlq(d, topic)
    print('PASS exact three authorized sources, retained legacy parsing, baseline clients denied on secured broker, unsupported-version DLQ')


if __name__=='__main__':
    main(*sys.argv[1:])
