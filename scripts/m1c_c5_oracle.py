#!/usr/bin/env python3
"""Independent bounded C5 broker/ledger/snapshot/reducer/publication reconciliation."""

import base64
import hashlib
import json
from pathlib import Path
import struct
import sys

from m1c_publication import reference_from_c2, validate_package
from m1c_snapshot_export import verify


def load(path):
    return json.loads(Path(path).read_bytes())


def lines(path):
    return [json.loads(line) for line in Path(path).read_bytes().splitlines() if line]


def offset(path, group, topic, expected):
    row = load(path)
    assert set(row) == {'group', 'topic', 'partition', 'status', 'offset'}
    assert (row['group'], row['topic'], row['partition'], row['status'], row['offset']) == (group, topic, 0, 'committed', expected)


def end(path, topic, expected):
    assert Path(path).read_text().strip() == f'{topic}:0:{expected}'


def snapshot_rows(snapshot):
    manifest = verify(snapshot)
    rows = [json.loads(line) for entry in manifest['semantic']['chunks']
            for line in (snapshot/entry['path']).read_bytes().splitlines()]
    sources = load(snapshot/'sources.json')
    canonical = load(snapshot/'canonical.json')
    conflicts = load(snapshot/'conflicts.json')
    return manifest, rows, sources, canonical, conflicts


def aggregate(rows, count, total):
    assert len(rows) == 2
    assert {row['window'] for row in rows} == {'hour', 'day'}
    assert all(row['count'] == count and struct.unpack('>d', bytes.fromhex(row['sum_bits']))[0] == total for row in rows)


def main(directory, first, replay, second, rebuild_a, rebuild_replay, rebuild_b, topic, generation):
    directory, first, replay, second, rebuild_a, rebuild_replay, rebuild_b = map(
        Path,(directory,first,replay,second,rebuild_a,rebuild_replay,rebuild_b))
    group=directory.joinpath('task-id.txt').read_text().strip()+'.group'
    offset(directory/'offset-before-a.json',group,topic,4)
    end(directory/'end-before-a.txt',topic,5)
    end(directory/'end-at-a.txt',topic,6)
    offset(directory/'offset-at-replay.json',group,topic,6)
    end(directory/'end-at-replay.txt',topic,6)
    end(directory/'end-before-b.txt',topic,7)
    offset(directory/'offset-at-b.json',group,topic,7)
    end(directory/'end-at-b.txt',topic,7)
    end(directory/'end-final.txt',topic,7)
    end(directory/'dlq-end.txt',directory.joinpath('task-id.txt').read_text().strip()+'.dlq',0)
    a,attempts_a,sources_a,canonical_a,conflicts_a=snapshot_rows(first)
    r,attempts_r,sources_r,canonical_r,conflicts_r=snapshot_rows(replay)
    b,attempts_b,sources_b,canonical_b,conflicts_b=snapshot_rows(second)
    for label,manifest in (('a',a),('replay',r),('b',b)):
        assert manifest['snapshot_id']==load(directory/f'snapshot-{label}-verified.json')['snapshot_id']
    assert (len(attempts_a),len(sources_a),len(canonical_a),len(conflicts_a)) == (5,5,4,0)
    assert (len(attempts_r),len(sources_r),len(canonical_r),len(conflicts_r)) == (7,6,4,0)
    assert (len(attempts_b),len(sources_b),len(canonical_b),len(conflicts_b)) == (8,7,3,1)
    assert conflicts_b == [{'tenant_id':'tenant-a','logical_key':'client:event:a-two','variant_count':2}]
    assert {row['attempt_row_id'] for row in attempts_a} <= {row['attempt_row_id'] for row in attempts_r}
    assert {row['attempt_row_id'] for row in attempts_r} <= {row['attempt_row_id'] for row in attempts_b}
    assert len({a['snapshot_id'],r['snapshot_id'],b['snapshot_id']})==3
    assert a['semantic']['tenant_scope'] == r['semantic']['tenant_scope'] == b['semantic']['tenant_scope'] == ['tenant-a','tenant-b']
    assert a['semantic']['window'] == r['semantic']['window'] == b['semantic']['window']
    assert len(a['semantic']['broker_frontiers']) == len(r['semantic']['broker_frontiers']) == len(b['semantic']['broker_frontiers']) == 1
    assert a['semantic']['broker_frontiers'][0]['committed_next_offset'] == 4
    assert a['semantic']['broker_frontiers'][0]['log_end_next_offset'] == 6
    assert r['semantic']['broker_frontiers'][0]['committed_next_offset'] == 6
    assert r['semantic']['broker_frontiers'][0]['log_end_next_offset'] == 6
    assert b['semantic']['broker_frontiers'][0]['committed_next_offset'] == 7
    assert b['semantic']['broker_frontiers'][0]['log_end_next_offset'] == 7
    observed=lines(directory/'broker-sources.jsonl')
    assert len(observed)==7 and [r['offset'] for r in observed]==list(range(7))
    assert all((r['topic'],r['partition'])==(topic,0) for r in observed)
    expected=[('tenant-a','event:shared',1),('tenant-a','event:a-two',2),
              ('tenant-b','event:shared',3),('tenant-a','event:shared',1),
              ('tenant-a','event:a-four',4),('tenant-a','event:shared',1),
              ('tenant-a','event:a-two',20)]
    specification=load(directory/'input-specification.json')['records']
    assert len(specification)==len(expected)
    by_source={int(r['source_offset']):[] for r in attempts_b}
    for row in attempts_b: by_source[int(row['source_offset'])].append(row)
    assert set(by_source)==set(range(7)) and len(by_source[4])==2
    for i,(tenant,ident,value) in enumerate(expected):
        broker=observed[i]
        original=base64.b64decode(broker['payload_base64'],validate=True)
        payload=json.loads(original)
        assert (payload['tenant_id'],payload['event_id'],payload['value'])==(tenant,ident,value)
        assert (payload['timestamp'],payload['name'],payload['unit'],payload['host']) == (
            specification[i]['timestamp'],'m1c.c5.scalar','count','c5-host')
        headers={key:base64.b64decode(value,validate=True).decode('utf-8')
                 for key,value in broker['headers_base64'].items()}
        assert headers == {'tenant_id':tenant,'schema_version':'2',
                           'source_topic_generation':generation}
        for row in by_source[i]:
            assert (row['tenant_id'],row['source_topic'],row['source_generation'],
                    row['generation_known'],row['source_partition'],row['source_offset']) == (tenant,topic,generation,1,0,i)
            assert row['payload_json'].encode()==original, 'original Kafka bytes changed in ledger'
    assert set(int(r['source_offset']) for r in attempts_a)==set(range(5))
    assert set(int(row['source_offset']) for row in attempts_r)==set(range(6))
    assert len(by_source[4])==2 and len({r['semantic_fingerprint'] for r in by_source[4]})==1
    assert all(row['source_generation']==generation for row in attempts_a+attempts_r+attempts_b)
    assert a['semantic']['broker_frontiers'][0]['source_generation']==generation
    assert r['semantic']['broker_frontiers'][0]['source_generation']==generation
    assert b['semantic']['broker_frontiers'][0]['source_generation']==generation
    package_a=validate_package(first,rebuild_a)
    package_replay=validate_package(replay,rebuild_replay)
    package_b=validate_package(second,rebuild_b)
    independent_a=reference_from_c2(first,a,[])
    independent_replay=reference_from_c2(replay,r,[])
    independent_b=reference_from_c2(second,b,[])
    result_a=load(rebuild_a/'rows.json'); result_replay=load(rebuild_replay/'rows.json'); result_b=load(rebuild_b/'rows.json')
    assert result_a['semantic_sha256']==independent_a['semantic_sha256']
    assert result_replay['semantic_sha256']==independent_replay['semantic_sha256']
    assert result_a==result_replay, 'physical replay changed authoritative output bytes'
    assert result_b['semantic_sha256']==independent_b['semantic_sha256']
    assert result_a['semantic_sha256']!=result_b['semantic_sha256']
    for result,counts in ((result_a,{'tenant-a':(3,7.0),'tenant-b':(1,3.0)}),
                          (result_b,{'tenant-a':(2,5.0),'tenant-b':(1,3.0)})):
        assert len(result['rows'])==4
        for tenant,(count,total) in counts.items():
            aggregate([r for r in result['rows'] if r['tenant_id']==tenant],count,total)
    read_a,read_a_later,read_b,rollback=(load(directory/name) for name in
            ('read-a.json','read-a-after-b.json','read-b.json','read-after-rollback.json'))
    assert (read_a['revision'],read_a_later['revision'],read_b['revision'],rollback['revision'])==(1,1,2,3)
    assert read_a['rows']==read_a_later['rows']==rollback['rows']==result_a['rows']
    assert read_b['rows']==result_b['rows']
    assert read_a['rebuild_id']==package_a['envelope']['rebuild_id']
    assert read_b['rebuild_id']==package_b['envelope']['rebuild_id']
    records=lines(directory/'publications.jsonl')
    assert len(records)==3
    records.sort(key=lambda r:int(r['revision']))
    assert [(int(r['revision']),int(r['predecessor']),r['rebuild_id']) for r in records]==[
        (1,0,read_a['rebuild_id']),(2,1,read_b['rebuild_id']),(3,2,read_a['rebuild_id'])]
    stored_rows=lines(directory/'stored-rows.jsonl')
    stored_rebuilds=lines(directory/'stored-rebuilds.jsonl')
    assert len(stored_rows)==8 and len(stored_rebuilds)==2
    assert package_replay['envelope']['snapshot_id']==r['snapshot_id']
    for rebuild,result,package in ((read_a['rebuild_id'],result_a,rebuild_a),
                                   (read_b['rebuild_id'],result_b,rebuild_b)):
        metadata=[r for r in stored_rebuilds if r['rebuild_id']==rebuild]
        assert len(metadata)==1 and metadata[0]['snapshot_id']==load(package/'manifest.json')['semantic']['snapshot_id']
        assert metadata[0]['rows_json'].encode()==(package/'rows.json').read_bytes()
        assert metadata[0]['output_sha256']==hashlib.sha256(metadata[0]['rows_json'].encode()).hexdigest()
        actual=sorted((r for r in stored_rows if r['rebuild_id']==rebuild),key=lambda r:int(r['ordinal']))
        assert len(actual)==4 and [int(r['ordinal']) for r in actual]==list(range(4))
        assert [json.loads(r['row_json']) for r in actual]==result['rows']
        assert all(hashlib.sha256(r['row_json'].encode()).hexdigest()==r['row_sha256'] for r in actual)
    print(json.dumps({'status':'PASS','snapshot_a':a['snapshot_id'],'snapshot_b':b['snapshot_id'],
                      'snapshot_replay':r['snapshot_id'],'attempts_a':5,'attempts_replay':7,
                      'attempts_b':8,'sources_a':5,'sources_replay':6,'sources_b':7,
                      'canonical_a':4,'canonical_b':3,'conflicts_b':1,
                      'checksum_a':result_a['semantic_sha256'],'checksum_b':result_b['semantic_sha256'],
                      'publication_revisions':[1,2,3]},sort_keys=True))


if __name__=='__main__':
    main(*sys.argv[1:])
