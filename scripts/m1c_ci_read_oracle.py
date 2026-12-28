#!/usr/bin/env python3
"""Independent reconciliation of the bounded C6 HTTP and broker evidence."""

import base64
import json
from pathlib import Path
import sys

from m1c_publication import reference_from_c2, validate_package
from m1c_snapshot_export import verify


def read(path):
    return json.loads(path.read_bytes())


def main(directory, *packages):
    directory = Path(directory)
    a, b, c, d = map(Path, packages)
    manifests = [read(package / 'manifest.json') for package in (a, b, c, d)]
    envelopes = [manifest['semantic'] for manifest in manifests]
    rows = [read(package / 'rows.json')['rows'] for package in (a, b, c, d)]
    for package, manifest, envelope in zip((a, b, c, d), manifests, envelopes):
        assert manifest['rebuild_id'] == package.name.removeprefix('rebuild-')
        candidates = [path for root in (directory.parent / 'sealed', directory / 'sealed')
                      for path in root.glob('snapshot-*') if path.is_dir()]
        snapshot = next(path for path in candidates if verify(path)['snapshot_id'] == envelope['snapshot_id'])
        validated = validate_package(snapshot, package)
        assert validated['rows'] == read(package / 'rows.json')['rows']
        assert read(package / 'rows.json')['semantic_sha256'] == reference_from_c2(
            snapshot, verify(snapshot), [])['semantic_sha256']
    assert rows[2] == rows[3], 'old-coordinate retry changed canonical aggregate rows'
    assert rows[1] != rows[2], 'new durable source failed to change the aggregate'
    expected_c = {'tenant-a': (3, '4024000000000000', '3ff0000000000000',
                               '4014000000000000', '400aaaaaaaaaaaab'),
                  'tenant-b': (1, '4008000000000000', '4008000000000000',
                               '4008000000000000', '4008000000000000')}
    for row in rows[2]:
        count, total, minimum, maximum, average = expected_c[row['tenant_id']]
        assert row['count'] == count
        for field, bits in (('sum', total), ('min', minimum), ('max', maximum), ('average', average)):
            assert row[field + '_bits'] == bits
    cases = {
        'a-historical': (1, rows[0], 'tenant-a'),
        'b-historical': (1, rows[0], 'tenant-b'),
        'a-newer': (2, rows[1], 'tenant-a'),
        'a-latest': (3, rows[0], 'tenant-a'),
        'rollback-as-of': (7, rows[1], 'tenant-a'),
        'current-b': (4, rows[1], 'tenant-a'),
        'current-b-tenant-b': (4, rows[1], 'tenant-b'),
        'current-c': (5, rows[2], 'tenant-a'),
        'current-d': (6, rows[3], 'tenant-a'),
        'current-after-republish': (8, rows[3], 'tenant-a'),
        'unpublished': (4, rows[1], 'tenant-a'),
    }
    for label, (revision, expected, tenant) in cases.items():
        response = read(directory / f'response-{label}.json')
        assert response['revision'] == revision and response['as_of'] is True
        actual = response['rows']
        assert actual == [row for row in expected if row['tenant_id'] == tenant and row['window'] == 'hour']
        if label.startswith('current-'):
            assert response['freshness']['state'] == 'verified_at_observation'
        else:
            assert response['freshness']['state'] == 'not_checked'
    assert read(directory / 'response-a-empty.json')['rows'] == []
    outcomes = (directory / 'http-outcomes.txt').read_text().splitlines()
    assert len(outcomes) == len({line.split()[0] for line in outcomes})
    assert len(outcomes) >= 27
    for label, code in (('missing', 401), ('invalid', 401), ('broker-backlog', 409),
                        ('durable-new', 409), ('old-coordinate-retry', 409),
                        ('late-conflict', 409), ('generation-changed', 503),
                        ('failed-frontier', 503), ('corrupt-published', 500)):
        assert any(line.startswith(f'{label} {code} ') for line in outcomes)
    publications = [json.loads(line) for line in (directory / 'publications.jsonl').read_text().splitlines()]
    publications.sort(key=lambda row: int(row['revision']))
    assert [(int(row['revision']), int(row['predecessor']), row['rebuild_id']) for row in publications] == [
        (1, 0, manifests[0]['rebuild_id']), (2, 1, manifests[1]['rebuild_id']),
        (3, 2, manifests[0]['rebuild_id']), (4, 3, manifests[1]['rebuild_id']),
        (5, 4, manifests[2]['rebuild_id']), (6, 5, manifests[3]['rebuild_id']),
        (7, 6, manifests[1]['rebuild_id']), (8, 7, manifests[3]['rebuild_id'])]
    observed = [json.loads(line) for line in (directory / 'broker-sources.jsonl').read_text().splitlines()]
    assert [row['offset'] for row in observed] == list(range(9))
    ledger = [json.loads(line) for line in (directory / 'ledger-new.jsonl').read_text().splitlines()]
    assert sorted(int(row['source_offset']) for row in ledger) == [7, 8]
    generation = (directory / 'topic-id-before.txt').read_text().strip()
    for broker in observed[7:]:
        matching = [row for row in ledger if int(row['source_offset']) == broker['offset']]
        assert len(matching) == 1
        original = base64.b64decode(broker['payload_base64'], validate=True)
        payload = json.loads(original)
        assert matching[0]['payload_json'].encode() == original
        assert matching[0]['source_generation'] == generation
        assert matching[0]['tenant_id'] == payload['tenant_id'] == 'tenant-a'
        headers = {key: base64.b64decode(value, validate=True).decode()
                   for key, value in broker['headers_base64'].items()}
        assert headers == {'tenant_id': 'tenant-a', 'schema_version': '2',
                           'source_topic_generation': generation}
        assert payload['event_id'] == ('event:c6-new' if broker['offset'] == 7 else 'event:a-four')
        assert payload['value'] == (5 if broker['offset'] == 7 else 50)
    assert read(directory / 'response-after-frontier-recovery.json') == {'error': {'code': 'STALE_REVISION'}}
    assert (directory / 'topic-id-before.txt').read_text() != (directory / 'topic-id-after.txt').read_text()
    for row in observed:
        payload = json.loads(base64.b64decode(row['payload_base64'], validate=True))
        assert payload['tenant_id'] in ('tenant-a', 'tenant-b')
    assert int((directory / 'end-before-topic-recreation.txt').read_text().split(':')[-1]) == 9
    print(json.dumps({'status': 'PASS', 'http_cases': len(outcomes),
                      'publication_revisions': list(range(1, 9)),
                      'new_broker_sources': [7, 8]}, sort_keys=True))


if __name__ == '__main__':
    main(*sys.argv[1:])
