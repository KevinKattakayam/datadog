"""C4 host-only state-machine tests; pinned ClickHouse fixture is separate."""

import copy
import fcntl
import json
import os
from pathlib import Path
import re
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).parent))
from m1c_publication import (PublicationError, append_publication, read_revision,
                             scope_id, stage_rebuild, stored_rebuild)
from m1c_reference import _rollup_bytes
from test_m1c_reference import expected


def encode(row):
    result = {key: row[key] for key in ('tenant_id', 'name', 'unit', 'host',
                                       'tag_dimensions', 'window', 'start_ms', 'count')}
    for name in ('sum', 'min', 'max', 'average'):
        result[name + '_bits'] = f'{struct.unpack(">Q", struct.pack(">d", float.fromhex(row[name + "_hex"])))[0]:016x}'
    return result


def package(rebuild_id, snapshot_id, value=1, *, tenants=('tenant-a',)):
    rows = [expected(tenants[0], total=value, low=value, high=value, average=value),
            expected(tenants[0], window='day', total=value, low=value, high=value, average=value)]
    encoded = [encode(row) for row in rows]
    from m1c_publication import compact, sha
    result = {'rows': encoded, 'semantic_sha256': sha(_rollup_bytes(rows))}
    body = compact(result) + b'\n'
    envelope = {'version': 1, 'rebuild_id': rebuild_id, 'snapshot_id': snapshot_id,
                'tenant_scope': list(tenants), 'window': {'start_ms': 0, 'end_ms': 3_600_000},
                'dimensions': [], 'code_revision': 'synthetic',
                'output_sha256': sha(body), 'semantic_sha256': result['semantic_sha256'],
                'row_count': len(rows)}
    return {'envelope': envelope, 'rows': encoded, 'rows_json': body.decode(),
            'manifest_json': compact(envelope).decode()}


class MemoryClient:
    def __init__(self):
        self.tables = {name: [] for name in ('m1c_rebuilds_v1', 'm1c_rows_v1', 'm1c_publications_v1')}
        self.lose_ack = None

    def rows(self, table, where='1'):
        result = self.tables[table]
        match = re.search(r"unhex\('([0-9a-f]+)'\)", where)
        if match:
            value = bytes.fromhex(match.group(1)).decode()
            column = 'scope_id' if table == 'm1c_publications_v1' else 'rebuild_id'
            result = [row for row in result if row[column] == value]
        return copy.deepcopy(result)

    def insert(self, table, rows):
        self.tables[table].extend(copy.deepcopy(rows))
        if self.lose_ack == table:
            self.lose_ack = None
            raise PublicationError('withheld acknowledgement after insertion')


class PublicationStateTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='m1c-publish-test-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / 'owner'
        self.client = MemoryClient()
        self.a = package('a' * 64, '1' * 64, 1)
        self.b = package('b' * 64, '2' * 64, 2)
        self.scope = scope_id(self.a['envelope'])

    def test_first_newer_rollback_and_rebuild_with_revision_pinning(self):
        stage_rebuild(self.client, self.a)
        with self.assertRaisesRegex(PublicationError, 'no validated publication'):
            read_revision(self.client, self.scope)
        first = append_publication(self.client, self.a, 0, 'fixture', 'publish', self.root)
        self.assertEqual(first['revision'], 1)
        stage_rebuild(self.client, self.b)
        second = append_publication(self.client, self.b, 1, 'fixture', 'publish', self.root)
        self.assertEqual(second['revision'], 2)
        self.assertEqual(read_revision(self.client, self.scope, 1)['rebuild_id'], 'a' * 64)
        third = append_publication(self.client, self.a, 2, 'fixture', 'rollback', self.root)
        self.assertEqual(third['revision'], 3)
        self.assertEqual(read_revision(self.client, self.scope)['rebuild_id'], 'a' * 64)
        fourth = append_publication(self.client, self.b, 3, 'fixture', 'publish', self.root)
        self.assertEqual(fourth['revision'], 4)

    def test_ack_loss_idempotence_and_stale_predecessor(self):
        self.client.lose_ack = 'm1c_rows_v1'
        stage_rebuild(self.client, self.a)
        self.client.lose_ack = 'm1c_publications_v1'
        first = append_publication(self.client, self.a, 0, 'fixture', 'publish', self.root)
        again = append_publication(self.client, self.a, 0, 'fixture', 'publish', self.root)
        self.assertEqual(first, again)
        with self.assertRaisesRegex(PublicationError, 'stale expected predecessor'):
            append_publication(self.client, self.b, 0, 'fixture', 'publish', self.root)

    def test_conflicting_staging_and_corrupt_published_row_fail(self):
        stage_rebuild(self.client, self.a)
        changed = copy.deepcopy(self.a)
        changed['rows_json'] = '{}\n'
        with self.assertRaisesRegex(PublicationError, 'different metadata'):
            stage_rebuild(self.client, changed)
        append_publication(self.client, self.a, 0, 'fixture', 'publish', self.root)
        self.client.tables['m1c_rows_v1'].append(dict(self.client.tables['m1c_rows_v1'][0], row_json='{}'))
        with self.assertRaisesRegex(PublicationError, 'stored aggregate row differs'):
            read_revision(self.client, self.scope)

    def test_overlap_and_owner_lock_fail_closed(self):
        stage_rebuild(self.client, self.a)
        append_publication(self.client, self.a, 0, 'fixture', 'publish', self.root)
        other = package('c' * 64, '3' * 64, 3, tenants=('tenant-a', 'tenant-b'))
        stage_rebuild(self.client, other)
        with self.assertRaisesRegex(PublicationError, 'overlapping publication scope'):
            append_publication(self.client, other, 0, 'fixture', 'publish', self.root)
        fd = os.open(self.root / 'publisher.lock', os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            with self.assertRaisesRegex(PublicationError, 'another single-host publisher'):
                append_publication(self.client, self.b, 1, 'fixture', 'publish', self.root)
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def test_conflicting_publication_record_and_missing_row_fail_closed(self):
        stage_rebuild(self.client, self.a)
        append_publication(self.client, self.a, 0, 'fixture', 'publish', self.root)
        self.client.tables['m1c_rows_v1'].pop()
        with self.assertRaisesRegex(PublicationError, 'membership incomplete'):
            read_revision(self.client, self.scope)
        stage_rebuild(self.client, self.a)
        corrupted = copy.deepcopy(self.client.tables['m1c_publications_v1'][0])
        corrupted['rebuild_id'] = 'f' * 64
        self.client.tables['m1c_publications_v1'].append(corrupted)
        with self.assertRaisesRegex(PublicationError, 'publication column mismatch|conflicting publication revision'):
            read_revision(self.client, self.scope)


if __name__ == '__main__':
    unittest.main()
