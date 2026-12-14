"""C3 Go reducer versus independent C1 oracle, using sealed C2 packages."""

import copy
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import subprocess
import sys
import tempfile
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).parent))
from m1c_reference import evaluate, OracleError
from m1c_snapshot_export import capture, verify
from m1c_snapshot_fixture import inputs
from test_m1c_reference import attempt, expected, sealed
from test_m1c_snapshot_export import Scanner, Guard


VERIFIER = Path(__file__).parent / 'm1c_snapshot_export.py'


def float_hex(bits):
    return struct.unpack('>d', bytes.fromhex(bits))[0].hex()


def normalized(rows):
    result = []
    for row in rows:
        copy_row = dict(row)
        for name in ('sum', 'min', 'max', 'average'):
            copy_row[name + '_hex'] = float_hex(copy_row.pop(name + '_bits'))
        result.append(copy_row)
    return result


class ReducerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary = os.environ.get('M1C_REDUCER_BIN')
        if not cls.binary or not Path(cls.binary).is_file():
            raise AssertionError('M1C_REDUCER_BIN must name the compiled C3 binary')

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='m1c-reducer-test-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def package(self, rows, *, tenants=None, start=0, end=3_600_000):
        tenants = tenants or sorted({row['tenant_id'] for row in rows} or {'tenant-a'})
        path = capture(Scanner(rows), Guard(), self.root / ('input-' + uuid.uuid4().hex),
                       tenants, (start, end), source_revision='synthetic-c3')
        verify(path)
        return path

    def execute(self, package, *, dimensions=(), extra_env=None, expected_exit=0):
        output = self.root / ('output-' + uuid.uuid4().hex)
        output.mkdir(mode=0o700)
        command = [self.binary, '--snapshot', str(package), '--output', str(output),
                   '--verifier', str(VERIFIER), '--code-revision', 'synthetic-c3']
        for name in dimensions:
            command.extend(('--dimension-tag', name))
        env = dict(os.environ)
        env.update(extra_env or {})
        result = subprocess.run(command, capture_output=True, text=True, env=env, timeout=30)
        if expected_exit == 0:
            self.assertEqual(result.returncode, 0, result.stderr)
            path = Path(result.stdout.strip())
            manifest = json.loads((path / 'manifest.json').read_text())
            rows = (path / 'rows.json').read_bytes()
            self.assertEqual(hashlib.sha256(rows).hexdigest(),
                             manifest['semantic']['output_sha256'])
            self.assertEqual(manifest['status'], 'sealed')
            return path, json.loads(rows), manifest
        self.assertNotEqual(result.returncode, 0, result.stdout)
        return output, result.stderr

    def compare(self, rows, *, tenants=None, start=0, end=3_600_000, dimensions=()):
        tenants = tenants or sorted({row['tenant_id'] for row in rows} or {'tenant-a'})
        package = self.package(rows, tenants=tenants, start=start, end=end)
        output, result, manifest = self.execute(package, dimensions=dimensions)
        reference = evaluate(sealed(rows, tenants=tenants, start=start, end=end,
                                    dimensions=sorted(dimensions), committed=0))
        self.assertEqual(normalized(result['rows']), reference['rows'])
        self.assertEqual(result['semantic_sha256'], reference['semantic_sha256'])
        self.assertEqual(manifest['semantic']['semantic_sha256'], reference['semantic_sha256'])
        return package, output, result

    def test_c2_snapshot_a_b_exact_known_checksums_and_immutability(self):
        first, later = inputs()
        a, out_a, result_a = self.compare(first, tenants=['tenant-a', 'tenant-b'])
        b, out_b, result_b = self.compare(first + later, tenants=['tenant-a', 'tenant-b'])
        self.assertEqual(result_a['semantic_sha256'],
                         '7f729158dfea4d9e8e314539955e0f2eef57b85255544b282af9bb54d9eb399b')
        self.assertEqual(result_b['semantic_sha256'],
                         '0ce2f8a3af6aac73420f21200b1509066eef2bdbf5e6f1179dcc8a3f2278dcfd')
        self.assertEqual(normalized(result_a['rows'])[0],
                         expected(count=2, total=3, low=1, high=2, average=1.5))
        self.assertEqual(normalized(result_b['rows'])[0], expected())
        self.assertEqual(verify(a)['semantic']['physical_attempt_count'], 5)
        self.assertEqual(verify(b)['semantic']['physical_attempt_count'], 7)
        self.assertNotEqual(out_a, out_b)

    def test_baseline_retry_distinct_source_and_repeat(self):
        base = [attempt(i, str(i), i) for i in (1, 2, 3)]
        _, out, result = self.compare(base)
        self.assertEqual(normalized(result['rows'])[0],
                         expected(count=3, total=6, low=1, high=3, average=2))
        retry = copy.deepcopy(base[0])
        retry['attempt_row_id'] = str(uuid.UUID(int=9))
        source = attempt(10, '1', 1, generation='g2', offset=0)
        _, _, replay = self.compare(base + [retry, source])
        self.assertEqual(result['semantic_sha256'], replay['semantic_sha256'])
        package = self.package(base)
        first, _, _ = self.execute(package)
        second, _, _ = self.execute(package)
        self.assertNotEqual(first, second)  # task-owned output roots are distinct
        self.assertEqual((first / 'rows.json').read_bytes(), (second / 'rows.json').read_bytes())

    def test_windows_tenants_dimensions_and_negative_epoch(self):
        rows = [attempt(1, 'same', 1, timestamp=-1000),
                attempt(2, 'same', 2, tenant='tenant-b', offset=1,
                        tags={'zone': ''}),
                attempt(3, 'other', 3, offset=2, timestamp=0,
                        tags={'zone': 'east'}),
                attempt(4, 'edge', 4, offset=3, timestamp=3_600_000,
                        unit='ms', host='other'),
                attempt(5, 'empty-zone', 5, offset=4, timestamp=0,
                        tags={'zone': ''})]
        self.compare(rows, tenants=['tenant-a', 'tenant-b'], start=-3_600_000,
                     end=7_200_000, dimensions=('zone',))

    def test_binary64_fraction_subnormal_cancellation_zero_and_ties(self):
        smallest = float.fromhex('0x0.0000000000001p-1022')
        rows = [attempt(1, 'a', 0.1), attempt(2, 'b', 0.2),
                attempt(3, 'c', 0.3), attempt(4, 'd', smallest),
                attempt(5, 'e', -smallest), attempt(6, 'f', 1e300),
                attempt(7, 'g', -1e300), attempt(8, 'h', -0.0)]
        self.compare(rows)
        # The exact average 1 + 2^-53 is halfway between adjacent binary64 values.
        self.compare([attempt(1, 'tie-a', 1.0),
                      attempt(2, 'tie-b', 1.0 + 2**-52)])
        # The exact sum 1 + 2^-53 rounds before a naive divide-by-three path.
        self.compare([attempt(1, 'avg-a', 1), attempt(2, 'avg-b', 2**-53),
                      attempt(3, 'avg-c', 0)])

    def test_empty_overflow_and_dimension_limit(self):
        self.compare([])
        package = self.package([attempt(1, 'a', sys.float_info.max),
                                attempt(2, 'b', sys.float_info.max)])
        _, diagnostic = self.execute(package, expected_exit=2)
        self.assertIn('overflow', diagnostic)
        package = self.package([attempt(1)])
        _, diagnostic = self.execute(package, dimensions=tuple(str(i) for i in range(9)),
                                     expected_exit=2)
        self.assertIn('dimension limit', diagnostic)

    def test_corrupt_chunk_canonical_and_unsupported_manifest(self):
        package = self.package([attempt(1)])
        manifest = verify(package)
        chunk = package / manifest['semantic']['chunks'][0]['path']
        chunk.write_bytes(chunk.read_bytes()[:-1])
        _, diagnostic = self.execute(package, expected_exit=2)
        self.assertIn('verification failed', diagnostic)
        package = self.package([attempt(2)])
        canonical = package / 'canonical.json'
        canonical.write_bytes(canonical.read_bytes()[:-1])
        _, diagnostic = self.execute(package, expected_exit=2)
        self.assertIn('verification failed', diagnostic)
        package = self.package([attempt(3)])
        manifest_path = package / 'manifest.json'
        body = json.loads(manifest_path.read_text())
        body['format_version'] = 2
        manifest_path.write_text(json.dumps(body))
        _, diagnostic = self.execute(package, expected_exit=2)
        self.assertIn('verification failed', diagnostic)

    def test_interrupted_reduction_never_seals(self):
        package = self.package([attempt(1)])
        output, diagnostic = self.execute(package,
                                          extra_env={'M1C_REDUCER_FAIL_BEFORE_SEAL': '1'},
                                          expected_exit=2)
        self.assertIn('injected pre-seal interruption', diagnostic)
        self.assertFalse(list(output.glob('rebuild-*')))
        self.assertEqual(len(list(output.glob('.failed-*'))), 1)
        self.execute(package)

    def test_seeded_bounded_differential_permutations(self):
        rng = random.Random(4171)
        for case in range(12):
            rows = []
            for index in range(rng.randint(1, 9)):
                rows.append(attempt(index + 1, str(index % 5),
                                    rng.choice([-3, -0.0, 0.1, 1, 2**-1074, 1e100]),
                                    offset=index, timestamp=rng.choice([0, 3600000])))
            baseline = self.compare(rows, end=7_200_000)[2]['semantic_sha256']
            rng.shuffle(rows)
            self.assertEqual(self.compare(rows, end=7_200_000)[2]['semantic_sha256'],
                             baseline)


if __name__ == '__main__':
    unittest.main()
