#!/usr/bin/env python3
"""Retain bounded synthetic C2 A/B packages and Go/C1 comparison evidence."""

import json
import os
from pathlib import Path
import subprocess
import sys

from m1c_reference import evaluate
from m1c_snapshot_export import capture, verify
from m1c_snapshot_fixture import inputs
from test_m1c_reference import sealed
from test_m1c_snapshot_export import Scanner, Guard


EXPECTED = (
    '7f729158dfea4d9e8e314539955e0f2eef57b85255544b282af9bb54d9eb399b',
    '0ce2f8a3af6aac73420f21200b1509066eef2bdbf5e6f1179dcc8a3f2278dcfd',
)


def main():
    root = Path(sys.argv[1])
    binary = Path(sys.argv[2]).resolve()
    revision = sys.argv[3]
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    first, late = inputs()
    report = []
    for label, rows, expected in zip(('a', 'b'), (first, first + late), EXPECTED):
        snapshot = capture(Scanner(rows), Guard(), root / f'input-{label}',
                           ['tenant-a', 'tenant-b'], (0, 3_600_000),
                           source_revision=revision)
        verify(snapshot)
        output = root / f'output-{label}'
        output.mkdir(mode=0o700)
        command = [str(binary), '--snapshot', str(snapshot), '--output', str(output),
                   '--verifier', str(Path('scripts/m1c_snapshot_export.py').resolve()),
                   '--code-revision', revision]
        completed = subprocess.run(command, check=True, capture_output=True, text=True,
                                   env=os.environ.copy(), timeout=30)
        package = Path(completed.stdout.strip())
        result = json.loads((package / 'rows.json').read_text())
        oracle = evaluate(sealed(rows, tenants=['tenant-a', 'tenant-b'],
                                 start=0, end=3_600_000, committed=0))
        if result['semantic_sha256'] != oracle['semantic_sha256']:
            raise AssertionError('independent C1 checksum mismatch')
        if result['semantic_sha256'] != expected:
            raise AssertionError('known C2 checksum mismatch')
        report.append({'label': label, 'synthetic_snapshot_id': verify(snapshot)['snapshot_id'],
                       'semantic_sha256': expected,
                       'row_count': len(result['rows']), 'source': 'approved synthetic C2 fixture'})
    (root / 'assertions.json').write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    print('C3 synthetic C2 A/B differential: 2/2 exact semantic checksums matched')


if __name__ == '__main__':
    main()
