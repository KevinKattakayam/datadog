#!/usr/bin/env python3
"""Read-only verification of the 25 historical benchmark byte counts and hashes."""

import hashlib
import json
from pathlib import Path
import sys


def main():
    inventory = json.loads(Path('docs/v2/evidence/tracked-inventory.json').read_text())
    expected = {row['path']: row for row in inventory if row['path'].startswith('bench/results/')}
    actual = sorted(str(path) for path in Path('bench/results').rglob('*') if path.is_file())
    report = {'expected_count': 25, 'inventory_count': len(expected),
              'actual_count': len(actual), 'files': []}
    for path in actual:
        data = Path(path).read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        row = expected.get(path)
        report['files'].append({'path': path, 'bytes': len(data), 'sha256': digest,
                                'matched': row is not None and len(data) == row['bytes']
                                and digest == row['sha256']})
    report['passed'] = (len(expected) == len(actual) == 25 and actual == sorted(expected)
                        and all(row['matched'] for row in report['files']))
    if len(sys.argv) == 2:
        Path(sys.argv[1]).write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    print(f"historical benchmark integrity: {sum(row['matched'] for row in report['files'])}/25")
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
