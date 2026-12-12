#!/usr/bin/env python3
"""Validate authenticated exact OffsetFetch evidence and independent log end."""
import json
import sys
from pathlib import Path


def check(directory, label, group, topic, offset, end):
    d = Path(directory)
    row = json.loads((d/f'offset-{label}.json').read_text())
    assert set(row) == {'group', 'topic', 'partition', 'status', 'offset'}
    assert (row['group'], row['topic'], row['partition']) == (group, topic, 0)
    assert row['status'] in ('absent', 'committed')
    assert row['offset'] == (-1 if offset == 'absent' else int(offset))
    assert row['status'] == ('absent' if offset == 'absent' else 'committed')
    assert (d/f'end-{label}.txt').read_text().strip() == f'{topic}:0:{end}'


if __name__ == '__main__':
    check(*sys.argv[1:])
