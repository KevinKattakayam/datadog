#!/usr/bin/env python3
"""Fail closed on retained intermediate and compressed smoke evidence size."""
import argparse
from pathlib import Path
import tempfile
import zipfile

LIMITS = {'s0': (20 << 20, 5 << 20), 's1': (60 << 20, 15 << 20)}


def check(root: Path, mode: str):
    intermediate, compressed = LIMITS[mode]
    if any(path.is_symlink() for path in root.rglob('*')):
        raise ValueError('linked smoke evidence is not retained')
    paths = [path for path in root.rglob('*') if path.is_file() and not path.is_symlink()]
    if len(paths) > 20_000 or sum(path.stat().st_size for path in paths) > intermediate:
        raise ValueError('intermediate smoke evidence exceeds bound')
    with tempfile.TemporaryFile() as target:
        with zipfile.ZipFile(target, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
            for path in paths:
                archive.write(path, path.relative_to(root))
        size = target.tell()
    if size > compressed:
        raise ValueError('compressed smoke evidence exceeds bound')
    return size


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('root', type=Path)
    p.add_argument('mode', choices=LIMITS)
    a = p.parse_args()
    print(check(a.root, a.mode))
