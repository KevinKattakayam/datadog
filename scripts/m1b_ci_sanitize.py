#!/usr/bin/env python3
"""Remove task-only credential values from retained security diagnostics."""
from pathlib import Path
import sys


def sanitize(root, evidence):
    root, evidence = Path(root), Path(evidence)
    secrets = [p.read_bytes().strip() for p in (root / 'creds').glob('*.password')]
    secrets.extend((b'm1b_local_only', b'm1b-local-test-key'))
    keystore = root / 'tls/keystore.password'
    if keystore.exists():
        secrets.append(keystore.read_bytes().strip())
    for path in evidence.rglob('*'):
        if path.is_symlink():
            raise ValueError('evidence symlink is not allowed')
        if not path.is_file():
            continue
        data = path.read_bytes()
        if b'PRIVATE KEY' in data:
            data = b'[private key material removed]\n'
        for secret in secrets:
            if secret:
                data = data.replace(secret, b'[redacted]')
        path.write_bytes(data)
    with (evidence / 'sanitized-diagnostics.txt').open('w') as out:
        for path in sorted(evidence.glob('*.txt')):
            if path.name == 'sanitized-diagnostics.txt':
                continue
            if path.name not in ('readiness.txt', 'ingestor.txt', 'processor.txt') and not path.name.startswith('probe-'):
                continue
            out.write(f'[{path.name}]\n')
            out.write('\n'.join(path.read_text(errors='replace').splitlines()[-30:]) + '\n')
    return len(secrets)


if __name__ == '__main__':
    sanitize(*sys.argv[1:])
