#!/usr/bin/env python3
"""Idempotent task-only Docker fallback with secret-redacted retained diagnostics."""
import argparse
import os
from pathlib import Path
import re
import subprocess
import sys


def cleanup(task_id, evidence):
    if not re.fullmatch(r'm2a2-(?:s0|s1)-ci\.[A-Za-z0-9]{6}', task_id):
        raise ValueError('invalid smoke cleanup task')
    root = Path('/tmp')/task_id
    if root.exists() and (root.is_symlink() or root.stat().st_uid != os.getuid()):
        raise ValueError('unowned smoke task directory')
    secrets = [path.read_bytes().strip() for path in (root/'creds').glob('*.password')
               if path.is_file() and not path.is_symlink()]
    result = subprocess.run(['bash','scripts/m1b_ci_cleanup.sh',task_id,str(evidence)],
                            capture_output=True, timeout=60)
    for path in evidence.glob(task_id+'-*-final.log'):
        data = path.read_bytes()
        if not secrets:
            data = b'[REDACTED: task credentials unavailable during fallback]\n'
        else:
            for secret in secrets:
                if secret:
                    data = data.replace(secret,b'[REDACTED]')
        path.write_bytes(data[:100_000])
    output = result.stdout + result.stderr
    for secret in secrets:
        if secret:
            output = output.replace(secret,b'[REDACTED]')
    (evidence.parent/'fallback-cleanup.txt').write_bytes(output[:100_000])
    return result.returncode


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('task_id')
    p.add_argument('evidence', type=Path)
    a = p.parse_args()
    try:
        sys.exit(cleanup(a.task_id,a.evidence))
    except (ValueError,OSError,subprocess.TimeoutExpired) as exc:
        print(f'task fallback cleanup failed: {type(exc).__name__}',file=sys.stderr)
        sys.exit(1)
