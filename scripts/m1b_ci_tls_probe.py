#!/usr/bin/env python3
"""Classify bounded production-client negative probes from lifecycle and logs."""
import json
from pathlib import Path
import re
import sys

PATTERNS = {
    'untrusted-ca': r'x509|unknown authority|certificate.{0,60}verif|SSL handshake failed',
    'wrong-host': r'x509|hostname|IP address mismatch|certificate.{0,60}(valid|verif)|SSL handshake failed',
    'wrong-password': r'SASL_AUTHENTICATION_FAILED|authentication failed|invalid credentials|SASL.{0,80}(failed|error)',
    'missing-password': r'read Kafka password file|cannot read Kafka password file',
    'plaintext-config': r'invalid Kafka security configuration|V2 ledger requires authenticated Kafka',
    # franz-go identifies a Kafka TLS alert while interpreting the response as
    # plaintext. Require both clauses; generic dial/network failures do not
    # prove that this listener rejected plaintext.
    'plaintext-network': r'the first three bytes received appear to be a tls alert record for TLS v1\.2; is this a plaintext connection speaking to a tls endpoint\?',
}


def classify(label, text, status, returncode):
    kind = label.split('-', 1)[1]
    if kind not in PATTERNS:
        raise ValueError(f'unknown negative probe {label}')
    if (type(status) is not dict or type(status.get('monitor_pid')) is not int
            or type(status.get('group_id')) is not int or status.get('group_stopped') is not True):
        raise ValueError('task-owned process group cleanup unverified')
    try:
        summary = json.loads(text.strip().splitlines()[-1])
    except (IndexError, ValueError) as exc:
        raise ValueError('missing bounded-runner summary') from exc
    reason = summary.get('stop_reason')
    if type(summary.get('exit_code')) is not int or 'stop_reason' not in summary:
        raise ValueError('incomplete bounded-runner summary')
    if reason not in (None, 'timeout'):
        raise ValueError(f'unrelated resource or signal stop: {reason}')
    if returncode == 0 or (reason is None and summary.get('exit_code') == 0):
        raise ValueError('negative client exited successfully')
    if reason == 'timeout' and returncode != 124:
        raise ValueError('timeout exit code disagrees with monitor')
    if reason is None and returncode != summary['exit_code']:
        raise ValueError('client exit code disagrees with monitor')
    if kind in ('missing-password', 'plaintext-config') and reason is not None:
        raise ValueError('configuration rejection did not fail promptly')
    diagnostic = '\n'.join(text.strip().splitlines()[:-1])
    if not re.search(PATTERNS[kind], diagnostic, re.IGNORECASE):
        raise ValueError(f'{kind} rejection diagnostic absent')
    if kind == 'plaintext-network' and re.search(
            r'authenticated Kafka|security configuration|connection refused|no such host|lookup .* failed|'
            r'deadline exceeded|context deadline|host reserve|swap growth|RSS budget',
            diagnostic, re.IGNORECASE):
        raise ValueError('plaintext probe failed before an authenticated-listener TLS rejection')
    return {'probe': label, 'classification': kind,
            'client_observation': 'bounded_retry' if reason == 'timeout' else 'startup_rejection',
            'group_stopped': True}


if __name__ == '__main__':
    label, log_path, status_path, rc, output = sys.argv[1:]
    try:
        verdict = classify(label, Path(log_path).read_text(),
                           json.loads(Path(status_path).read_text()), int(rc))
        with Path(output).open('a') as out:
            out.write(json.dumps(verdict, sort_keys=True) + '\n')
    except (OSError, ValueError) as exc:
        print(f'negative TLS probe unverified: {exc}', file=sys.stderr)
        raise SystemExit(1) from None
