#!/usr/bin/env python3
"""Wait for one exact authenticated OffsetFetch frontier; retain every attempt."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

TRANSIENT = re.compile(r'^(?:group offset query:\s*)?(?:COORDINATOR_NOT_AVAILABLE|COORDINATOR_LOAD_IN_PROGRESS|NOT_COORDINATOR):\s*[^\n]+$')


def monitor_healthy(pid, starttime, status_file):
    if pid == 0:  # No application is running during post-probe frontier checks.
        return
    try:
        stat = Path(f'/proc/{pid}/stat').read_text().split()
        if stat[21] != starttime or stat[2] == 'Z':
            raise ValueError('monitor exited or PID identity changed')
        state = json.loads(Path(status_file).read_text())
        if (state.get('monitor_pid') != pid or state.get('group_stopped') is not False
                or type(state.get('group_id')) is not int or state['group_id'] <= 0
                or os.getpgid(state['group_id']) != state['group_id']):
            raise ValueError('monitor lifecycle identity is invalid')
    except (OSError, ValueError, IndexError, KeyError) as exc:
        raise RuntimeError(f'processor monitor unhealthy: {exc}') from exc


def classify(returncode, stdout, stderr, group, topic, partition, expected):
    if returncode:
        if stdout.strip():
            raise ValueError('failed OffsetFetch returned unexpected stdout')
        if TRANSIENT.fullmatch(stderr.strip()):
            return 'transient_coordinator'
        raise ValueError(f'OffsetFetch failed permanently: {stderr.strip()[:300]}')
    try:
        row = json.loads(stdout)
    except (ValueError, TypeError) as exc:
        raise ValueError('malformed or empty successful OffsetFetch evidence') from exc
    if (type(row) is not dict or set(row) != {'group', 'topic', 'partition', 'status', 'offset'}
            or (row['group'], row['topic'], row['partition']) != (group, topic, partition)
            or type(row['partition']) is not int or type(row['offset']) is not int):
        raise ValueError('OffsetFetch identity or fields are malformed')
    if row['status'] == 'absent' and row['offset'] == -1:
        return 'absent'
    if row['status'] != 'committed' or row['offset'] < 0:
        raise ValueError('OffsetFetch status and offset disagree')
    if row['offset'] > expected:
        raise ValueError('committed offset exceeds expected frontier')
    return 'expected' if row['offset'] == expected else 'behind'


def wait(command, evidence, output, pid, starttime, status, group, topic, partition, expected, seconds):
    deadline = time.monotonic() + seconds
    evidence = Path(evidence)
    for attempt in range(1, 1000):
        monitor_healthy(pid, starttime, status)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('authenticated OffsetFetch frontier readiness exhausted')
        try:
            result = subprocess.run(command, capture_output=True, text=True,
                                    timeout=min(12, remaining))
        except OSError as exc:
            with evidence.open('a') as out:
                out.write(json.dumps({'attempt': attempt, 'classification': 'query_start_failure',
                                      'diagnostic': type(exc).__name__}) + '\n')
            raise ValueError('authenticated OffsetFetch command could not start') from exc
        except subprocess.TimeoutExpired as exc:
            with evidence.open('a') as out:
                out.write(json.dumps({'attempt': attempt, 'classification': 'query_timeout',
                                      'diagnostic': str(exc)[:300]}) + '\n')
            raise TimeoutError('authenticated OffsetFetch query timed out') from exc
        try:
            kind = classify(result.returncode, result.stdout, result.stderr,
                            group, topic, partition, expected)
        except ValueError as exc:
            kind = 'permanent_failure'
            error = exc
        with evidence.open('a') as out:
            out.write(json.dumps({'attempt': attempt, 'classification': kind,
                                  'returncode': result.returncode,
                                  'stdout': result.stdout.strip()[:500],
                                  'stderr': result.stderr.strip()[:500]}) + '\n')
        if kind == 'permanent_failure':
            raise error
        monitor_healthy(pid, starttime, status)
        if time.monotonic() > deadline:
            raise TimeoutError('authenticated OffsetFetch frontier readiness exhausted')
        if kind == 'expected':
            Path(output).write_text(result.stdout)
            return attempt
        time.sleep(min(.2, max(0, deadline - time.monotonic())))
    raise TimeoutError('authenticated OffsetFetch attempt limit exhausted')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    for name in ('evidence', 'output', 'monitor-start', 'status', 'group', 'topic'):
        p.add_argument('--' + name, required=True)
    for name in ('monitor-pid', 'partition', 'expected'):
        p.add_argument('--' + name, type=int, required=True)
    p.add_argument('--deadline', type=float, default=50)
    p.add_argument('command', nargs=argparse.REMAINDER)
    a = p.parse_args()
    cmd = a.command[1:] if a.command[:1] == ['--'] else a.command
    try:
        if not cmd or a.deadline <= 0:
            raise ValueError('authenticated query command and positive deadline required')
        count = wait(cmd, a.evidence, a.output, a.monitor_pid, a.monitor_start,
                     a.status, a.group, a.topic, a.partition, a.expected, a.deadline)
        print(f'authenticated OffsetFetch frontier reached after {count} attempts')
    except (ValueError, RuntimeError, TimeoutError) as exc:
        print(f'offset readiness failed: {exc}', file=sys.stderr)
        raise SystemExit(1) from None
