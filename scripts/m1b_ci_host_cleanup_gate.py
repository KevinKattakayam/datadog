#!/usr/bin/env python3
"""Block the next hosted fixture unless task-owned host and Docker cleanup are verified."""
import json
import re
import sys
from pathlib import Path


def check(directory, scenario_outcome, docker_outcome):
    d = Path(directory)
    d.mkdir(parents=True, exist_ok=True)
    registered = d/'host-process-registered.tsv'
    task_id = d/'task-id.txt'
    status_files = list(d.glob('*-status.json'))
    result = {'scenario_outcome': scenario_outcome, 'docker_cleanup_outcome': docker_outcome,
              'host_processes_verified': False, 'classification': None}
    try:
        assert scenario_outcome in ('success', 'failure', 'skipped')
        assert docker_outcome in ('success', 'failure', 'skipped')
        if scenario_outcome == 'skipped':
            assert docker_outcome == 'skipped' and not task_id.exists() and not registered.exists() and not status_files
            result['classification'] = 'skipped_before_initialization'
        else:
            assert docker_outcome == 'success', 'Docker cleanup did not succeed'
            if not task_id.exists():
                assert not registered.exists() and not status_files
                result['classification'] = 'failed_before_initialization'
            else:
                assert re.fullmatch(r'm1b-(offset|stale|rebalance|generation|compat|auth)-ci\.[A-Za-z0-9]{6}', task_id.read_text().strip())
                if registered.exists():
                    entries = [line.split('\t') for line in registered.read_text().splitlines()]
                    assert entries and all(len(entry) == 2 for entry in entries)
                    verdict = json.loads((d/'host-process-cleanup.json').read_text())
                    assert verdict == {'registered_count': len(entries), 'verified': True}, verdict
                    expected = set()
                    for pid_text, status_text in entries:
                        assert pid_text.isdigit()
                        status = Path(status_text)
                        assert status.parent.resolve() == d.resolve() and status.name.endswith('-status.json')
                        state = json.loads(status.read_text())
                        assert state['monitor_pid'] == int(pid_text) and state['group_stopped'] is True
                        expected.add(status.resolve())
                    assert {path.resolve() for path in status_files} == expected
                else:
                    assert not status_files, 'runner status exists without registration evidence'
                result['classification'] = ('scenario_success_cleanup_verified' if scenario_outcome == 'success'
                                            else 'scenario_failure_cleanup_verified')
        result['host_processes_verified'] = True
    except (AssertionError, OSError, ValueError, KeyError) as exc:
        result['classification'] = 'cleanup_unverified'
        result['error'] = str(exc)
    (d/'host-cleanup-gate.json').write_text(json.dumps(result, sort_keys=True) + '\n')
    return result['host_processes_verified']


if __name__ == '__main__':
    if not check(*sys.argv[1:]):
        print('task host-process or Docker cleanup unverified; blocking later fixtures', file=sys.stderr)
        raise SystemExit(1)
