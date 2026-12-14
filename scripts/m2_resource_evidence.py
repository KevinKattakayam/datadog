#!/usr/bin/env python3
"""Fail-closed reconciliation of one instrumented C5 measurement run."""
import argparse
import json
from pathlib import Path
import re


def values(lines, name):
    found = []
    for line in lines:
        match = re.fullmatch(re.escape(name) + r'(?:\{([^}]*)\})? ([0-9.eE+-]+)', line)
        if match:
            found.append((match.group(1) or '', float(match.group(2))))
    return found


def evaluate(evidence, require_outage=False):
    assertion = json.loads((evidence/'fixture/assertions.json').read_text())
    assert assertion['status'] == 'PASS', 'independent C5 oracle did not pass'
    exits = (evidence/'fixture/exits.txt').read_text().strip()
    assert exits == 'fixture_exit=0 host_cleanup_exit=0 docker_cleanup_exit=0', exits
    rows = [json.loads(line) for line in (evidence/'samples.jsonl').read_text().splitlines()]
    observed = [row for row in rows if row['status'] == 'observed' and row['groups']]
    assert observed, 'no registered processor group was sampled'
    metrics = [line for row in observed for line in (row.get('metrics') or [])]
    def fresh_role(row, role):
        lines = row.get('metrics') or []
        available = [v for labels, v in values(lines, 'processor_native_queue_sample_available')
                     if f'role="{role}"' in labels]
        times = [v for labels, v in values(lines, 'processor_native_queue_sample_unix_seconds')
                 if f'role="{role}"' in labels]
        age = row['observed_unix_ns'] / 1e9 - times[0] if times else float('inf')
        return available == [1.0] and 0 <= age <= 30
    for role in ('consumer', 'alerts', 'dlq'):
        assert any(fresh_role(row, role) for row in observed), f'no fresh valid native {role} sample'
        assert any(f'role="{role}"' in labels and value >= 0 for labels, value in
                   values(metrics, 'processor_native_queue_bytes')), f'{role} queue bytes missing'
    assert any('category="batch"' in labels and value == 1 for labels, value in
               values(metrics, 'processor_owned_estimate_available')), 'no valid batch estimate'
    assert any('category="batch"' in labels and value >= 0 for labels, value in
               values(metrics, 'processor_owned_estimate_bytes')), 'batch estimate missing'
    assert any(group['rss_bytes'] > 0 for row in observed for group in row['groups']), 'no task group RSS'
    assert any(group['cgroup'] is not None for row in observed for group in row['groups']), 'cgroup observation unavailable'
    inflight = [value for _, value in values(metrics, 'processor_clickhouse_inflight_requests')]
    assert inflight and all(value in (0.0, 1.0) for value in inflight), 'write request concurrency changed'
    if require_outage:
        outage = (evidence/'fixture/m2-outage.txt').read_text()
        assert 'timeout_observed=1' in outage, 'storage timeout not proven'
        shapes = {'a-one': (0, 0), 'a-retry': (0, 0), 'a-late-retry': (0, 0),
                  'a-two': (8, 128), 'a-conflict': (8, 128),
                  'a-four': (20, 256), 'b-one': (1, 64)}
        for label, (count, width) in shapes.items():
            payload = json.loads((evidence/'fixture/inputs'/f'{label}.json').read_text())
            tags = payload['tags']
            assert len(tags) == count and all(len(value) == width for value in tags.values()), label
    result = {'status': 'PASS', 'samples': len(rows), 'task_group_samples': len(observed),
              'peak_sampled_group_rss_bytes': max(group['rss_bytes'] for row in observed for group in row['groups']),
              'peak_observed_cgroup_bytes': max(group['cgroup']['memory_current'] for row in observed
                  for group in row['groups'] if group['cgroup'] is not None),
              'cgroup_is_shared': any(group['cgroup']['shared_with_sampler'] for row in observed
                  for group in row['groups'] if group['cgroup'] is not None),
              'peak_observed_consumer_queue_bytes': max(value for labels, value in
                  values(metrics, 'processor_native_queue_bytes') if 'role="consumer"' in labels),
              'fixture_snapshot_a': assertion['snapshot_a'], 'fixture_snapshot_b': assertion['snapshot_b'],
              'fixture_checksum_a': assertion['checksum_a'], 'fixture_checksum_b': assertion['checksum_b']}
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('evidence', type=Path)
    parser.add_argument('--require-outage', action='store_true')
    args = parser.parse_args()
    print(json.dumps(evaluate(args.evidence, args.require_outage), sort_keys=True))


if __name__ == '__main__':
    main()
