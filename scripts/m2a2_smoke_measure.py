#!/usr/bin/env python3
"""Smoke-only resource gate; accepted C5 evaluator remains unchanged."""
import argparse
import json
from pathlib import Path

from m2_resource_evidence import (CATEGORIES, ROLES, integer, metric,
                                  native_observation, owned_observation,
                                  process_and_cgroup, series)


def evaluate(root: Path, mode: str):
    oracle = json.loads((root/'fixture/assertions.json').read_text())
    if oracle.get('status') != 'PASS' or oracle.get('mode') != mode:
        raise ValueError('independent smoke oracle did not pass')
    if (root/'fixture/exits.txt').read_text().strip() != 'fixture_exit=0 host_cleanup_exit=0 docker_cleanup_exit=0':
        raise ValueError('fixture cleanup failed')
    status = json.loads((root/'sampler-status.json').read_text())
    rows = [json.loads(line) for line in (root/'samples.jsonl').read_text().splitlines()]
    fixture_finished = integer(int((root/'fixture-finished-unix-ns.txt').read_text()),
                               'fixture completion', True)
    sampler_ended = integer(status.get('ended_unix_ns'), 'sampler termination', True)
    if (status.get('reason') != 'stop_file' or status.get('error_type') is not None or
            status.get('samples') != len(rows) or not rows or
            sampler_ended <= fixture_finished):
        raise ValueError('sampler lifecycle incomplete')
    valid, unavailable, unverified = [], 0, 0
    native = {role: [] for role in ROLES}
    owned = {category: [] for category in CATEGORIES}
    logical, concurrency, requests = [], [], []
    current_requests, failures, cgroup_events = [], [], []
    active_start = integer(int((root/'fixture/active-start-unix-ns.txt').read_text()),
                           'active observation start', True)
    active_end = active_start + (35 if mode == 's0' else 45) * 1_000_000_000
    receipts = json.loads((root/'fixture/receipts.json').read_text())['receipts']
    if len(receipts) != (96 if mode == 's0' else 1024):
        raise ValueError('declared stimulus population absent')
    staged_finished = integer(int((root/'fixture/staged-finished-unix-ns.txt').read_text()),
                              'stage completion', True)
    if mode == 's1' and staged_finished >= active_start:
        raise ValueError('S1 processor started before all submissions were staged')
    for row in rows:
        observed_ns = integer(row.get('observed_unix_ns'), 'sample time', True)
        groups = row.get('groups', [])
        for group in groups:
            if group.get('rss_unavailable_reason') in ('group_disappeared', 'process_exit_transition'):
                unavailable += 1
            elif group.get('rss_unavailable_reason'):
                unverified += 1
        qualified = process_and_cgroup(row)
        valid.extend(qualified)
        for group in groups:
            if qualified and isinstance(group.get('cgroup'), dict):
                events = group['cgroup'].get('memory_events', {})
                if not {'max', 'oom', 'oom_kill'} <= events.keys():
                    raise ValueError('cgroup memory-limit event evidence missing')
                cgroup_events.append(events)
        if row.get('status') != 'observed' or not qualified or row.get('metrics') is None:
            continue
        scrape_ns = integer(row.get('metrics_scrape_unix_ns'), 'scrape time', True)
        if scrape_ns > observed_ns or observed_ns - scrape_ns > 2_000_000_000:
            raise ValueError('metrics scrape time disagrees')
        fields = series(row['metrics'])
        for role in ROLES:
            item = native_observation(fields, role, scrape_ns)
            if item is not None and active_start <= scrape_ns <= active_end:
                native[role].append(item)
        for category in CATEGORIES:
            item = owned_observation(fields, category)
            if item is not None:
                owned[category].append(item)
        for name, dest in (('processor_logical_buffered_payload_peak_bytes', logical),
                           ('processor_clickhouse_peak_inflight_requests', concurrency),
                           ('processor_clickhouse_requests_started_total', requests),
                           ('processor_clickhouse_inflight_requests', current_requests),
                           ('processor_clickhouse_request_failures_total', failures)):
            value = metric(fields, name)
            if value is not None:
                dest.append(integer(value, name))
    if (not valid or not any(cpu > 0 for _, cpu, _, _, _ in valid)
            or not all(native.values()) or not all(owned.values())
            or not logical or max(logical) <= 0 or not requests or max(requests) <= 0
            or not concurrency or max(concurrency) != 1 or not current_requests or
            not failures or max(failures) != 0 or
            any(value not in (0, 1) for value in current_requests) or
            any(rss > 384 << 20 for rss, _, _, _, _ in valid)):
        raise ValueError('mandatory positive task resource coverage absent')
    if cgroup_events and any(
            last.get(key, 0) > cgroup_events[0].get(key, 0)
            for last in cgroup_events[1:] for key in ('oom', 'oom_kill', 'max')):
        raise ValueError('cgroup memory-limit event increased during smoke')
    if any(not samples or max(item['peak'] for item in samples) <= 0 for samples in owned.values()):
        raise ValueError('application-owned metric coverage absent')
    generations = {item['generated'] for item in native['consumer']}
    outcome = 'PASS'
    if mode == 's0':
        offered = [integer(item.get('offered_monotonic_ns'), 'offer time', True)
                   for item in receipts]
        if (any(offered[i] < offered[i-1] for i in range(1, len(offered))) or
                any(offered[i] - offered[0] > i*125_000_000 + 500_000_000
                    for i in range(len(offered)))):
            outcome = 'INCONCLUSIVE'
    if len(generations) < 2 or (mode == 's1' and
                                max(item['bytes'] for item in native['consumer']) <= 0):
        outcome = 'INCONCLUSIVE'
    if mode == 's1':
        hold = [json.loads(line) for line in (root/'fixture/hold.jsonl').read_text().splitlines()]
        selected = [item for item in hold if item.get('selected')]
        if (len(selected) != 1 or selected[0]['upstream_status'] != 200 or
                selected[0]['release_unix_ns'] <= selected[0]['upstream_complete_unix_ns']):
            raise ValueError('selected storage response hold not verified')
        before = json.loads((root/'fixture/hold-frontier.json').read_text())
        if before.get('status') == 'committed' and before.get('offset', -1) > 0:
            raise ValueError('broker frontier advanced during held response')
    return {'status': outcome, 'mode': mode, 'samples': len(rows),
            'valid_groups': len(valid), 'unavailable_groups': unavailable,
            'unverified_groups': unverified, 'consumer_generations': len(generations),
            'consumer_queue_peak_bytes': max(item['bytes'] for item in native['consumer']),
            'sampled_group_rss_peak_bytes': max(item[0] for item in valid),
            'sampled_group_cpu_max_seconds': max(item[1] for item in valid),
            'shared_cgroup_peak_bytes': max(item[3] for item in valid)}


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('root', type=Path)
    p.add_argument('mode', choices=('s0', 's1'))
    args = p.parse_args()
    result = evaluate(args.root, args.mode)
    print(json.dumps(result, sort_keys=True))
    raise SystemExit(0 if result['status'] == 'PASS' else 3)
