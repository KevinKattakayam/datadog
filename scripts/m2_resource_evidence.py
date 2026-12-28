#!/usr/bin/env python3
"""Fail-closed reconciliation of one instrumented C5 accounting run.

Availability, generation time, receipt time, value and peak must belong to
the *same scrape*. Historical or unavailable values never enter a peak.
"""
import argparse
import json
import math
from pathlib import Path
import re

SERIES = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})? ([^ ]+)$')
ROLES = ('consumer', 'alerts', 'dlq')
CATEGORIES = ('batch', 'detector', 'flush_clones')
MAX_AGE_SECONDS = 30


def series(lines):
    """Parse the bounded metric subset and reject duplicate/malformed series."""
    if not isinstance(lines, list):
        raise ValueError('metrics scrape is not a list')
    result = {}
    for line in lines:
        if not isinstance(line, str):
            raise ValueError('non-text metric line')
        match = SERIES.fullmatch(line)
        if not match:
            raise ValueError('malformed resource metric line')
        name, labels, raw = match.groups()
        if labels is not None:
            patterns = {
                "processor_backpressure_transitions_total": r'action="(?:pause|resume)"',
                "processor_dlq_messages_total": r'reason="[a-z_]+"',
                "processor_clickhouse_write_duration_seconds_bucket": r'le="(?:[0-9]+(?:\.[0-9]+)?|\+Inf)"',
                "processor_committed_batch_records_bucket": r'le="(?:[0-9]+(?:\.[0-9]+)?|\+Inf)"',
                "processor_ledger_write_duration_seconds_bucket": r'le="(?:[0-9]+(?:\.[0-9]+)?|\+Inf)"',
                "pipeline_end_to_end_lag_seconds_bucket": r'le="(?:[0-9]+(?:\.[0-9]+)?|\+Inf)"',
            }
            if not re.fullmatch(patterns.get(name, r'(role|category)="[a-z_]+"'), labels):
                raise ValueError('unexpected resource metric labels')
        key = (name, labels or '')
        if key in result:
            raise ValueError(f'duplicate resource metric {key}')
        try:
            value = float(raw)
        except ValueError as exc:
            raise ValueError(f'invalid resource metric {name}') from exc
        if not math.isfinite(value) or value < 0:
            raise ValueError(f'nonfinite or negative resource metric {name}')
        result[key] = value
    return result


def metric(values, name, label=''):
    return values.get((name, label))


def integer(value, name, positive=False):
    if (type(value) not in (int, float) or not math.isfinite(value)
            or value != int(value) or value < (1 if positive else 0)):
        raise ValueError(f'missing or invalid {name}')
    return int(value)


def native_observation(values, role, scrape_ns):
    label = f'role="{role}"'
    prefix = 'processor_native_queue_'
    available = metric(values, prefix + 'sample_available', label)
    related = any(name.startswith(prefix) and labels == label for name, labels in values)
    if available is None:
        if related:
            raise ValueError(f'{role} native series lacks availability')
        return None
    if available not in (0.0, 1.0):
        raise ValueError(f'{role} native availability is invalid')
    if available == 0:
        return None
    generated = integer(metric(values, prefix + 'sample_unix_seconds', label), 'generation time', True)
    received = integer(metric(values, prefix + 'callback_unix_seconds', label), 'callback time', True)
    delay = integer(metric(values, prefix + 'callback_delay_seconds', label), 'callback delay')
    queue_bytes = integer(metric(values, prefix + 'bytes', label), 'queue bytes')
    records = integer(metric(values, prefix + 'records', label), 'queue records')
    scrape_seconds = scrape_ns / 1_000_000_000
    # Statistics.time is the generation clock; receipt cannot refresh it.
    if generated > received or received - generated != delay or received > scrape_seconds:
        raise ValueError(f'{role} native timestamps are inconsistent')
    if generated > scrape_seconds or scrape_seconds - generated > MAX_AGE_SECONDS:
        return None  # stale available gauge is not qualifying evidence
    return {'bytes': queue_bytes, 'records': records, 'generated': generated,
            'received': received, 'age_seconds': scrape_seconds - generated}


def owned_observation(values, category):
    label = f'category="{category}"'
    available = metric(values, 'processor_owned_estimate_available', label)
    related = any(name.startswith('processor_owned_estimate_') and labels == label
                  for name, labels in values)
    if available is None:
        if related:
            raise ValueError(f'{category} owned series lacks availability')
        return None
    if available not in (0.0, 1.0):
        raise ValueError(f'{category} owned availability is invalid')
    if available == 0:
        return None
    current = integer(metric(values, 'processor_owned_estimate_bytes', label), 'owned bytes')
    peak = integer(metric(values, 'processor_owned_estimate_peak_bytes', label), 'owned peak')
    samples = integer(metric(values, 'processor_owned_estimate_samples_total', label), 'owned samples', True)
    if peak < current:
        raise ValueError(f'{category} owned peak below current bytes')
    return {'current': current, 'peak': peak, 'samples': samples}


def process_and_cgroup(row):
    if row.get('status') != 'observed':
        return []
    if not isinstance(row.get('groups'), list):
        raise ValueError('malformed task process groups')
    valid = []
    for group in row['groups']:
        rss = group.get('rss_bytes')
        cpu = group.get('cpu_seconds')
        cg = group.get('cgroup')
        reason = group.get('rss_unavailable_reason')
        if reason == 'group_disappeared':
            if (group.get('ownership_verified') is not True or type(group.get('members')) is not int
                    or group['members'] != 0 or rss is not None or cpu is not None):
                raise ValueError('unverified task process-group disappearance')
            continue  # No RSS, CPU, cgroup or scrape coverage from this row.
        if (type(cpu) not in (int, float) or not math.isfinite(cpu) or cpu < 0):
            raise ValueError('invalid task process-group RSS or CPU')
        if reason is None:
            if type(rss) is not int or rss <= 0:
                raise ValueError('invalid task process-group RSS or CPU')
        elif (reason != 'process_exit_transition' or rss is not None
              or type(group.get('members')) is not int or group['members'] <= 0):
            raise ValueError('unverified task process-group RSS')
        if not isinstance(cg, dict):
            raise ValueError('missing cgroup observation')
        current, peak = cg.get('memory_current'), cg.get('memory_peak')
        if (type(current) is not int or type(peak) is not int or current < 0 or peak < current
                or type(cg.get('shared_with_sampler')) is not bool):
            raise ValueError('invalid cgroup current, peak or scope')
        events = cg.get('memory_events')
        if not isinstance(events, dict) or any(type(n) is not int or n < 0 for n in events.values()):
            raise ValueError('invalid cgroup memory events')
        if reason is None:
            valid.append((rss, float(cpu), current, peak, cg['shared_with_sampler']))
    return valid


def outage_record(path):
    """Read one unambiguous key/value per line from the fixture's outage log."""
    result = {}
    for line in path.read_text().splitlines():
        if line.count('=') != 1:
            raise ValueError('malformed outage evidence record')
        key, value = line.split('=', 1)
        if (not re.fullmatch(r'[a-z][a-z0-9_]*', key) or not value
                or any(character.isspace() for character in value) or key in result):
            raise ValueError('malformed or duplicate outage evidence record')
        result[key] = value
    return result


def evaluate(evidence, require_outage=False):
    assertion = json.loads((evidence/'fixture/assertions.json').read_text())
    if assertion.get('status') != 'PASS':
        raise ValueError('independent C5 oracle did not pass')
    exits = (evidence/'fixture/exits.txt').read_text().strip()
    if exits != 'fixture_exit=0 host_cleanup_exit=0 docker_cleanup_exit=0':
        raise ValueError('fixture, host or Docker cleanup failed')
    sampler = json.loads((evidence/'sampler-status.json').read_text())
    finished = integer(int((evidence/'fixture-finished-unix-ns.txt').read_text()), 'fixture finish', True)
    if (sampler.get('reason') != 'stop_file' or sampler.get('error_type') is not None
            or integer(sampler.get('samples'), 'sampler count', True) <= 0
            or integer(sampler.get('ended_unix_ns'), 'sampler end', True) < finished):
        raise ValueError('sampler did not complete after fixture cleanup')
    rows = [json.loads(line) for line in (evidence/'samples.jsonl').read_text().splitlines()]
    if len(rows) != sampler['samples']:
        raise ValueError('sample count disagrees with lifecycle status')
    native = {role: [] for role in ROLES}
    owned = {category: [] for category in CATEGORIES}
    logical_peaks, active_peaks, request_counts, failure_counts = [], [], [], []
    process = []
    for row in rows:
        observed_ns = integer(row.get('observed_unix_ns'), 'observation time', True)
        qualified = process_and_cgroup(row)
        process.extend(qualified)
        # A loopback scrape alone is not evidence for this task's processor.
        if row.get('status') != 'observed' or not qualified or row.get('metrics') is None:
            continue
        scrape_ns = integer(row.get('metrics_scrape_unix_ns'), 'scrape time', True)
        if scrape_ns > observed_ns or observed_ns - scrape_ns > 2_000_000_000:
            raise ValueError('metrics scrape time inconsistent with observation')
        fields = series(row['metrics'])
        for role in ROLES:
            value = native_observation(fields, role, scrape_ns)
            if value is not None:
                native[role].append(value)
        for category in CATEGORIES:
            value = owned_observation(fields, category)
            if value is not None:
                owned[category].append(value)
        logical = metric(fields, 'processor_logical_buffered_payload_peak_bytes')
        if logical is not None:
            logical_peaks.append(integer(logical, 'logical payload peak'))
        active = metric(fields, 'processor_clickhouse_peak_inflight_requests')
        if active is not None:
            active_peaks.append(integer(active, 'request concurrency peak'))
        requests = metric(fields, 'processor_clickhouse_requests_started_total')
        if requests is not None:
            request_counts.append(integer(requests, 'write requests started'))
        failures = metric(fields, 'processor_clickhouse_request_failures_total')
        if failures is not None:
            failure_counts.append(integer(failures, 'write request failures'))
        current = metric(fields, 'processor_clickhouse_inflight_requests')
        if current is not None and current not in (0.0, 1.0):
            raise ValueError('storage request concurrency changed')
    if not process or not all(native.values()) or not all(owned.values()):
        raise ValueError('incomplete task, native or application measurement coverage')
    if (not logical_peaks or max(logical_peaks) <= 0
            or not active_peaks or max(active_peaks) != 1
            or not request_counts or max(request_counts) <= 0
            or not any(item[1] > 0 for item in process)
            or any(max(sample['peak'] for sample in owned[category]) <= 0 for category in CATEGORIES)):
        raise ValueError('processing, flush or resource peaks were not observed')
    if require_outage:
        outage = outage_record(evidence/'fixture/m2-outage.txt')
        before = json.loads((evidence/'fixture/m2-outage-frontier-before.json').read_text())
        during = json.loads((evidence/'fixture/m2-outage-frontier-during.json').read_text())
        pre_replay = json.loads((evidence/'fixture/m2-outage-frontier-before-replay.json').read_text())
        recovered = json.loads((evidence/'fixture/m2-outage-frontier-recovered.json').read_text())
        stopped = json.loads((evidence/'fixture/m2-outage-processor-stopped.json').read_text())
        monitor = integer(int(outage.get('baseline_monitor_pid', '')), 'baseline monitor PID', True)
        if (type(stopped.get('monitor_pid')) is not int or stopped['monitor_pid'] != monitor
                or stopped.get('group_stopped') is not True):
            raise ValueError('baseline processor group termination not verified')
        integer(stopped.get('group_id'), 'stopped processor group ID', True)
        baseline = integer(int(outage.get('failure_baseline', '')), 'outage failure baseline')
        after = integer(int(outage.get('failure_after', '')), 'outage failed requests')
        stopped_unix = integer(int(outage.get('stopped_unix', '')), 'outage stop time', True)
        restarted_unix = integer(int(outage.get('restarted_unix', '')), 'database restart time', True)
        task_id = (evidence/'fixture/task-id.txt').read_text().strip()
        topic = (evidence/'fixture/topic-generation.txt').read_text().strip()
        expected_topic = task_id + '.raw'
        expected_group = task_id + '.group'
        for frontier in (before, during, pre_replay, recovered):
            if (set(frontier) != {'group', 'topic', 'partition', 'status', 'offset'}
                    or frontier.get('group') != expected_group
                    or frontier.get('topic') != expected_topic
                    or frontier.get('partition') != 0
                    or frontier.get('status') != 'committed'):
                raise ValueError('outage frontier belongs to a different task/topic/partition')
        if (restarted_unix < stopped_unix or after <= baseline
                or not failure_counts or max(failure_counts) <= baseline
                or any(type(frontier.get('offset')) is not int
                       for frontier in (before, during, pre_replay, recovered))
                or (before['offset'], during['offset'], pre_replay['offset'], recovered['offset']) != (1, 1, 1, 2)
                or outage.get('task_id') != task_id or outage.get('topic') != expected_topic
                or outage.get('group') != expected_group or outage.get('partition') != '0'
                or outage.get('generation') != topic or outage.get('processor_label') != 'baseline'
                or outage.get('processor_stopped') != '1'
                or outage.get('source_offset_1_attempts_after_outage') != '0'
                or outage.get('database_ready') != '1' or outage.get('recovery_commit') != '2'):
            raise ValueError('outage failure, unchanged frontier, nondurable membership or recovery not proven')
        shapes = {'a-one': (0, 0), 'a-retry': (0, 0), 'a-late-retry': (0, 0),
                  'a-two': (8, 128), 'a-conflict': (8, 128),
                  'a-four': (20, 256), 'b-one': (1, 64)}
        for label, (count, width) in shapes.items():
            payload = json.loads((evidence/'fixture/inputs'/f'{label}.json').read_text())
            tags = payload['tags']
            if len(tags) != count or any(len(value) != width for value in tags.values()):
                raise ValueError(f'wrong variation input {label}')
    return {'status': 'PASS', 'samples': len(rows), 'task_group_samples': len(process),
            'peak_sampled_group_rss_bytes': max(item[0] for item in process),
            'max_sampled_group_cpu_seconds': max(item[1] for item in process),
            'peak_observed_cgroup_bytes': max(item[3] for item in process),
            'cgroup_is_shared': any(item[4] for item in process),
            'native_queue_peak_bytes': {role: max(sample['bytes'] for sample in native[role]) for role in ROLES},
            'native_queue_peak_records': {role: max(sample['records'] for sample in native[role]) for role in ROLES},
            'owned_peak_bytes': {category: max(sample['peak'] for sample in owned[category]) for category in CATEGORIES},
            'logical_payload_peak_bytes': max(logical_peaks),
            'peak_active_requests': max(active_peaks),
            'started_write_requests': max(request_counts),
            'failed_write_requests': max(failure_counts) if failure_counts else 0,
            'producer_queues_nonzero': {role: any(sample['bytes'] > 0 for sample in native[role])
                                        for role in ('alerts', 'dlq')},
            'fixture_snapshot_a': assertion['snapshot_a'], 'fixture_snapshot_b': assertion['snapshot_b'],
            'fixture_checksum_a': assertion['checksum_a'], 'fixture_checksum_b': assertion['checksum_b']}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('evidence', type=Path)
    parser.add_argument('--require-outage', action='store_true')
    args = parser.parse_args()
    print(json.dumps(evaluate(args.evidence, args.require_outage), sort_keys=True))


if __name__ == '__main__':
    main()
