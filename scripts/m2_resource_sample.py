#!/usr/bin/env python3
"""Bounded, read-only sampler for a task-owned M1C processor fixture.

The C5 fixture writes its task id before starting a processor. This observer
never signals a process, scans only registered processor groups, and retains
only fixed resource metrics. Shared cgroup readings are explicitly labeled.
"""
import argparse
import json
import os
from pathlib import Path
import re
import time
from urllib.parse import urlsplit
from urllib.request import urlopen

METRICS = (
    'processor_native_', 'processor_owned_estimate_',
    'processor_logical_buffered_payload_bytes', 'processor_detector_series_tracked',
    'processor_logical_buffered_payload_peak_bytes',
    'processor_clickhouse_timeouts_total',
    'processor_clickhouse_inflight_requests',
    'processor_clickhouse_peak_inflight_requests',
    'processor_clickhouse_requests_started_total',
    'processor_clickhouse_request_failures_total',
    'processor_clickhouse_write_duration_seconds_sum',
    'processor_clickhouse_write_duration_seconds_count',
)
TASK_ID = re.compile(r'(?:m1c-c5|m2a2-(?:s0|s1)|m2a2-c1-(?:steady|burst))-ci\.[A-Za-z0-9]{6}\Z')


def zero_resident_exit(entry, start_time):
    for _ in range(3):
        try:
            later = (entry/'stat').read_text().rsplit(')', 1)[1].split()
        except FileNotFoundError:
            return True
        if later[19] != start_time:
            return False  # PID reuse cannot prove this task's exit.
        if later[0] in ('Z', 'X', 'x'):
            return True
        time.sleep(.01)
    return False


def proc_stat(pid):
    return (Path(f'/proc/{pid}')/'stat').read_text().rsplit(')', 1)[1].split()


def group_disappeared(status, monitor_pid, group_id, monitor_start, leader_start):
    try:
        state = json.loads(status.read_text())
        monitor = proc_stat(monitor_pid)
        if (state.get('monitor_pid') != monitor_pid or state.get('group_id') != group_id
                or type(state.get('group_stopped')) is not bool or monitor[19] != monitor_start
                or b'scripts/run_bounded.py' not in (command := Path(f'/proc/{monitor_pid}/cmdline').read_bytes())
                or str(status).encode() not in command):
            return False
        if proc_group(group_id)['members'] != 0:
            return False
        try:
            leader = proc_stat(group_id)
        except FileNotFoundError:
            try:
                os.getpgid(group_id)
            except ProcessLookupError:
                return True
            return False
        return (leader[19] == leader_start and int(leader[2]) == group_id
                and leader[0] in ('Z', 'X', 'x'))
    except (OSError, ValueError, IndexError, KeyError):
        return False


def proc_group(pgid):
    page = os.sysconf('SC_PAGE_SIZE')
    ticks = os.sysconf('SC_CLK_TCK')
    rss = cpu = members = 0
    exiting = unverified_zero = 0
    for entry in Path('/proc').iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            stat = (entry/'stat').read_text().rsplit(')', 1)[1].split()
            if int(stat[2]) != pgid or stat[0] == 'Z':
                continue
            resident = int((entry/'statm').read_text().split()[1])
            if resident < 0:
                raise ValueError('negative resident pages')
            if resident == 0:
                # statm can reach zero while a process is disappearing. Only
                # classify that transition after /proc confirms the same PID
                # has exited; a still-live zero-RSS task is unverified.
                if zero_resident_exit(entry, stat[19]):
                    exiting += 1
                else:
                    unverified_zero += 1
            rss += resident * page
            cpu += (int(stat[11]) + int(stat[12])) / ticks
            members += 1
        except FileNotFoundError:
            continue  # process exited during the scan
    reason = ('unverified_zero_resident' if unverified_zero else
              'process_exit_transition' if exiting else None)
    return {'members': members, 'rss_bytes': None if reason else rss,
            'rss_unavailable_reason': reason, 'cpu_seconds': cpu}


def cgroup(pid):
    try:
        lines = Path(f'/proc/{pid}/cgroup').read_text().splitlines()
        path = next(line.split(':', 2)[2] for line in lines if line.startswith('0::'))
        root = Path('/sys/fs/cgroup') / path.lstrip('/')
        own = Path('/proc/self/cgroup').read_text()
        values = {'shared_with_sampler': f'0::{path}' in own.splitlines()}
        for name in ('memory.current', 'memory.peak', 'memory.max'):
            value = (root/name).read_text().strip()
            values[name.replace('.', '_')] = None if value == 'max' else int(value)
        values['memory_events'] = {parts[0]: int(parts[1]) for line in
            (root/'memory.events').read_text().splitlines() if len(parts := line.split()) == 2}
        return values
    except (OSError, ValueError, StopIteration):
        return None


def host_resources():
    """Capture the host-wide swap and PSI sample used by the bounded runner."""
    values = {}
    for line in Path('/proc/meminfo').read_text().splitlines():
        key, _, rest = line.partition(':')
        if key in ('MemAvailable', 'SwapTotal', 'SwapFree'):
            fields = rest.split()
            if len(fields) < 2 or fields[1] != 'kB':
                raise ValueError('malformed host memory observation')
            values[key] = int(fields[0]) * 1024
    if set(values) != {'MemAvailable', 'SwapTotal', 'SwapFree'} or values['SwapFree'] > values['SwapTotal']:
        raise ValueError('incomplete host memory observation')
    pressure = {}
    for line in Path('/proc/pressure/memory').read_text().splitlines():
        fields = line.split()
        if not fields or fields[0] not in ('some', 'full'):
            continue
        row = dict(field.split('=', 1) for field in fields[1:] if '=' in field)
        if not {'avg10', 'total'} <= row.keys():
            raise ValueError('malformed host memory pressure observation')
        pressure[fields[0]] = {'avg10': float(row['avg10']), 'total_us': int(row['total'])}
    if set(pressure) != {'some', 'full'}:
        raise ValueError('incomplete host memory pressure observation')
    return {'mem_available_bytes': values['MemAvailable'],
            'swap_total_bytes': values['SwapTotal'], 'swap_free_bytes': values['SwapFree'],
            'swap_used_bytes': values['SwapTotal'] - values['SwapFree'],
            'memory_pressure': pressure}


def metrics(url):
    parsed = urlsplit(url)
    if parsed.scheme != 'http' or parsed.hostname not in ('127.0.0.1', 'localhost') or parsed.path != '/metrics':
        raise ValueError('metrics URL must be loopback HTTP /metrics')
    with urlopen(url, timeout=0.5) as response:
        body = response.read(524289)
    if len(body) > 524288:
        raise ValueError('metrics response exceeds sampler limit')
    return [line for line in body.decode('utf-8').splitlines()
            if line.startswith(METRICS) and not line.startswith('#')]


def sample(task_id_file, url):
    if not task_id_file.is_file():
        return {'status': 'waiting_for_task'}
    task_id = task_id_file.read_text().strip()
    if '/' in task_id or '\\' in task_id:
        raise ValueError('unexpected task id')
    if not TASK_ID.fullmatch(task_id):
        return {'status': 'waiting_for_task'}  # publication may be incomplete
    task = Path('/tmp') / task_id
    groups = []
    for status in sorted(task.glob('processor-*-status.json')):
        try:
            state = json.loads(status.read_text())
            pid, pgid = state['monitor_pid'], state['group_id']
            if type(pid) is not int or type(pgid) is not int or type(state['group_stopped']) is not bool:
                raise ValueError('malformed lifecycle status')
            if state['group_stopped']:
                continue
            command = Path(f'/proc/{pid}/cmdline').read_bytes().replace(b'\0', b' ')
            if b'scripts/run_bounded.py' not in command or str(status).encode() not in command:
                continue  # stale status or PID reuse; never sample an unrelated group
            if os.getpgid(pgid) != pgid:
                continue
            monitor_start = proc_stat(pid)[19]
            leader_start = proc_stat(pgid)[19]
            measured = proc_group(pgid)
            if measured['members'] == 0:
                verified = group_disappeared(status, pid, pgid, monitor_start, leader_start)
                measured.update(rss_bytes=None, cpu_seconds=None,
                                rss_unavailable_reason=('group_disappeared' if verified else
                                                        'unverified_group_disappearance'),
                                ownership_verified=verified)
            groups.append({'phase': status.name.removesuffix('-status.json'),
                           'monitor_pid': pid, 'group_id': pgid,
                           **measured, 'cgroup': cgroup(pgid)})
        except (FileNotFoundError, ProcessLookupError):
            continue
    result = {'status': 'observed' if groups else 'waiting_for_processor', 'groups': groups}
    try:
        result['metrics'] = metrics(url)
        result['metrics_scrape_unix_ns'] = time.time_ns()
    except (OSError, ValueError, UnicodeError):
        result['metrics'] = None
        result['metrics_scrape_unix_ns'] = None
    return result


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--task-id-file', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--stop-file', type=Path, required=True)
    parser.add_argument('--status-file', type=Path, required=True)
    parser.add_argument('--metrics-url', default='http://127.0.0.1:19194/metrics')
    parser.add_argument('--interval-seconds', type=float, default=1.0)
    parser.add_argument('--max-seconds', type=int, default=1200)
    args = parser.parse_args(argv)
    if not 0.5 <= args.interval_seconds <= 10 or not 1 <= args.max_seconds <= 1800:
        parser.error('sampler interval or duration outside fixed bounds')
    deadline = time.monotonic() + args.max_seconds
    count = 0
    reason = 'deadline'
    error = None
    try:
        with args.output.open('w') as out:
            while time.monotonic() < deadline:
                if args.stop_file.exists():
                    reason = 'stop_file'
                    break
                observation = sample(args.task_id_file, args.metrics_url)
                row = {'observed_unix_ns': time.time_ns(),
                       'host_resources': host_resources(), **observation}
                out.write(json.dumps(row, sort_keys=True) + '\n')
                out.flush()
                count += 1
                time.sleep(args.interval_seconds)
    except (OSError, ValueError, KeyError, RuntimeError) as exc:
        reason, error = 'error', type(exc).__name__
    status = {'reason': reason, 'samples': count, 'ended_unix_ns': time.time_ns(),
              'error_type': error}
    args.status_file.write_text(json.dumps(status, sort_keys=True) + '\n')
    print(json.dumps(status, sort_keys=True))
    return 0 if reason == 'stop_file' and count > 0 else 124 if reason == 'deadline' else 1


if __name__ == '__main__':
    raise SystemExit(main())
