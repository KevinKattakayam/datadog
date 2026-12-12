#!/usr/bin/env python3
"""Run one task-owned process group with wall time and pressure stop conditions."""
import argparse
import json
import os
import resource
import signal
import subprocess
import time
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument('--timeout', type=int, default=300)
p.add_argument('--address-gib', type=float, default=4)
p.add_argument('--reserve-gib', type=float, default=2)
p.add_argument('--rss-mib', type=float, default=None,
               help='sampled aggregate RSS ceiling for this task-owned process group')
p.add_argument('--status-file', type=Path, help='task-owned runner lifecycle evidence')
p.add_argument('command', nargs=argparse.REMAINDER)
a = p.parse_args()
cmd = a.command[1:] if a.command[:1] == ['--'] else a.command
if not cmd:
    p.error('command required')
def mem():
    return {x.split(':')[0]: int(x.split()[1])*1024 for x in Path('/proc/meminfo').read_text().splitlines()}
def pressure():
    for line in Path('/proc/pressure/memory').read_text().splitlines():
        if line.startswith('full '):
            return float(line.split('avg10=')[1].split()[0])
    return 0.0
baseline = mem()['SwapTotal'] - mem()['SwapFree']
limit = int(a.address_gib * 1024**3)
def setup():
    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
proc = subprocess.Popen(cmd, start_new_session=True, preexec_fn=setup)
if a.status_file:
    a.status_file.write_text(json.dumps({'monitor_pid': os.getpid(), 'group_id': proc.pid, 'group_stopped': False}) + '\n')
start = time.monotonic()
peak_rss = 0
reason = None
def on_signal(signum, _frame):
    global reason
    reason = f'signal {signum}'

signal.signal(signal.SIGTERM, on_signal)
signal.signal(signal.SIGINT, on_signal)

def child_exited():
    # WNOWAIT keeps the session leader's PID reserved until group cleanup,
    # preventing an unrelated process group from reusing that numeric PGID.
    return os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None

def group_members():
    result = subprocess.run(['ps', '-eo', 'pgid=,pid=,stat='], capture_output=True, text=True, check=True)
    return [int(fields[1]) for line in result.stdout.splitlines()
            if len(fields := line.split()) == 3 and fields[0] == str(proc.pid) and not fields[2].startswith('Z')]

def stop_group():
    # The child is a new session leader. Its PGID cannot be reused while any
    # member remains; never signal a PID discovered by name or listening port.
    for sig, deadline in ((signal.SIGTERM, 5), (signal.SIGKILL, 3)):
        if not group_members():
            break
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            pass
        until = time.monotonic() + deadline
        while group_members() and time.monotonic() < until:
            time.sleep(.1)
    if group_members():
        raise RuntimeError(f'task process group {proc.pid} did not stop')

try:
    while not child_exited() and reason is None:
        stats = mem()
        swapped = stats['SwapTotal'] - stats['SwapFree']
        ps = subprocess.run(['ps','-eo','pgid=,rss='], capture_output=True, text=True, check=True).stdout
        rss = sum(int(row.split()[1])*1024 for row in ps.splitlines() if len(row.split())==2 and row.split()[0]==str(proc.pid))
        peak_rss = max(peak_rss, rss)
        if time.monotonic()-start > a.timeout: reason='timeout'
        elif a.rss_mib is not None and rss > a.rss_mib*1024**2: reason='process-group RSS budget exceeded'
        elif stats['MemAvailable'] < a.reserve_gib*1024**3: reason='host reserve exhausted'
        elif swapped-baseline > 512*1024**2: reason='swap growth exceeded 512 MiB'
        elif pressure() > 5: reason='full memory pressure avg10 exceeded 5%'
        if reason is None:
            time.sleep(.5)
finally:
    try:
        stop_group()
    finally:
        if a.status_file:
            a.status_file.write_text(json.dumps({'monitor_pid': os.getpid(), 'group_id': proc.pid, 'group_stopped': not group_members()}) + '\n')
rc = proc.wait()
print(json.dumps({'command':cmd,'exit_code':rc,'stop_reason':reason,'peak_process_group_rss_bytes':peak_rss,'elapsed_seconds':round(time.monotonic()-start,2)}))
raise SystemExit(124 if reason == 'timeout' else 128 + int(reason.split()[1]) if reason and reason.startswith('signal ') else 124 if reason else rc)
