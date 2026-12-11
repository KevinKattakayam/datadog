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
start = time.monotonic()
peak_rss = 0
reason = None
while proc.poll() is None:
    stats = mem()
    swapped = stats['SwapTotal'] - stats['SwapFree']
    ps = subprocess.run(['ps','-eo','pgid=,rss='], capture_output=True, text=True).stdout
    rss = sum(int(row.split()[1])*1024 for row in ps.splitlines() if len(row.split())==2 and row.split()[0]==str(proc.pid))
    peak_rss = max(peak_rss, rss)
    if time.monotonic()-start > a.timeout: reason='timeout'
    elif a.rss_mib is not None and rss > a.rss_mib*1024**2: reason='process-group RSS budget exceeded'
    elif stats['MemAvailable'] < a.reserve_gib*1024**3: reason='host reserve exhausted'
    elif swapped-baseline > 512*1024**2: reason='swap growth exceeded 512 MiB'
    elif pressure() > 5: reason='full memory pressure avg10 exceeded 5%'
    if reason:
        os.killpg(proc.pid, signal.SIGTERM)
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired: os.killpg(proc.pid, signal.SIGKILL)
        break
    time.sleep(.5)
rc = proc.wait()
print(json.dumps({'command':cmd,'exit_code':rc,'stop_reason':reason,'peak_process_group_rss_bytes':peak_rss,'elapsed_seconds':round(time.monotonic()-start,2)}))
raise SystemExit(124 if reason else rc)
