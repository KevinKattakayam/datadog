#!/usr/bin/env python3
"""Read-only Linux admission gate. No workload is started. Exit 2 denies admission."""
import argparse, json, os, shutil, subprocess
from pathlib import Path
from cgroup_preflight import inspect
p = argparse.ArgumentParser()
p.add_argument("profile", choices=["static", "go", "rust-focused", "rust-full", "clickhouse-local", "kafka-clickhouse-local", "m1b-distributed-small", "m1b-distributed-rebalance", "m1b-crash-minimal", "m1b-ack-small", "stack", "chaos", "benchmark"])
a = p.parse_args()
# Conservative incremental peak estimates, not measured hard maxima; retain 2 GiB reserve.
# Focused Rust applies only to one-job incremental unit/contract builds with warm artifacts.
# Incremental peak RAM and disk estimates in GiB. A warm incremental,
# single-job Rust test build is admitted separately from the full regression.
peaks = {"static": (0.25, 0.1), "go": (2, 3),
         "rust-focused": (2.5, 3), "rust-full": (4, 8),
         # One isolated ClickHouse container hard-capped at 1 GiB, plus
         # daemon/client overhead; never a complete Compose stack.
         "clickhouse-local": (2, 3),
         # One 1 GiB Kafka broker, one 1 GiB ClickHouse server, a prebuilt
         # processor and daemon/client overhead. No application Compose stack.
         "kafka-clickhouse-local": (3, 5),
         # Prebuilt binaries only, one 1 GiB Kafka broker (512 MiB heap),
         # one 768 MiB ClickHouse, one 384 MiB processor, 128 MiB harness,
         # and 256 MiB daemon/client allowance. Container/cgroup caps and
         # a separate runtime monitor are mandatory; not a Compose stack.
         "m1b-distributed-small": (2.5, 3),
         # One additional 384 MiB processor for bounded rebalance fixtures.
         "m1b-distributed-rebalance": (2.875, 3),
         # One prebuilt processor and one record: Kafka 768 MiB, CH 512 MiB,
         # processor sampled RSS ceiling 256 MiB, daemon/client 256 MiB.
         # Prior measured peaks: 490/340/16 MiB respectively. No ingestor.
         "m1b-crash-minimal": (1.75, 3),
         # One prebuilt record: Kafka 768, CH 768, processor sampled 256,
         # proxy sampled 64, daemon/client 192 MiB = 2 GiB total.
         # CH retains its previously validated 768 MiB cap (512 MiB hit max).
         "m1b-ack-small": (2, 3),
         "stack": (8, 15), "chaos": (10, 20), "benchmark": (12, 25)}
GiB = 1024**3
mem = {s.split(':')[0]: int(s.split()[1])*1024 for s in Path('/proc/meminfo').read_text().splitlines()}
reasons = []
headrooms = [mem['MemAvailable']]
cgroups, cgroup_headrooms, cgroup_reasons = inspect(
    Path('/proc/self/cgroup').read_text(),
    Path('/proc/self/mountinfo').read_text(),
    Path('/sys/fs/cgroup'),
)
headrooms.extend(cgroup_headrooms)
reasons.extend(cgroup_reasons)
peak, disk = peaks[a.profile]
free = {str(Path(x).resolve()): shutil.disk_usage(x).free for x in ('.','/tmp')}
if min(headrooms) < (peak+2)*GiB: reasons.append('insufficient memory including 2 GiB reserve')
if min(free.values()) < (disk+2)*GiB: reasons.append('insufficient disk including 2 GiB reserve')
load = os.getloadavg()
cpus = len(os.sched_getaffinity(0))
if load[0] > cpus*.75: reasons.append('host CPU load exceeds conservative threshold')
for cg in cgroups:
    v = cg.get('cpu.max')
    if v and v.split()[0] != 'max' and int(v.split()[0])/int(v.split()[1]) < 1:
        reasons.append('less than one cgroup CPU available')
# Swap is reported but never counted as usable build capacity.
if mem['SwapTotal']-mem['SwapFree'] > GiB: reasons.append('more than 1 GiB swap already occupied')
workloads = subprocess.run(['ps','-eo','pid,comm,rss,pcpu','--sort=-rss'], capture_output=True, text=True).stdout.splitlines()[:16]
docker = None
if a.profile in ('clickhouse-local','kafka-clickhouse-local','m1b-distributed-small','m1b-distributed-rebalance','m1b-crash-minimal','m1b-ack-small','stack','chaos','benchmark'):
    try:
        r = subprocess.run(['docker','info','--format','{{json .}}'], capture_output=True, text=True, timeout=5)
        docker = {'exit_code':r.returncode, 'stderr':r.stderr.strip()}
        if r.returncode: reasons.append('container inventory unavailable')
        else:
            r = subprocess.run(['docker','ps','--format','{{.Names}} {{.Status}}'], capture_output=True, text=True, timeout=5)
            docker['workloads'] = r.stdout.splitlines()
            if r.returncode: reasons.append('container workload inventory failed')
    except (OSError, subprocess.TimeoutExpired): reasons.append('Docker unavailable')
# Static checks are separately admitted: no compilation, services or load generation.
if a.profile == 'static':
    reasons = [s for s in reasons if not s.startswith('cgroup')]
print(json.dumps({'profile':a.profile,'incremental_peak_estimate_gib':peak,'reserve_gib':2,'host_memory':mem,'effective_headroom_bytes':min(headrooms),'cgroups':cgroups,'affinity_cpus':cpus,'load':load,'disk_free_bytes':free,'visible_workloads':workloads,'docker':docker,'admitted':not reasons,'reasons':reasons}, indent=2))
raise SystemExit(2 if reasons else 0)
