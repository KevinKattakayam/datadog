#!/usr/bin/env python3
"""Live Linux attribution for the isolated diagnostic ingestor.

Call capture_launch after the existing bounded launcher is ready, before any
ingest request, then verify_log while the same process is still alive. The
task directory and launcher must not be writable by an adversary with the
same UID; these filesystem receipts are not a security boundary against one.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import time

from m2a2_c1_process_cleanup import _stat

ROOT = Path(__file__).resolve().parent.parent
PROC = Path('/proc')
TASKS = Path('/tmp')
MAX_LOG = 4 * 1024 * 1024
TRACE_MARKER = b'first single ingest timing'


class ProcessEvidenceError(ValueError):
    pass


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _owned_file(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or
                info.st_nlink != 1 or info.st_mode & 0o022):
            raise ProcessEvidenceError('unsafe_task_file')
        if info.st_size > MAX_LOG:
            raise ProcessEvidenceError('task_file_too_large')
        data = bytearray()
        while len(data) <= MAX_LOG:
            chunk = os.read(fd, min(65536, MAX_LOG + 1 - len(data)))
            if not chunk:
                break
            data.extend(chunk)
        if len(data) > MAX_LOG:
            raise ProcessEvidenceError('task_file_too_large')
        return info, bytes(data)
    finally:
        os.close(fd)


def _task_root(task_id):
    if not isinstance(task_id, str) or not re.fullmatch(r'm2a2-core-c2a-ci\.[A-Za-z0-9]{6}', task_id):
        raise ProcessEvidenceError('invalid_task_id')
    root = TASKS / task_id
    info = root.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or
            stat.S_IMODE(info.st_mode) != 0o700):
        raise ProcessEvidenceError('unsafe_task_root')
    _, task = _owned_file(root / 'task-id.txt')
    if task != (task_id + '\n').encode():
        raise ProcessEvidenceError('task_id_receipt_mismatch')
    return root


def _json_owned(path):
    _, raw = _owned_file(path)
    return json.loads(raw, object_pairs_hook=_pairs)


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ProcessEvidenceError('duplicate_json_key')
        result[key] = value
    return result


def _revision():
    return subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ROOT, capture_output=True,
                          text=True, check=True, timeout=5).stdout.strip()


def _build_revision(executable):
    """Read Go's embedded VCS provenance; absent or dirty metadata is unusable."""
    env = dict(os.environ, GOTOOLCHAIN='local')
    result = subprocess.run(['go', 'version', '-m', str(executable)], cwd=ROOT,
                            capture_output=True, text=True, check=True, timeout=5, env=env)
    settings = {}
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line.startswith('build\t'):
            continue
        key, sep, value = line[6:].partition('=')
        if sep:
            if key in settings:
                raise ProcessEvidenceError('duplicate_go_build_setting')
            settings[key] = value
    if settings.get('vcs') != 'git' or settings.get('vcs.modified') != 'false':
        raise ProcessEvidenceError('binary_source_provenance_unavailable_or_dirty')
    return settings.get('vcs.revision')


def _listener_inodes(pid, port):
    """Return this process's kernel listener sockets on the registered port."""
    sockets = set()
    for name in ('tcp', 'tcp6'):
        for line in (PROC / str(pid) / 'net' / name).read_text().splitlines()[1:]:
            fields = line.split()
            if len(fields) < 10:
                raise ProcessEvidenceError('malformed_kernel_socket_table')
            address, p = fields[1].split(':')
            # The existing server binds :18080, i.e. a wildcard address.
            if fields[3] == '0A' and int(p, 16) == port and int(address, 16) == 0:
                sockets.add(fields[9])
    held = set()
    for fd in (PROC / str(pid) / 'fd').iterdir():
        try:
            target = os.readlink(fd)
        except FileNotFoundError:
            continue
        match = re.fullmatch(r'socket:\[(\d+)\]', target)
        if match:
            held.add(match.group(1))
    matches = sockets & held
    if len(matches) != 1:
        raise ProcessEvidenceError('listener_not_owned_or_ambiguous')
    return sorted(matches)


def _observe(task_id, revision, binary_sha256, config_sha256):
    root = _task_root(task_id)
    if (not re.fullmatch(r'[0-9a-f]{40}', revision) or _revision() != revision or
            not re.fullmatch(r'[0-9a-f]{64}', binary_sha256) or
            not re.fullmatch(r'[0-9a-f]{64}', config_sha256)):
        raise ProcessEvidenceError('source_or_runtime_provenance_invalid')
    ident = _json_owned(root / 'ingestor-identity.json')
    launch = _json_owned(root / 'ingestor-launch.json')
    status = _json_owned(root / 'ingestor-runner-status.json')
    pid = ident.get('monitor_pid')
    if (set(ident) != {'task_id', 'role', 'monitor_pid', 'monitor_start_ticks', 'status_file'} or
            ident['task_id'] != task_id or ident['role'] != 'ingestor' or type(pid) is not int or pid <= 1 or
            ident['status_file'] != str(root / 'ingestor-runner-status.json') or
            status.get('monitor_pid') != pid or status.get('group_stopped') is not False or
            type(status.get('group_id')) is not int or status['group_id'] <= 1 or
            launch.get('task_id') != task_id or launch.get('role') != 'ingestor' or
            launch.get('binary_sha256') != binary_sha256):
        raise ProcessEvidenceError('launcher_receipt_invalid')
    monitor_state, _, monitor_start = _stat(PROC / str(pid) / 'stat')
    if monitor_state == 'Z' or monitor_start != ident['monitor_start_ticks']:
        raise ProcessEvidenceError('monitor_pid_reused_or_exited')
    cmd = (PROC / str(pid) / 'cmdline').read_bytes().split(b'\0')
    if (b'scripts/run_bounded.py' not in cmd or b'--status-file' not in cmd or
            str(root / 'ingestor-runner-status.json').encode() not in cmd):
        raise ProcessEvidenceError('monitor_command_mismatch')
    child = status['group_id']
    state, pgid, child_start = _stat(PROC / str(child) / 'stat')
    if state == 'Z' or pgid != child:
        raise ProcessEvidenceError('ingestor_process_group_invalid')
    for entry in PROC.iterdir():
        if not entry.name.isdigit() or int(entry.name) == child:
            continue
        try:
            member_state, member_group, _ = _stat(entry / 'stat')
        except FileNotFoundError:
            continue
        if member_state != 'Z' and member_group == child:
            raise ProcessEvidenceError('unexpected_process_group_member')
    proc_stat = (PROC / str(child) / 'stat').read_text()
    ppid = int(proc_stat[proc_stat.rfind(')') + 1:].split()[1])
    if ppid != pid or (PROC / str(child)).stat().st_uid != os.getuid():
        raise ProcessEvidenceError('ingestor_parent_or_owner_invalid')
    exe = PROC / str(child) / 'exe'
    if os.readlink(exe) != launch.get('binary'):
        raise ProcessEvidenceError('ingestor_executable_path_mismatch')
    with exe.open('rb') as stream:
        if hashlib.file_digest(stream, 'sha256').hexdigest() != binary_sha256:
            raise ProcessEvidenceError('ingestor_executable_digest_mismatch')
    if _build_revision(exe) != revision:
        raise ProcessEvidenceError('ingestor_binary_source_revision_mismatch')
    environ = (PROC / str(child) / 'environ').read_bytes().split(b'\0')
    _, generation_raw = _owned_file(root / 'topic-generation.txt')
    generation = generation_raw.decode().strip()
    if not re.fullmatch(r'kafka-id:[0-9a-f]{32}', generation):
        raise ProcessEvidenceError('topic_generation_invalid')
    wanted = {'KAFKA_BOOTSTRAP_SERVERS': 'localhost:29096', 'KAFKA_TOPIC_RAW': task_id + '.raw',
              'KAFKA_TOPIC_GENERATION': generation,
              'API_KEYS_PATH': str(root / 'api-keys'), 'INGESTOR_PORT': '18080',
              'INGESTOR_DRAIN_DELAY_SECONDS': '1'}
    env = {}
    for item in environ:
        key, sep, value = item.partition(b'=')
        if sep and key.decode(errors='ignore') in wanted:
            k = key.decode(); env.setdefault(k, []).append(value.decode())
    if any(env.get(k) != [v] for k, v in wanted.items()):
        raise ProcessEvidenceError('ingestor_runtime_environment_mismatch')
    config = {'bootstrap': 'localhost:29096', 'topic': '{task}.raw',
              'generation_file': 'topic-generation.txt', 'auth_file': 'api-keys',
              'port': 18080, 'drain_delay_seconds': 1}
    if _sha((json.dumps(config, sort_keys=True, separators=(',', ':')) + '\n').encode()) != config_sha256:
        raise ProcessEvidenceError('ingestor_config_digest_mismatch')
    log, raw = _owned_file(root / 'ingestor.log')
    for number in (1, 2):
        target = (PROC / str(child) / 'fd' / str(number)).stat()
        if (target.st_dev, target.st_ino) != (log.st_dev, log.st_ino):
            raise ProcessEvidenceError('ingestor_log_descriptor_mismatch')
    listeners = _listener_inodes(child, 18080)
    return root, raw, {'task_id': task_id, 'revision': revision, 'binary_sha256': binary_sha256,
        'config_sha256': config_sha256, 'monitor_pid': pid, 'monitor_start_ticks': monitor_start,
        'pid': child, 'process_start_ticks': child_start, 'process_group': pgid,
        'log_device': log.st_dev, 'log_inode': log.st_ino, 'listener_inodes': listeners}


def capture_launch(task_id, revision, binary_sha256, config_sha256):
    """Create a task-owned launch baseline before the first diagnostic request."""
    try:
        root, raw, evidence = _observe(task_id, revision, binary_sha256, config_sha256)
        if TRACE_MARKER in raw or (raw and not raw.endswith(b'\n')):
            raise ProcessEvidenceError('trace_exists_before_launch_baseline')
        evidence.update(log_prefix_bytes=len(raw), log_prefix_sha256=_sha(raw),
                        collected_monotonic_ns=time.monotonic_ns())
        path = root / 'diagnostic-ingestor-launch.json'
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, 'wb') as stream:
            stream.write((json.dumps(evidence, sort_keys=True, separators=(',', ':')) + '\n').encode())
            stream.flush(); os.fsync(stream.fileno())
        directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return path
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise ProcessEvidenceError('launch_evidence_not_verified') from exc


def verify_log(task_id, revision, binary_sha256, config_sha256):
    """Recheck live OS identity and extract only the post-baseline trace."""
    try:
        root, raw, observed = _observe(task_id, revision, binary_sha256, config_sha256)
        baseline = _json_owned(root / 'diagnostic-ingestor-launch.json')
        if not isinstance(baseline, dict) or set(baseline) != set(observed) | {
                'log_prefix_bytes', 'log_prefix_sha256', 'collected_monotonic_ns'}:
            raise ProcessEvidenceError('launch_baseline_invalid')
        if (type(baseline['collected_monotonic_ns']) is not int or
                not 0 < baseline['collected_monotonic_ns'] <= time.monotonic_ns()):
            raise ProcessEvidenceError('launch_clock_invalid')
        if any(baseline[k] != v for k, v in observed.items()):
            raise ProcessEvidenceError('process_or_log_identity_changed')
        size = baseline['log_prefix_bytes']
        if (type(size) is not int or size < 0 or size > len(raw) or
                _sha(raw[:size]) != baseline['log_prefix_sha256'] or TRACE_MARKER in raw[:size]):
            raise ProcessEvidenceError('log_prefix_changed_or_truncated')
        rows = []
        for line in raw[size:].splitlines():
            if TRACE_MARKER not in line:
                continue
            rows.append(json.loads(line, object_pairs_hook=_pairs))
        _, final_raw, final_observed = _observe(task_id, revision, binary_sha256, config_sha256)
        if final_observed != observed or final_raw != raw:
            raise ProcessEvidenceError('process_or_log_changed_during_verification')
        return rows
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise ProcessEvidenceError('live_process_or_log_not_verified') from exc
