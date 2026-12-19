#!/usr/bin/env python3
"""Verify C1 process teardown from durable task-owned lifecycle evidence."""
from __future__ import annotations

import argparse
import errno
import json
import os
from pathlib import Path
import re
import tempfile

ROLES = ("ingestor", "processor", "proxy", "sampler")
TASK = re.compile(r"m2a2-(?:c1-(?:steady|burst)|core-(?:c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}\Z")


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate JSON key")
        out[key] = value
    return out


def _read_json(path: Path):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"missing or unsafe {path.name}")
    return json.loads(path.read_bytes(), object_pairs_hook=_pairs,
                      parse_constant=lambda value: (_ for _ in ()).throw(
                          ValueError(f"invalid JSON constant {value}")))


def _stat(path: Path):
    """Return (state, process-group-id, start-ticks) from one /proc stat file."""
    raw = path.read_text()
    close = raw.rfind(")")
    if close < 0:
        raise ValueError("malformed proc stat")
    fields = raw[close + 1:].strip().split()
    if len(fields) < 20:
        raise ValueError("short proc stat")
    state = fields[0]
    pgid = int(fields[2])  # field 5
    start_ticks = fields[19]  # field 22
    if state not in "RSDZTtWXxKPI" or pgid <= 0 or not start_ticks.isdigit():
        raise ValueError("invalid proc stat identity")
    return state, pgid, start_ticks


def _proc_observation(proc_root: Path, pid: int, expected_start: str):
    entry = proc_root / str(pid)
    try:
        state, _pgid, actual_start = _stat(entry / "stat")
    except FileNotFoundError:
        return "absent", None
    except PermissionError:
        return "unknown", "cannot inspect registered monitor identity"
    except (OSError, ValueError) as exc:
        return "unknown", f"cannot validate registered monitor identity: {type(exc).__name__}"
    if actual_start != expected_start:
        return "pid_reused_or_identity_changed", "monitor PID start-time differs from durable identity"
    if state == "Z":
        return "zombie", "registered monitor remains an unreaped zombie"
    return "running", "registered monitor is still running"


def _visible_group_members(proc_root: Path, group_id: int):
    """Best-effort attribution used only after the kernel says a PGID exists."""
    members = []
    try:
        entries = list(proc_root.iterdir())
    except OSError as exc:
        return None, f"cannot inspect process table: {type(exc).__name__}"
    for entry in entries:
        if not entry.name.isdigit():
            continue
        try:
            state, pgid, _start = _stat(entry / "stat")
        except FileNotFoundError:
            continue
        except (PermissionError, OSError, ValueError):
            # When the group exists, an unreadable row prevents attribution.
            return None, "process table contains an unreadable identity"
        if pgid == group_id and state != "Z":
            members.append(int(entry.name))
    return sorted(members), None


def _terminated_group_observation(proc_root: Path, group_id: int):
    """Require durable monitor confirmation and kernel-observed PGID absence.

    killpg(..., 0) is not used as a positive liveness proof: success can mean
    either a surviving member or numeric PGID reuse, and EPERM is ambiguous.
    Only ESRCH proves that no process currently belongs to that group. If the
    group still exists, a /proc scan can identify live members for diagnostics,
    but the result always fails closed, including reuse and inaccessible state.
    """
    try:
        os.killpg(group_id, 0)
    except ProcessLookupError:
        return [], None
    except PermissionError:
        return None, "permission denied while probing registered process group"
    except OSError as exc:
        if exc.errno == errno.ESRCH:
            return [], None
        return None, f"cannot probe registered process group: {type(exc).__name__}"

    members, scan_error = _visible_group_members(proc_root, group_id)
    if members:
        return members, "runner process group still has live members"
    if scan_error:
        return None, "registered process group exists and membership is ambiguous: " + scan_error
    return [], "process group ID still exists; active membership or PGID reuse is ambiguous"


def _atomic_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix="." + path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(name, 0o600)
        os.replace(name, path)
        dirfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
    finally:
        Path(name).unlink(missing_ok=True)


def verify_task_process_cleanup(task_root: Path, evidence_dir: Path, task_id: str,
                                *, proc_root: Path = Path("/proc"),
                                roles=ROLES, registration_name="host-process-registered.tsv",
                                receipt_name="host-process-cleanup.json",
                                require_all=False) -> dict:
    task_root, evidence_dir, proc_root = Path(task_root), Path(evidence_dir), Path(proc_root)
    reasons = []
    records = []
    if not TASK.fullmatch(task_id):
        reasons.append("invalid C1 task identity")
    if task_root.is_symlink() or not task_root.is_dir():
        reasons.append("task root is missing or unsafe")
    if evidence_dir.is_symlink() or not evidence_dir.is_dir():
        reasons.append("evidence directory is missing or unsafe")

    registrations = []
    registration_missing = False
    registration_path = task_root / registration_name
    if task_root.is_dir() and not task_root.is_symlink():
        try:
            if registration_path.is_symlink() or not registration_path.is_file():
                if registration_path.is_symlink():
                    raise ValueError(f"unsafe {registration_name}")
                registration_missing = True
                data = b""
            else:
                data = registration_path.read_bytes()
            if len(data) > 100_000 or (data and not data.endswith(b"\n")):
                raise ValueError("malformed or oversized process registration evidence")
            for line in data.decode("utf-8").splitlines():
                fields = line.split("\t")
                if len(fields) != 2 or not fields[0].isdigit():
                    raise ValueError("malformed process registration row")
                registrations.append((int(fields[0]), fields[1]))
            if len(set(registrations)) != len(registrations) or len({pid for pid, _ in registrations}) != len(registrations):
                raise ValueError("duplicate process registration")
        except (OSError, UnicodeError, ValueError) as exc:
            reasons.append(str(exc))

    launch_roles = set()
    identity_roles = set()
    status_roles = set()
    for role in roles:
        launch = task_root / f"{role}-launch.json"
        identity_path = task_root / f"{role}-identity.json"
        status_path = task_root / f"{role}-runner-status.json"
        if launch.exists() or launch.is_symlink():
            launch_roles.add(role)
        if identity_path.exists() or identity_path.is_symlink():
            identity_roles.add(role)
        if status_path.exists() or status_path.is_symlink():
            status_roles.add(role)

    registered_roles = set()
    for _pid, registered_path in registrations:
        registered = Path(registered_path)
        role = next((candidate for candidate in roles
                     if registered.name == f"{candidate}-runner-status.json" and
                     registered.parent.name == task_id), None)
        if role is None:
            reasons.append("registration references an unexpected runner-status path")
        elif role in registered_roles:
            reasons.append(f"duplicate registration for {role}")
        else:
            registered_roles.add(role)

    expected_roles = launch_roles | identity_roles | status_roles | registered_roles
    if registration_missing and (expected_roles or require_all):
        reasons.append(f"missing {registration_name} for launched task processes")
    if require_all and expected_roles != set(roles):
        reasons.append("required task process registration is incomplete")
    for role in roles:
        if role not in expected_roles:
            continue
        launch_path = task_root / f"{role}-launch.json"
        identity_path = task_root / f"{role}-identity.json"
        status_path = task_root / f"{role}-runner-status.json"
        row = {"role": role, "disposition": "unverified"}
        try:
            launch = _read_json(launch_path)
            if launch.get("task_id") != task_id or launch.get("role") != role:
                raise ValueError("launch receipt does not match task process role")
            identity = _read_json(identity_path)
            if (set(identity) != {"task_id", "role", "monitor_pid", "monitor_start_ticks", "status_file"} or
                    identity.get("task_id") != task_id or identity.get("role") != role or
                    type(identity.get("monitor_pid")) is not int or not 1 < identity["monitor_pid"] <= 2_147_483_647 or
                    not isinstance(identity.get("monitor_start_ticks"), str) or
                    not identity["monitor_start_ticks"].isdigit() or
                    Path(identity.get("status_file", "")).name != f"{role}-runner-status.json" or
                    Path(identity.get("status_file", "")).parent.name != task_id):
                raise ValueError("invalid durable process identity")
            pid, ticks = identity["monitor_pid"], identity["monitor_start_ticks"]
            row.update(monitor_pid=pid, monitor_start_ticks=ticks)
            if (pid, identity["status_file"]) not in registrations:
                raise ValueError("process identity is absent from registration evidence")
            status = _read_json(status_path)
            if (set(status) != {"monitor_pid", "group_id", "group_stopped"} or
                    status.get("monitor_pid") != pid or type(status.get("group_id")) is not int or
                    not 1 < status["group_id"] <= 2_147_483_647 or status["group_id"] == pid or
                    type(status.get("group_stopped")) is not bool):
                raise ValueError("runner-status identity or fields are contradictory")
            row.update(group_id=status["group_id"], group_stopped=status["group_stopped"])
            if status["group_stopped"] is not True:
                raise ValueError("runner did not confirm its process group stopped")
            monitor_state, monitor_error = _proc_observation(proc_root, pid, ticks)
            row["monitor_observation"] = monitor_state
            if monitor_error:
                raise ValueError(monitor_error)
            members, group_error = _terminated_group_observation(proc_root, status["group_id"])
            row["active_group_members"] = members
            if group_error:
                raise ValueError(group_error)
            if members:
                raise ValueError("runner process group still has live members")
            row["disposition"] = "already_stopped_verified"
        except (OSError, UnicodeError, ValueError, TypeError, KeyError) as exc:
            reasons.append(f"{role}: {str(exc)[:200]}")
        records.append(row)

    if expected_roles != launch_roles:
        reasons.append("launched process roles differ from durable identity/status/registration roles")
    if expected_roles != registered_roles:
        reasons.append("expected process roles do not exactly match registered roles")

    report = {"version": 1, "task_id": task_id, "verified": not reasons,
              "registered_count": len(registrations), "processes": records,
              "reasons": sorted(set(reasons))}

    # Copy durable evidence before the task directory can be removed.
    retention_errors = []
    for name in (registration_name, *(f"{role}-identity.json" for role in roles),
                 *(f"{role}-runner-status.json" for role in roles)):
        source, target = task_root / name, evidence_dir / name
        if not source.exists() and not source.is_symlink():
            continue
        try:
            if source.is_symlink() or not source.is_file() or source.stat().st_size > 100_000:
                raise ValueError("unsafe or oversized process evidence")
            data = source.read_bytes()
            if source.resolve() != target.resolve():
                target.write_bytes(data)
                target.chmod(0o600)
        except (OSError, ValueError) as exc:
            retention_errors.append(f"{name}: {type(exc).__name__}")
    if retention_errors:
        report["verified"] = False
        report["reasons"] = sorted(set(report["reasons"] + [
            "process evidence retention failed: " + ",".join(retention_errors)]))

    try:
        if task_root.is_dir() and not task_root.is_symlink():
            _atomic_json(task_root / receipt_name, report)
        _atomic_json(evidence_dir / receipt_name, report)
    except OSError as exc:
        report["verified"] = False
        report["reasons"] = sorted(set(report["reasons"] + [
            f"cleanup receipt retention failed: {type(exc).__name__}"]))
        try:
            _atomic_json(evidence_dir / receipt_name, report)
        except OSError:
            pass
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task_root", type=Path)
    parser.add_argument("evidence_dir", type=Path)
    parser.add_argument("task_id")
    parser.add_argument("--startup", action="store_true",
                        help="verify separately registered Kafka startup diagnostic")
    args = parser.parse_args()
    options = ({"roles": ("startup",),
                "registration_name": "startup-process-registered.tsv",
                "receipt_name": "startup-process-cleanup.json", "require_all": True}
               if args.startup else {})
    report = verify_task_process_cleanup(args.task_root, args.evidence_dir, args.task_id,
                                         **options)
    print(json.dumps(report, sort_keys=True))
    raise SystemExit(0 if report["verified"] else 1)


if __name__ == "__main__":
    main()
