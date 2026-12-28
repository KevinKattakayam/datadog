#!/usr/bin/env python3
"""C5 controlled broker-backed C2 capture; no online snapshot claim.

The task operator stops every task-owned processor before invoking this tool.
This adapter independently verifies the bounded task, stopped monitor groups,
server-side absence of active ledger INSERTs, and authenticated broker data.
Only the exact observed frontiers enter the existing C2 semantic digest.
"""

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from m1c_snapshot_export import (
    CORE_C2_SCAN_BYTES, CORE_C2_TASK, MAX_BYTES, CaptureError, DockerScanner, capture, run_checked,
)


TASK = re.compile(r"(?:m1c-c5|m2a2-(?:s0|s1)|m2a2-c1-(?:steady|burst)|m2a2-core-(?:c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}\Z")
GENERATION = re.compile(r"kafka-id:[0-9a-f]{32}\Z")


def stopped_status(path: Path, expected_pid: int | None = None) -> dict:
    if path.is_symlink() or not path.is_file():
        raise CaptureError("processor lifecycle status is absent or linked")
    try:
        state = json.loads(path.read_bytes())
    except (ValueError, OSError) as exc:
        raise CaptureError("malformed processor lifecycle status") from exc
    if (not isinstance(state, dict) or type(state.get("monitor_pid")) is not int or type(state.get("group_id")) is not int
            or state.get("group_stopped") is not True or state["monitor_pid"] <= 0
            or state["group_id"] <= 0):
        raise CaptureError("processor process group has not been verified stopped")
    if expected_pid is not None and state["monitor_pid"] != expected_pid:
        raise CaptureError("processor lifecycle monitor PID differs from registration")
    # A PID may be recycled. The bounded runner's final group_stopped receipt is
    # the primary identity evidence; refuse a still-running original monitor.
    proc = Path("/proc") / str(state["monitor_pid"])
    if proc.exists():
        try:
            if (proc / "stat").read_text().split()[2] != "Z":
                raise CaptureError("processor monitor still runs")
        except FileNotFoundError:
            pass
    return {"monitor_pid": state["monitor_pid"], "group_id": state["group_id"],
            "group_stopped": True}


def parse_offset(raw: bytes, group: str, topic: str, partition: int) -> int:
    try:
        row = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise CaptureError("malformed authenticated OffsetFetch evidence") from exc
    if (type(row) is not dict or set(row) != {"group", "topic", "partition", "status", "offset"}
            or type(row["partition"]) is not int
            or (row["group"], row["topic"], row["partition"]) != (group, topic, partition)
            or row["status"] not in ("absent", "committed") or type(row["offset"]) is not int
            or (row["status"] == "absent") != (row["offset"] == -1)
            or row["offset"] < -1):
        raise CaptureError("inconsistent authenticated OffsetFetch evidence")
    return row["offset"]


def parse_log_end(raw: bytes, topic: str) -> list[tuple[int, int]]:
    result = []
    try:
        lines = raw.decode("utf-8").splitlines()
    except UnicodeError as exc:
        raise CaptureError("malformed broker log-end evidence") from exc
    for line in lines:
        parts = line.split(":")
        if len(parts) != 3 or parts[0] != topic or not parts[1].isdigit() or not parts[2].isdigit():
            raise CaptureError("malformed broker log-end partition row")
        result.append((int(parts[1]), int(parts[2])))
    if not result or len(result) > 128 or len({p for p, _ in result}) != len(result):
        raise CaptureError("missing or duplicate broker partitions")
    return sorted(result)


class BrokerQuietGuard:
    def __init__(self, task: Path, ch: str, kafka: str, topic: str, group: str,
                 topicid: Path, groupoffset: Path, statuses: list[Path]):
        self.task, self.ch, self.kafka = task, ch, kafka
        self.topic, self.group = topic, group
        self.topicid, self.groupoffset, self.statuses = topicid, groupoffset, statuses
        self.task_id = task.name
        if (not TASK.fullmatch(self.task_id) or ch != self.task_id + "-ch"
                or kafka != self.task_id + "-kafka" or not topic.startswith(self.task_id + ".")
                or not group.startswith(self.task_id + ".") or not statuses
                or task.is_symlink() or not task.is_dir() or task.stat().st_uid != os.getuid()
                or task.resolve() != task.absolute()
                or len(set(statuses)) != len(statuses)
                or any(path.resolve() != path.absolute() or not path.resolve().is_relative_to(task.resolve())
                       for path in statuses)):
            raise CaptureError("unowned broker capture task or incomplete processor inventory")

    def _inspect(self, name: str, volume: str) -> dict:
        info = json.loads(run_checked(["docker", "inspect", name]))[0]
        if (info["Name"] != "/" + name or not info["State"]["Running"]
                or info["Config"]["Labels"].get("m1c.task") != self.task_id
                or info["HostConfig"]["NetworkMode"] != self.task_id + "-net"
                or info.get("ExecIDs")):
            raise CaptureError("task container ownership, network or active exec mismatch")
        volumes = json.loads(run_checked(["docker", "volume", "inspect", volume]))
        if volumes[0].get("Labels", {}).get("m1c.task") != self.task_id:
            raise CaptureError("task storage ownership mismatch")
        if not any(m.get("Name") == volume and m.get("Type") == "volume"
                   for m in info.get("Mounts", [])):
            raise CaptureError("task container storage mount mismatch")
        return {"container_id": info["Id"], "started_at": info["State"]["StartedAt"]}

    def verify(self) -> dict:
        ch = self._inspect(self.ch, self.task_id + "-ch-data")
        kafka = self._inspect(self.kafka, self.task_id + "-kafka-data")
        registration = self.task / "host-process-registered.tsv"
        if registration.is_symlink() or not registration.is_file():
            raise CaptureError("task processor registration inventory is missing")
        expected = {}
        for line in registration.read_text().splitlines():
            parts = line.split("\t")
            if len(parts) != 2 or not parts[0].isdigit():
                raise CaptureError("malformed task process registration")
            path = Path(parts[1])
            if path.name.startswith("processor-"):
                if path in expected:
                    raise CaptureError("duplicate processor registration")
                expected[path] = int(parts[0])
        if not expected or set(expected) != set(self.statuses):
            raise CaptureError("incomplete registered processor inventory")
        stopped = [stopped_status(path, expected[path]) for path in self.statuses]
        query = ("SELECT count() FROM system.processes WHERE "
                 "startsWith(lowerUTF8(trimLeft(query)), 'insert') AND "
                 "positionCaseInsensitive(query, 'metric_event_attempts_v2') > 0 FORMAT TabSeparatedRaw")
        script = ('CLICKHOUSE_PASSWORD="$(cat /task/m1c/admin.password)"; '
                  'export CLICKHOUSE_PASSWORD; exec clickhouse-client --user m1c --query "$1"')
        active = run_checked(["docker", "exec", self.ch, "sh", "-c", script, "sh", query])
        if active.strip() != b"0":
            raise CaptureError("unresolved or malformed ClickHouse ledger INSERT evidence")
        return {"kind": "broker-quiet-v1", "task_id": self.task_id,
                "clickhouse": ch, "kafka": kafka, "stopped_processors": stopped,
                "active_ledger_inserts": 0}

    def _client_env(self, principal: str) -> dict:
        path = self.task / "creds" / (principal + ".password")
        if path.is_symlink() or not path.is_file():
            raise CaptureError("broker observer credential unavailable")
        return {**os.environ, "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
                "KAFKA_SASL_MECHANISM": "PLAIN", "KAFKA_SASL_USERNAME": principal,
                "KAFKA_SASL_PASSWORD_FILE": str(path)}

    def _observed(self, command: list[str], principal: str) -> bytes:
        result = subprocess.run(command, env=self._client_env(principal), capture_output=True,
                                timeout=15)
        if result.returncode:
            raise CaptureError("authenticated broker observation failed")
        return result.stdout

    def frontiers(self) -> list[dict]:
        boundary = self.verify()
        raw_id = self._observed([str(self.topicid), "localhost:29096", self.topic], "ingestor")
        generation = raw_id.decode().strip()
        if not GENERATION.fullmatch(generation):
            raise CaptureError("invalid broker topic UUID observation")
        raw_end = run_checked(["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx128M", self.kafka,
                               "kafka-get-offsets", "--bootstrap-server", "localhost:9092",
                               "--command-config", "/task/creds/admin.properties", "--topic", self.topic])
        frontiers = []
        for partition, end in parse_log_end(raw_end, self.topic):
            offset = parse_offset(self._observed([str(self.groupoffset), "localhost:29096",
                            self.group, self.topic, str(partition)], "processor"),
                            self.group, self.topic, partition)
            if offset > end:
                raise CaptureError("committed offset exceeds broker log end")
            frontiers.append({"source_topic": self.topic, "source_generation": generation,
                              "generation_known": 1, "source_partition": partition,
                              "committed_next_offset": offset, "log_end_next_offset": end})
        if self.verify() != boundary:
            raise CaptureError("task ownership or processor quiet point changed during frontier capture")
        return frontiers

    @contextmanager
    def hold(self):
        fd = os.open(self.task / "capture.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield self.verify()
        except BlockingIOError as exc:
            raise CaptureError("another capture owns the task lock") from exc
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-dir", type=Path, required=True)
    parser.add_argument("--container", required=True)
    parser.add_argument("--kafka", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group", required=True)
    parser.add_argument("--topicid", type=Path, required=True)
    parser.add_argument("--groupoffset", type=Path, required=True)
    parser.add_argument("--processor-status", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--tenant", action="append", required=True)
    parser.add_argument("--start-ms", type=int, required=True)
    parser.add_argument("--end-ms", type=int, required=True)
    parser.add_argument("--source-revision", required=True)
    args = parser.parse_args()
    try:
        guard = BrokerQuietGuard(args.task_dir, args.container, args.kafka, args.topic,
                                 args.group, args.topicid, args.groupoffset, args.processor_status)
        scanner = DockerScanner(args.container, "/task/m1c/admin.password", args.tenant,
                                10_000, user="m1c")
        scan_bytes = CORE_C2_SCAN_BYTES if CORE_C2_TASK.fullmatch(guard.task_id) else MAX_BYTES
        sealed = capture(scanner, guard, args.output, sorted(set(args.tenant)),
                         (args.start_ms, args.end_ms), max_bytes=scan_bytes,
                         source_revision=args.source_revision)
        print(json.dumps({"snapshot_id": sealed.name.removeprefix("snapshot-"),
                          "snapshot_dir": str(sealed)}, sort_keys=True))
        return 0
    except (CaptureError, ValueError, OSError, subprocess.TimeoutExpired) as exc:
        print(f"M1C_BROKER_CAPTURE_REJECTED: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
