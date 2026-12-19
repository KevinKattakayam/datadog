#!/usr/bin/env python3
"""Fail-closed C1 task lifecycle orchestration and production CLI."""
import argparse
import json
import re
import time
import subprocess
import os
import tempfile
import signal
import hashlib
import re
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

from m2a2_c1_schedule import ScheduleFailure, generate, run_schedule, validate_manifest

TASK_RE = re.compile(r"^m2a2-c1-(steady|burst)-ci\.[A-Za-z0-9]{6}$")
READINESS_SECONDS = 90
ACTIVE_SECONDS = 90
DRAIN_SECONDS = 180
CLEANUP_SECONDS = 60
SAMPLER_SECONDS = 900
MAX_EVIDENCE_BYTES = 32 << 20
ROOT = Path(__file__).resolve().parents[1]


class ProductionAdapter:
    """Bind fixture lifecycle to the checked-in C1 infrastructure commands."""
    def __init__(self, args):
        self.args = args
        self.task_id = None
        self.task_root = None
        self.evidence = None
        self.arm = None

    def _helper(self, function, *args, json_output=False, timeout_seconds=None):
        command = 'source scripts/m2a2_c1_infra.sh; ' + function + ' "$@"'
        helper_env=os.environ.copy(); helper_env["C1_READINESS_BIN"]=str(self.args.kafkaready)
        helper_env["C1_READINESS_AUTH_NEGATIVE_TEST"]="1"
        proc=subprocess.Popen(["bash", "-c", command, "c1-adapter", *map(str,args)],
                              cwd=ROOT, stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,
                              start_new_session=True,env=helper_env)
        try:
            stdout,stderr=proc.communicate(timeout=timeout_seconds or self.args.command_timeout)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid,signal.SIGTERM)
            try: proc.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid,signal.SIGKILL);proc.communicate()
            raise FixtureFailure(f"{function} exceeded its bounded deadline")
        if proc.returncode:
            diagnostic = _redact_diagnostic(stderr)[-400:]
            raise FixtureFailure(f"{function} failed ({proc.returncode})" +
                                 (f": {diagnostic}" if diagnostic else ""))
        output = stdout.strip()
        if json_output:
            try: return json.loads(output)
            except ValueError as exc: raise FixtureFailure(f"{function} returned invalid JSON") from exc
        return output

    def admit(self, arm):
        result = subprocess.run(["python3", "scripts/resource_preflight.py", "m2a2-c1"],
                                cwd=ROOT, capture_output=True, text=True,
                                timeout=self.args.command_timeout)
        (self.evidence / "resource-admission.json").write_text(result.stdout)
        try: row = json.loads(result.stdout)
        except ValueError: raise FixtureFailure("resource preflight emitted invalid JSON")
        row["exit_code"] = result.returncode
        (self.evidence / "resource-admission.json").write_text(json.dumps(row,sort_keys=True)+"\n")
        return {"admitted": result.returncode == 0 and row.get("admitted") is True,
                "profile":"m2a2-c1", "result":row}

    def write_manifest(self, root, manifest):
        manifest["task_id"] = self.task_id
        manifest["arm"] = self.arm
        manifest["schedule_seconds"] = __import__("m2a2_c1_schedule").schedule(self.arm)
        config=Path(self.args.manifest_config).read_bytes()
        manifest["source_revision"] = self.args.source_revision
        manifest["manifest_config_sha256"] = hashlib.sha256(config).hexdigest()
        config_path=root/"registered-manifest-config.json"
        config_path.write_bytes(config);config_path.chmod(0o600)
        path = root / "manifest.json"
        path.write_text(json.dumps(manifest,sort_keys=True,separators=(",",":"))+"\n")
        path.chmod(0o600)
        return path.name

    def create_task(self, task_id, evidence):
        self.task_id = task_id
        task = Path(self._helper("c1_task_create", task_id))
        self.task_root = task
        return type("Task", (), {"task_id":task_id,"root":task})()

    def start_services(self, task):
        self._helper("c1_preflight_adapter",task.task_id,self.evidence,self.args.topicid,
                     self.args.groupoffset,self.args.rawobserver,self.args.reducer)
        self._helper("c1_validate_binary",self.args.ingestor)
        self._helper("c1_validate_binary",self.args.processor)
        self._helper("c1_start_services",task.task_id,task.root)
        self._helper("c1_initialize_services",task.task_id,task.root,self.evidence,self.args.topicid)

    def wait_ready(self, task, seconds):
        self._helper("c1_wait_services",task.task_id,seconds)
        return True

    def start_clients(self, task):
        self._helper("c1_start_ingestor",task.task_id,task.root,self.args.ingestor,self.evidence)
        self._helper("c1_start_processor",task.task_id,task.root,self.args.processor,self.evidence)
        self._helper("c1_wait_http_ready",task.task_id,task.root,"ingestor","http://127.0.0.1:18080/ready",self.args.readiness_seconds)
        self._helper("c1_wait_http_ready",task.task_id,task.root,"processor","http://127.0.0.1:19194/ready",self.args.readiness_seconds)

    def start_sampler(self, task, seconds):
        self._helper("c1_start_sampler",task.task_id,task.root,self.evidence,seconds)

    def send(self, task, row):
        header = (task.root / "api.header").read_text().strip().split(": ",1)[1]
        request = Request("http://127.0.0.1:18080/ingest", data=row["body"].encode(),
                          headers={"Authorization":header,"Content-Type":"application/json"}, method="POST")
        try:
            with urlopen(request,timeout=self.args.request_timeout) as response:
                body=response.read(4097)
                return {"status":response.status,"body":body if len(body)<=4096 else body[:4096]}
        except HTTPError as exc:
            return {"status":exc.code,"body":exc.read(4096)}
        except (URLError,TimeoutError,OSError) as exc:
            return {"status":None,"body":None,"error_type":type(exc).__name__}

    def write_receipts(self, root, receipts):
        source=self._write_schedule_temp(receipts)
        try:
            self._helper("c1_write_offer_receipts",self.task_id,self.task_root,source)
        finally:
            source.unlink(missing_ok=True)
        return "offer-receipts.json"

    def _write_schedule_temp(self, receipts):
        path=self.evidence/".scheduler-receipts.json"
        path.write_text(json.dumps(receipts,sort_keys=True,separators=(",",":"))+"\n");path.chmod(0o600)
        return path

    def drain(self, task, seconds):
        self._helper("c1_wait_drain",task.task_id,task.root,self.evidence,self.args.topicid,
                     self.args.groupoffset,task.root/"offer-receipts.json",1600,seconds)
        row=json.loads((self.evidence/"drain-result.json").read_text())
        return {"drained":row.get("drained") is True,"frontiers":row.get("final_frontiers"),"result":row}

    def capture(self, task, root):
        start=self.args.timestamp*1000; end=start+80000
        self._helper("c1_capture_evidence",task.task_id,task.root,self.evidence,self.args.topicid,
                     self.args.groupoffset,self.args.rawobserver,self.args.reducer,start,end,
                     self.args.source_revision)
        return {"topic_generation":(self.evidence/"topic-generation.txt").read_text().strip(),
                "partition_count":1,"coordinates":self._coordinates()}

    def _coordinates(self):
        path=self.evidence/"broker-records.jsonl"
        rows=[]
        with path.open() as f:
            for line in f:
                row=json.loads(line); rows.append({"partition":row["partition"],"offset":row["offset"]})
        return rows

    def stop_sampler(self, task):
        self._helper("c1_stop_sampler",task.task_id,task.root,self.evidence)

    def cleanup(self, task, seconds):
        self._helper("c1_cleanup",task.task_id,self.evidence,timeout_seconds=seconds)

    def write_outcome(self, root, outcome):
        harness = ("scripts/m2a2_c1_fixture.py", "scripts/m2a2_c1_schedule.py",
                   "scripts/m2a2_c1_infra.sh", "scripts/m2_resource_sample.py",
                   "ingestor/cmd/kafkaready/main.go",
                   "scripts/m2_resource_evidence.py", "scripts/run_bounded.py",
                   "scripts/resource_preflight.py",
                   "scripts/m2a2_c1_workflow_gate.py",
                   "scripts/m2a2_c1_process_cleanup.py")
        harness += ("scripts/m2a2_c1_container_cleanup.py",)
        saved = dict(outcome)
        hashes = {
            str(name): hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
            for name in harness
        }
        hashes["scripts/m2a2_c1_manifest_config.json"] = hashlib.sha256(
            Path(self.args.manifest_config).read_bytes()).hexdigest()
        saved["harness_sha256"] = hashes
        encoded = json.dumps(saved, sort_keys=True, separators=(",", ":")) + "\n"
        path=root/"outcome.json"
        path.write_text(encoded);path.chmod(0o600)

    def enforce_evidence_cap(self, root, limit):
        total=0
        for p in root.rglob("*"):
            if p.is_symlink(): raise FixtureFailure("linked evidence path refused")
            if p.is_file():
                total+=p.stat().st_size
                if total>limit: raise FixtureFailure("C1 retained evidence exceeds 32 MiB")
        return True


class FixtureFailure(RuntimeError):
    pass


_SECRET_ASSIGNMENT = re.compile(
    r"(?i)(password|passwd|api[_-]?key|token|secret|sasl\.jaas\.config)"
    r"(\s*[=:]\s*)([^\s,;]+)"
)


def _redact_diagnostic(value):
    """Bound helper diagnostics while removing common inline credential forms."""
    return _SECRET_ASSIGNMENT.sub(r"\1\2[REDACTED]", value or "")[-4096:]


def run_fixture(arm, run_id, timestamp, evidence_dir, ops, *, readiness_seconds=READINESS_SECONDS,
                drain_seconds=DRAIN_SECONDS, cleanup_seconds=CLEANUP_SECONDS,
                sampler_seconds=SAMPLER_SECONDS, clock=time.monotonic, sleep=time.sleep):
    if arm not in ("steady", "burst"):
        raise FixtureFailure("invalid C1 mode")
    task_id = f"m2a2-c1-{arm}-ci.{run_id}"
    if not TASK_RE.fullmatch(task_id):
        raise FixtureFailure("invalid task namespace")
    if (type(readiness_seconds) is not int or not 1 <= readiness_seconds <= READINESS_SECONDS or
            type(drain_seconds) is not int or not 1 <= drain_seconds <= DRAIN_SECONDS or
            type(cleanup_seconds) is not int or not 1 <= cleanup_seconds <= CLEANUP_SECONDS or
            type(sampler_seconds) is not int or not 600 <= sampler_seconds <= 1200):
        raise FixtureFailure("C1 lifecycle deadline exceeds its registered bound")
    root = Path(evidence_dir)
    root.mkdir(parents=True, exist_ok=True)
    outcome = {"version": 1, "task_id": task_id, "arm": arm,
               "status": "FAIL", "stages": [], "cleanup": "not_started",
               "fixture_exit_code": 1}
    task = None
    started = clock()

    def stage(name, fn, *args):
        outcome["active_stage"] = name
        value = fn(*args)
        outcome["stages"].append({"name": name, "status": "PASS"})
        outcome.pop("active_stage", None)
        return value

    try:
        admission = stage("admission", ops.admit, arm)
        if not isinstance(admission, dict) or admission.get("admitted") is not True:
            outcome["status"] = "BLOCKED"
            raise FixtureFailure("independent C1 admission denied")
        outcome["admission"] = admission
        manifest = generate(run_id, timestamp)
        validate_manifest(manifest, arm=arm)
        if hasattr(ops,"task_id"):
            ops.task_id = task_id
        if hasattr(ops,"arm"):
            ops.arm = arm
        outcome["manifest"] = stage("manifest", ops.write_manifest, root, manifest)
        task = stage("task", ops.create_task, task_id, root)
        if getattr(task, "task_id", task_id) != task_id:
            raise FixtureFailure("task adapter returned mismatched namespace")
        stage("services", ops.start_services, task)
        ready_at = clock()
        if not stage("readiness", ops.wait_ready, task, readiness_seconds):
            raise FixtureFailure("C1 services failed bounded readiness")
        if clock() - ready_at > readiness_seconds:
            raise FixtureFailure("C1 readiness deadline exceeded")
        stage("clients", ops.start_clients, task)
        if hasattr(ops,"start_sampler"):
            stage("sampler", ops.start_sampler, task, sampler_seconds)
        # Bridge offer monotonic time to the sampler's realtime timestamps.
        # The bracket bounds the clock-pairing uncertainty without using HTTP
        # receipt time or an assumed event ordinal as an observation clock.
        mono_before=time.monotonic_ns(); wall_ns=time.time_ns(); mono_after=time.monotonic_ns()
        outcome["schedule_clock_anchor"]={"unix_ns":wall_ns,
          "monotonic_ns":(mono_before+mono_after)//2,
          "uncertainty_ns":mono_after-mono_before}
        receipts = run_schedule(manifest, arm, lambda row: ops.send(task, row),
                                clock=clock, sleep=sleep)
        outcome["receipts"] = stage("offer", ops.write_receipts, root, receipts)
        schedule_elapsed = max(0, clock() - receipts["start_monotonic"])
        outcome["schedule_elapsed_seconds"] = schedule_elapsed
        if schedule_elapsed > ACTIVE_SECONDS:
            raise FixtureFailure("C1 actual offers exceeded the registered 90-second active bound")
        observed = stage("drain", ops.drain, task, drain_seconds)
        if not observed.get("drained"):
            raise FixtureFailure("C1 bounded drain failed")
        outcome["frontiers"] = observed.get("frontiers")
        capture = stage("capture", ops.capture, task, root)
        if (not isinstance(capture, dict) or not isinstance(capture.get("topic_generation"), str)
                or not capture["topic_generation"] or capture.get("partition_count") != 1
                or not isinstance(capture.get("coordinates"), list)
                or any(type(row.get("partition")) is not int or row["partition"] != 0
                       or type(row.get("offset")) is not int or row["offset"] < 0
                       for row in capture["coordinates"])):
            raise FixtureFailure("broker topic generation or partition mapping is unverified")
        outcome["capture"] = capture
        if hasattr(ops,"stop_sampler"):
            stage("sampler_shutdown",ops.stop_sampler,task)
        outcome["status"] = "FIXTURE_COMPLETE_UNRECONCILED"
        outcome["limitation"] = "C1-2 execution only; C1-3 independent reconciliation required"
    except Exception as exc:
        if isinstance(exc, ScheduleFailure):
            try:
                encoded = (json.dumps(exc.partial, sort_keys=True, separators=(",", ":")) + "\n").encode()
                if len(encoded) > 4 << 20:
                    raise FixtureFailure("partial sender evidence exceeds 4 MiB")
                partial_path = root / "partial-offer-receipts.json"
                with partial_path.open("xb") as stream:
                    stream.write(encoded)
                partial_path.chmod(0o600)
                outcome["partial_receipts"] = partial_path.name
                outcome["sender_error_category"] = exc.partial["sender_error_category"]
            except (OSError, ValueError, TypeError, FixtureFailure) as retain_exc:
                outcome["partial_receipts_error"] = type(retain_exc).__name__
        outcome["failed_stage"] = outcome.pop("active_stage", "fixture")
        outcome["error"] = type(exc).__name__
        outcome["message"] = _redact_diagnostic(str(exc))[:512]
        if outcome["status"] != "BLOCKED":
            outcome["status"] = "FAIL"
    finally:
        if task is not None:
            try:
                ops.cleanup(task, cleanup_seconds)
                outcome["cleanup"] = "PASS"
            except Exception as exc:
                outcome["cleanup"] = "FAIL"
                outcome["cleanup_error"] = {"type": type(exc).__name__,
                                             "message": _redact_diagnostic(str(exc))[:512]}
                outcome.setdefault("failed_stage", "cleanup")
                outcome["status"] = "FAIL"
        outcome["elapsed_seconds"] = max(0, clock() - started)
        outcome["fixture_exit_code"] = 0 if outcome["status"] == "FIXTURE_COMPLETE_UNRECONCILED" else 1
        try:
            ops.write_outcome(root, outcome)
            ops.enforce_evidence_cap(root, MAX_EVIDENCE_BYTES)
        except Exception as exc:
            outcome["status"] = "FAIL"
            outcome["fixture_exit_code"] = 1
            outcome["evidence_error"] = {"type": type(exc).__name__,
                                          "stage": "evidence_retention",
                                          "message": _redact_diagnostic(str(exc))[:512]}
            try:
                # Keep this fallback intentionally small and composed only of
                # known JSON primitives, so a failure in a richer outcome can
                # never be replaced by another serialization exception.
                minimal = {key: outcome.get(key) for key in
                           ("version", "task_id", "arm", "status", "fixture_exit_code",
                            "failed_stage", "error", "message", "cleanup", "cleanup_error")}
                minimal["evidence_error"] = outcome["evidence_error"]
                for key in ("partial_receipts", "partial_receipts_error", "sender_error_category"):
                    if key in outcome:
                        minimal[key] = outcome[key]
                (root / "outcome-failure.json").write_text(
                    json.dumps(minimal, sort_keys=True, separators=(",", ":")) + "\n")
            except (OSError, TypeError, ValueError):
                pass
    if outcome["status"] in ("FAIL", "BLOCKED"):
        raise FixtureFailure(outcome.get("message", outcome["status"]))
    return outcome


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arm", choices=("steady", "burst"))
    parser.add_argument("--task-namespace", required=True,
                        help="registered namespace m2a2-c1-{arm}-ci.<six-character suffix>")
    parser.add_argument("--timestamp", type=int, required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    parser.add_argument("--ingestor", type=Path, required=True)
    parser.add_argument("--processor", type=Path, required=True)
    parser.add_argument("--topicid", type=Path, required=True)
    parser.add_argument("--kafkaready", type=Path, required=True)
    parser.add_argument("--groupoffset", type=Path, required=True)
    parser.add_argument("--rawobserver", type=Path, required=True)
    parser.add_argument("--reducer", type=Path, required=True)
    parser.add_argument("--manifest-config", type=Path, required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--readiness-seconds", type=int, default=90)
    parser.add_argument("--drain-seconds", type=int, default=180)
    parser.add_argument("--cleanup-seconds", type=int, default=60)
    parser.add_argument("--sampler-seconds", type=int, default=900)
    parser.add_argument("--request-timeout", type=int, default=10)
    parser.add_argument("--command-timeout", type=int, default=300)
    args = parser.parse_args()
    match=TASK_RE.fullmatch(args.task_namespace)
    if not match or match.group(1)!=args.arm: parser.error("task namespace is invalid or does not match the selected condition")
    run_id=args.task_namespace.rsplit(".",1)[1]
    if not args.manifest_config.is_file() or args.manifest_config.is_symlink(): parser.error("invalid manifest configuration")
    try: cfg=json.loads(args.manifest_config.read_text())
    except ValueError: parser.error("manifest configuration must be JSON")
    expected={"version":1,"measurement_protocol_revision":"c1-native-coverage-v3","seed":"m2a2-c1-cal-v1","population":1600,"tenant":"tenant-a","partitions":1,
              "observation_window_seconds":80,"steady_rate_per_second":20,
              "burst_windows":[{"start_second":x,"duration_seconds":10,"rate_per_second":40} for x in (0,20,40,60)],
              "statistics_interval_seconds":2,"decoded_source_payload_cap_bytes":8388608,
              "raw_broker_evidence_cap_bytes":16777216,"retained_evidence_cap_bytes":33554432,
              "drain_deadline_cap_seconds":180}
    if cfg!=expected:
        parser.error("unsupported registered manifest configuration")
    for name in ("ingestor","processor","topicid","kafkaready","groupoffset","rawobserver","reducer"):
        p=getattr(args,name)
        if not p.is_absolute() or not p.is_file() or p.is_symlink() or not os.access(p,os.X_OK): parser.error(f"invalid {name} binary")
    args.evidence_dir.mkdir(parents=True,exist_ok=True)
    if args.command_timeout < 1 or args.command_timeout > 600 or args.request_timeout < 1 or args.request_timeout > 60:
        parser.error("command/request timeout is outside the bounded range")
    adapter=ProductionAdapter(args); adapter.evidence=args.evidence_dir
    adapter.arm=args.arm
    try:
        adapter._helper("c1_prepare_evidence_dir",args.evidence_dir)
        outcome=run_fixture(args.arm,run_id,args.timestamp,args.evidence_dir,adapter,
                            readiness_seconds=args.readiness_seconds,drain_seconds=args.drain_seconds,
                            cleanup_seconds=args.cleanup_seconds,sampler_seconds=args.sampler_seconds)
    except FixtureFailure as exc:
        outcome_path=args.evidence_dir/"outcome.json"
        if not outcome_path.exists():
            failure={"version":1,"task_id":args.task_namespace,"arm":args.arm,
                     "status":"FAIL","fixture_exit_code":1,"failed_stage":"evidence_prepare",
                     "error":type(exc).__name__,"message":_redact_diagnostic(str(exc))[:512],
                     "cleanup":"not_started","stages":[]}
            try:
                adapter.write_outcome(args.evidence_dir,failure)
                adapter.enforce_evidence_cap(args.evidence_dir,MAX_EVIDENCE_BYTES)
            except Exception:
                pass
        parser.exit(1,f"C1 fixture failed: {exc}\n")
    print(json.dumps(outcome,sort_keys=True))


if __name__ == "__main__":
    main()
