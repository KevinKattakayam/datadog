import json
import os
import secrets
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "scripts/m2a2_c1_infra.sh"
GENERATION = "kafka-id:0123456789abcdef0123456789abcdef"


class C1EvidenceInfrastructureTests(unittest.TestCase):
    def harness(self, body, *, extra="", docker_body=None, python_shim=None):
        temporary = tempfile.TemporaryDirectory()
        base = Path(temporary.name)
        bindir = base / "bin"
        bindir.mkdir()
        log = base / "commands.log"
        docker_body = docker_body or '''
if [[ "$1" == exec ]]; then
  topic=
  while (($#)); do if [[ "$1" == --topic ]]; then shift; topic=$1; break; fi; shift; done
  printf '%s:0:0\\n' "$topic"; exit 0
fi
exit 0
'''
        docker = bindir / "docker"
        docker.write_text('#!/bin/bash\nprintf "docker <%s>\\n" "$*" >> "$COMMAND_LOG"\n' + docker_body)
        docker.chmod(0o755)
        if python_shim:
            python = bindir / "python3"
            python.write_text("#!/bin/bash\n" + python_shim)
            python.chmod(0o755)
        env = os.environ.copy()
        env.update({"PATH": f"{bindir}:{env['PATH']}", "COMMAND_LOG": str(log),
                    "TEST_ROOT": str(base), "ROOT": str(ROOT),
                    "REAL_PYTHON": subprocess.check_output(["command", "-v", "python3"], text=True).strip()
                    if False else "/usr/bin/python3"})
        script = f'''set -euo pipefail
cd "{ROOT}"
source "{HELPER}"
{extra}
{body}
'''
        result = subprocess.run(["bash", "-c", script], env=env, text=True,
                                capture_output=True, timeout=45)
        log_text = log.read_text() if log.exists() else ""
        temporary.cleanup()
        return result, log_text, base, None

    def task_setup(self, base, arm="steady"):
        task = f"m2a2-c1-{arm}-ci.{secrets.token_hex(3)}"
        root = Path("/tmp") / task
        self.assertFalse(root.exists())
        (base / "evidence").mkdir(mode=0o700)
        return task, root, base / "evidence"

    def bash_setup(self, task, root, evidence):
        return f'''id={task}; root=$(c1_task_create "$id"); mkdir -p "$root/creds"
printf 'ingestor-test' > "$root/creds/ingestor.password"
printf 'processor-test' > "$root/creds/processor.password"
printf '%s\\n' "$id.raw" > "$root/topic.txt"
printf '%s\\n' "$id.group" > "$root/group.txt"
python3 - "$id" "$root/topic-generations.json" <<'PY2'
import json,pathlib,sys
t,p=sys.argv[1:]; g="{GENERATION}"
pathlib.Path(p).write_text(json.dumps({{'version':1,'task_id':t,'topics':{{t+'.raw':g,t+'.alerts':g,t+'.dlq':g}}}}))
PY2
root="{root}"; evidence="{evidence}"
'''

    def test_raw_capture_uses_authenticated_rawobserver_and_records_real_coordinates(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            task, root, evidence = self.task_setup(base)
            observer = base / "rawobserver"
            observer.write_text('''#!/usr/bin/env python3
import base64,json,os,resource,sys
from pathlib import Path
Path(os.environ['C1_LIMIT_FILE']).write_text(str(resource.getrlimit(resource.RLIMIT_FSIZE)[0]))
topic=sys.argv[2]
for offset in range(1600):
 print(json.dumps({'topic':topic,'partition':0,'offset':offset,
  'payload_base64':base64.b64encode(b'payload').decode(),'headers_base64':{}}))
''')
            observer.chmod(0o755)
            try:
                result, _, _, _ = self.harness(self.bash_setup(task, root, evidence) +
                    f'c1_prepare_evidence_dir "{evidence}"\nC1_LIMIT_FILE="{base / "file-limit"}" c1_capture_raw_records "$id" "$root" "$evidence" "{observer}"')
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(int((base / "file-limit").read_text()), 16 * 1024 * 1024)
                summary = json.loads((evidence / "broker-records-summary.json").read_text())
                self.assertEqual(summary["records"], 1600)
                self.assertEqual(summary["source_bytes"], 1600 * len(b"payload"))
                self.assertTrue(summary["coordinates_unique"])
                self.assertEqual(len((evidence / "broker-records.jsonl").read_text().splitlines()), 1600)
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_raw_capture_rejects_duplicate_coordinates_and_retains_raw_failure(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td); task, root, evidence = self.task_setup(base)
            observer = base / "rawobserver"
            observer.write_text('''#!/usr/bin/env python3
import base64,json,sys
topic=sys.argv[2]
for offset in range(1600):
 print(json.dumps({'topic':topic,'partition':0,'offset':0 if offset==1599 else offset,
  'payload_base64':base64.b64encode(b'x').decode(),'headers_base64':{}}))
''')
            observer.chmod(0o755)
            try:
                result, _, _, _ = self.harness(self.bash_setup(task, root, evidence) +
                    f'c1_prepare_evidence_dir "{evidence}"; c1_capture_raw_records "$id" "$root" "$evidence" "{observer}"')
                self.assertNotEqual(result.returncode, 0)
                self.assertTrue((evidence / "broker-records.jsonl").exists())
                self.assertFalse((evidence / "broker-records-summary.json").exists())
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_raw_capture_enforces_decoded_source_byte_limit(self):
        with tempfile.TemporaryDirectory() as td:
            base=Path(td); task,root,evidence=self.task_setup(base)
            observer=base/'rawobserver'
            row=base/'rows.py'
            row.write_text('''#!/usr/bin/env python3
import base64,json,sys
topic=sys.argv[2]; payload=b'x'*5500
for offset in range(1600):
 print(json.dumps({'topic':topic,'partition':0,'offset':offset,
  'payload_base64':base64.b64encode(payload).decode(),'headers_base64':{}}))
''')
            observer.write_text(f'#!/bin/sh\nexec /usr/bin/python3 "{row}" "$@"\n'); observer.chmod(0o755)
            try:
                result,_,_,_=self.harness(self.bash_setup(task,root,evidence)+f'''c1_prepare_evidence_dir "{evidence}"
c1_capture_raw_records "$id" "$root" "$evidence" "{observer}"
''')
                self.assertNotEqual(result.returncode,0)
                self.assertIn('source bytes exceed 8 MiB',result.stderr)
                self.assertTrue((evidence/'broker-records.jsonl').is_file())
                self.assertFalse((evidence/'broker-records-summary.json').exists())
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_frontier_observation_binds_actual_generation_topic_and_group_offset(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td); task, root, evidence = self.task_setup(base)
            topicid = base / "topicid"
            topicid.write_text(f"#!/bin/bash\nprintf '{GENERATION}\\n'\n")
            topicid.chmod(0o755)
            groupoffset = base / "groupoffset"
            groupoffset.write_text('''#!/bin/bash
printf '{"group":"%s","topic":"%s","partition":0,"status":"committed","offset":4}\\n' "$2" "$3"
''')
            groupoffset.chmod(0o755)
            try:
                result, log, _, _ = self.harness(self.bash_setup(task, root, evidence) +
                    f'c1_prepare_evidence_dir "{evidence}"; c1_json_frontiers "$id" "$root" "$evidence" "{topicid}" "{groupoffset}"',
                    extra='m1b_generation_as() { local r=$1 p=$2; shift 2; m1b_auth_client "$r" "$p"; exec "$@"; }',
                    docker_body='''if [[ "$1" == exec ]]; then topic=
while (($#)); do if [[ "$1" == --topic ]]; then shift; topic=$1; break; fi; shift; done
printf '%s:0:4\\n' "$topic"; exit 0; fi
exit 0
''')
                self.assertEqual(result.returncode, 0, result.stderr)
                observed = json.loads((evidence / "frontier-current.json").read_text())
                self.assertEqual({x["topic"] for x in observed["frontiers"]},
                                 {task + ".raw", task + ".alerts", task + ".dlq"})
                raw = next(x for x in observed["frontiers"] if x["topic"] == task + ".raw")
                self.assertEqual(raw["generation"], GENERATION)
                self.assertEqual(raw["committed_next_offset"], 4)
                self.assertIn("kafka-get-offsets", log)
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_ledger_observation_writes_only_bounded_registered_count_receipts(self):
        with tempfile.TemporaryDirectory() as td:
            base=Path(td); task,root,evidence=self.task_setup(base)
            try:
                result,log,_,_=self.harness(self.bash_setup(task,root,evidence)+f'''c1_prepare_evidence_dir "{evidence}"
c1_ledger_counts "$id" "$root" "{evidence}/ledger-count-current.json"
if c1_ledger_counts "$id" "$root" "{evidence}/arbitrary.json"; then exit 7; fi
''',docker_body='''if [[ "$1" == exec ]]; then printf '1604\\t1600\\n'; exit 0; fi
exit 0
''')
                self.assertEqual(result.returncode,0,result.stderr)
                row=json.loads((evidence/'ledger-count-current.json').read_text())
                self.assertEqual((row['physical_attempts'],row['distinct_sources']),(1604,1600))
                self.assertIn('metric_event_attempts_v2',log)
                self.assertIn("74656e616e742d61",log)
                self.assertFalse((evidence/'arbitrary.json').exists())
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_raw_records_must_fit_actual_broker_log_end(self):
        with tempfile.TemporaryDirectory() as td:
            base=Path(td); task,root,evidence=self.task_setup(base)
            records=evidence/'broker-records.jsonl'; frontiers=evidence/'frontier-current.json'
            row={'topic':task+'.raw','partition':0,'offset':1599,'payload_base64':'eA==','headers_base64':{}}
            records.write_text(json.dumps(row)+'\n'); records.chmod(0o600)
            try:
                frontiers.write_text(json.dumps({'version':1,'task_id':task,'frontiers':[
                    {'topic':task+'.raw','partition':0,'log_end_next_offset':1600}]})); frontiers.chmod(0o600)
                valid,_,_,_=self.harness(self.bash_setup(task,root,evidence)+f'''c1_prepare_evidence_dir "{evidence}"
c1_bind_raw_records_to_frontier "$id" "$evidence"
''')
                self.assertEqual(valid.returncode,0,valid.stderr)

                import shutil
                shutil.rmtree(root)
                frontiers.write_text(json.dumps({'version':1,'task_id':task,'frontiers':[
                    {'topic':task+'.raw','partition':0,'log_end_next_offset':1599}]}))
                invalid,_,_,_=self.harness(self.bash_setup(task,root,evidence)+f'''c1_prepare_evidence_dir "{evidence}"
c1_bind_raw_records_to_frontier "$id" "$evidence"
''')
                self.assertNotEqual(invalid.returncode,0)
                self.assertIn('outside observed log end',invalid.stderr)
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_frontier_rejects_generation_change_and_extra_partition(self):
        with tempfile.TemporaryDirectory() as td:
            base=Path(td); task,root,evidence=self.task_setup(base)
            changed=base/'topicid'; changed.write_text("#!/bin/sh\nprintf 'kafka-id:ffffffffffffffffffffffffffffffff\\n'\n"); changed.chmod(0o755)
            group=base/'groupoffset'; group.write_text("#!/bin/sh\nexit 0\n"); group.chmod(0o755)
            setup=self.bash_setup(task,root,evidence)
            extra='m1b_generation_as() { local r=$1 p=$2; shift 2; m1b_auth_client "$r" "$p"; exec "$@"; }'
            try:
                changed_result,_,_,_=self.harness(setup+f'''c1_prepare_evidence_dir "{evidence}"
c1_json_frontiers "$id" "$root" "$evidence" "{changed}" "{group}"
''',extra=extra)
                self.assertNotEqual(changed_result.returncode,0)
                self.assertFalse((evidence/'frontier-current.json').exists())

                # Restore the registered UUID but return two broker partitions.
                topicid=base/'topicid-ok'; topicid.write_text(f"#!/bin/sh\nprintf '{GENERATION}\\n'\n"); topicid.chmod(0o755)
                multi='''if [[ "$1" == exec ]]; then topic=; while (($#)); do if [[ "$1" == --topic ]]; then shift; topic=$1; break; fi; shift; done; printf '%s:0:4\\n%s:1:0\\n' "$topic" "$topic"; exit 0; fi; exit 0'''
                result,_,_,_=self.harness(setup+f'''c1_prepare_evidence_dir "{evidence}"
c1_json_frontiers "$id" "$root" "$evidence" "{topicid}" "{group}"
''',extra=extra,docker_body=multi)
                self.assertNotEqual(result.returncode,0)
                self.assertFalse((evidence/'frontier-current.json').exists())
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_drain_unexpected_processor_exit_is_retained_as_failure(self):
        with tempfile.TemporaryDirectory() as td:
            base=Path(td); task,root,evidence=self.task_setup(base)
            source=evidence/'schedule.json'
            source.write_text(json.dumps({'version':1,'task_id':task,'arm':'steady','window_seconds':80,
                'start_monotonic':__import__('time').monotonic()-80,
                'receipts':[{'event_id':f"m2a2:c1:{task.rsplit('.',1)[1]}:{i:04d}",'acknowledgement':'acknowledged',
                             'scheduled_monotonic':float(i),'offered_monotonic':float(i)} for i in range(1600)]}))
            source.chmod(0o600)
            setup=self.bash_setup(task,root,evidence)
            try:
                result,_,_,_=self.harness(setup+f'''c1_prepare_evidence_dir "{evidence}"
c1_write_offer_receipts "$id" "$root" "{source}"
if c1_wait_drain "$id" "$root" "$evidence" /unused/topicid /unused/groupoffset "$root/offer-receipts.json" 1600 1; then exit 9; fi
''',extra='c1_assert_runner_alive() { C1_LOADED_PID=123; return 1; }')
                self.assertEqual(result.returncode,0,result.stderr)
                receipt=json.loads((evidence/'drain-result.json').read_text())
                self.assertFalse(receipt['drained'])
                self.assertIn('processor exited',receipt['reason'])
                self.assertEqual((evidence/'drain-observations.jsonl').read_text(),'')
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_drain_requires_window_frontier_and_durable_source_completion(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td); task, root, evidence = self.task_setup(base)
            setup = self.bash_setup(task, root, evidence)
            receipts = {"version": 1, "task_id": task, "arm": "steady", "window_seconds": 80,
                        "start_monotonic": __import__("time").monotonic() - 80,
                        "receipts": [{"event_id": f"m2a2:c1:{task.rsplit('.',1)[1]}:{i:04d}",
                                      "acknowledgement": "acknowledged", "scheduled_monotonic": float(i),
                                      "offered_monotonic": float(i), "completed_monotonic": float(i)}
                                     for i in range(1600)]}
            source = evidence / "schedule.json"
            source.write_text(json.dumps(receipts)); source.chmod(0o600)
            extra = '''
c1_assert_runner_alive() { C1_LOADED_PID=123; }
c1_json_frontiers() { python3 - "$3/frontier-current.json" "$1" <<'PY2'
import json,pathlib,sys
p=pathlib.Path(sys.argv[1]); t=sys.argv[2]
p.write_text(json.dumps({'frontiers':[{'topic':t+'.raw','committed_next_offset':1600,'log_end_next_offset':1600},
 {'topic':t+'.alerts','log_end_next_offset':0},{'topic':t+'.dlq','log_end_next_offset':0}]}))
PY2
}
c1_ledger_counts() { printf '{"physical_attempts":1600,"distinct_sources":1600}\\n' > "$3"; }
c1_stop_clients() { :; }
'''
            try:
                result, _, _, _ = self.harness(setup + f'''c1_prepare_evidence_dir "{evidence}"
python3 - <<'PY2'
import json,pathlib
p=pathlib.Path("{root}/processor-runner-status.json");p.write_text(json.dumps({{'monitor_pid':123,'group_id':456,'group_stopped':False}}))
PY2
c1_write_offer_receipts "$id" "$root" "{source}"
c1_wait_drain "$id" "$root" "$evidence" /unused/topicid /unused/groupoffset "$root/offer-receipts.json" 1600 1
''', extra=extra)
                self.assertEqual(result.returncode, 0, result.stderr)
                status = json.loads((evidence / "drain-result.json").read_text())
                self.assertTrue(status["drained"])
                self.assertTrue((evidence / "offer-receipts.json").exists())
                observations = json.loads((evidence / "drain-observations.jsonl").read_text().splitlines()[0])
                self.assertEqual(observations["committed_next_offset"], 1600)
                self.assertEqual(observations["distinct_sources"], 1600)
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_drain_timeout_is_explicit_and_keeps_observations(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td); task, root, evidence = self.task_setup(base)
            receipts = {"version": 1, "task_id": task, "arm": "steady", "window_seconds": 80,
                        "start_monotonic": __import__("time").monotonic() - 80,
                        "receipts": [{"event_id": f"m2a2:c1:{task.rsplit('.',1)[1]}:{i:04d}",
                                      "acknowledgement": "ambiguous", "scheduled_monotonic": float(i),
                                      "offered_monotonic": float(i)} for i in range(1600)]}
            src = evidence / "schedule.json"; src.write_text(json.dumps(receipts)); src.chmod(0o600)
            extra = '''
c1_assert_runner_alive() { C1_LOADED_PID=123; }
c1_json_frontiers() { printf '{"frontiers":[{"topic":"%s.raw","committed_next_offset":0,"log_end_next_offset":1},{"topic":"%s.alerts","log_end_next_offset":0},{"topic":"%s.dlq","log_end_next_offset":0}]}\\n' "$1" "$1" "$1" > "$3/frontier-current.json"; }
c1_ledger_counts() { printf '{"physical_attempts":0,"distinct_sources":0}\\n' > "$3"; }
'''
            setup = self.bash_setup(task, root, evidence)
            try:
                result, _, _, _ = self.harness(setup + f'''c1_prepare_evidence_dir "{evidence}"
python3 -c 'import json,pathlib;pathlib.Path("{root}/processor-runner-status.json").write_text(json.dumps({{"monitor_pid":123,"group_id":456,"group_stopped":False}}))'
c1_write_offer_receipts "$id" "$root" "{src}"
if c1_wait_drain "$id" "$root" "$evidence" /unused/topicid /unused/groupoffset "$root/offer-receipts.json" 1600 1; then exit 9; fi
''', extra=extra)
                self.assertEqual(result.returncode, 0, result.stderr)
                status = json.loads((evidence / "drain-result.json").read_text())
                self.assertFalse(status["drained"])
                self.assertIn("deadline", status["reason"])
                self.assertTrue((evidence / "drain-observations.jsonl").exists())
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_snapshot_export_fails_closed_and_records_actual_command(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td); task, root, evidence = self.task_setup(base)
            for name in ("topicid", "groupoffset"):
                path=base/name; path.write_text("#!/bin/sh\\nexit 0\\n"); path.chmod(0o755)
            shim = '''
if [[ "$1" == scripts/m1c_broker_capture.py ]]; then
  printf 'capture <%s>\\n' "$*" >> "$COMMAND_LOG"
  [[ "${FAIL_CAPTURE:-0}" != 1 ]] || { echo 'injected capture failed' >&2; exit 17; }
  output=; previous=
  for arg in "$@"; do [[ "$previous" != --output ]] || output=$arg; previous=$arg; done
  mkdir -p "$output/snapshot-$(printf 'a%.0s' {1..64})"
  printf '{"snapshot_id":"%s","snapshot_dir":"%s/snapshot-%s"}\\n' "$(printf 'a%.0s' {1..64})" "$output" "$(printf 'a%.0s' {1..64})"
  exit 0
fi
if [[ "$1" == scripts/m1c_snapshot_export.py ]]; then printf 'verify\\n' >> "$COMMAND_LOG"; exit 0; fi
exec "$REAL_PYTHON" "$@"
'''
            setup=self.bash_setup(task,root,evidence)
            try:
                result, log, _, _=self.harness(setup+f'''c1_prepare_evidence_dir "{evidence}"
printf '{{"monitor_pid":1,"group_id":2,"group_stopped":true}}\\n' > "$root/processor-runner-status.json"
c1_export_snapshot "$id" "$root" "$evidence" "{base/'topicid'}" "{base/'groupoffset'}" 1700000000000 1700003600000 {'a'*40}
''',python_shim=shim)
                self.assertEqual(result.returncode,0,result.stderr)
                self.assertIn("--topic "+task+".raw",log)
                self.assertIn("--tenant tenant-a",log)
                self.assertIn("verify",log)
                self.assertTrue((evidence/"snapshot-verified.json").exists())

                # The same real adapter boundary must retain failed capture stderr.
                import shutil
                shutil.rmtree(root)
                failure,_,_,_=self.harness(setup+f'''c1_prepare_evidence_dir "{evidence}"
printf '{{"monitor_pid":1,"group_id":2,"group_stopped":true}}\\n' > "$root/processor-runner-status.json"
if FAIL_CAPTURE=1 c1_export_snapshot "$id" "$root" "$evidence" "{base/'topicid'}" "{base/'groupoffset'}" 1700000000000 1700003600000 {'a'*40}; then exit 8; fi
test -f "$evidence/snapshot-capture.stderr.txt"
''',python_shim=shim)
                self.assertEqual(failure.returncode,0,failure.stderr)
                self.assertIn("injected capture failed",(evidence/"snapshot-capture.stderr.txt").read_text())
                import shutil
                shutil.rmtree(root)
                cleanup,_,_,_=self.harness(self.bash_setup(task,root,evidence)+f'''c1_prepare_evidence_dir "{evidence}"
printf 'retained capture error\\n' > "$evidence/snapshot-capture.stderr.txt"
c1_cleanup "$id" "$evidence"
test ! -e "$root"
''',docker_body='''case "$1 $2" in
  "ps -aq") exit 0 ;;
  "volume inspect"|"network inspect") exit 1 ;;
esac
exit 0
''')
                self.assertEqual(cleanup.returncode,0,cleanup.stderr)
                self.assertIn('retained capture error',(evidence/'snapshot-capture.stderr.txt').read_text())
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)

    def test_reducer_failure_and_evidence_cap_are_not_suppressed(self):
        with tempfile.TemporaryDirectory() as td:
            base=Path(td); task,root,evidence=self.task_setup(base)
            reducer=base/"reducer"
            reducer.write_text('''#!/bin/bash
while (($#)); do if [[ "$1" == --output ]]; then shift; out=$1; fi; shift; done
mkdir -p "$out"; printf x > "$out/result"
exit "${REDUCER_EXIT:-0}"
''');reducer.chmod(0o755)
            snapshot=evidence/"snapshots"/("snapshot-"+"a"*64)
            snapshot.mkdir(parents=True)
            setup=self.bash_setup(task,root,evidence)
            try:
                failure,_,_,_=self.harness(setup+f'''c1_prepare_evidence_dir "{evidence}"
mkdir -p "$root"; if REDUCER_EXIT=17 c1_run_reducer "$id" "{snapshot}" "{reducer}" "$evidence" {'b'*40}; then exit 7; fi; exit 0
''')
                self.assertEqual(failure.returncode,0,failure.stderr)
                self.assertIn("snapshot evidence retained",failure.stderr)

                import shutil
                if root.exists(): shutil.rmtree(root)
                task2=f"m2a2-c1-steady-ci.{secrets.token_hex(3)}"
                root2=Path("/tmp")/task2
                setup2=self.bash_setup(task2,root2,evidence)
                cap,_,_,_=self.harness(setup2+f'''c1_prepare_evidence_dir "{evidence}"
mkdir -p "$root"; truncate -s 33554433 "$evidence/oversized-evidence"
if c1_run_reducer "$id" "{snapshot}" "{reducer}" "$evidence" {'b'*40}; then exit 8; fi; exit 0
''')
                self.assertEqual(cap.returncode,0,cap.stderr)
                self.assertIn("exceeds 32 MiB",cap.stderr)
            finally:
                import shutil
                if root.exists(): shutil.rmtree(root)
                if 'root2' in locals() and root2.exists(): shutil.rmtree(root2)


if __name__ == "__main__":
    unittest.main()
