import os
import json
import hashlib
import re
import secrets
import shutil
import stat
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
HELPER=ROOT/'scripts/m2a2_c1_infra.sh'
TASK_IDS=re.compile(r'm2a2-c1-(?:steady|burst)-ci\.[A-Za-z0-9]{6}')
CLEANUP_DIAGNOSTIC_FILES={
    'process-cleanup-verification-output.txt','host-process-cleanup.json',
    'host-process-registered.tsv',
    *(f'{role}-{suffix}.json' for role in ('ingestor','processor','sampler')
      for suffix in ('launch','identity','runner-status')),
}


def _retain_cleanup_failure_diagnostics(test_root, body, test_name, harness_index):
    """Keep only bounded, credential-free cleanup evidence when a harness fails."""
    configured=os.environ.get('C1_TEST_DIAGNOSTIC_DIR')
    if configured:
        if configured!='c1-artifacts/tests/c1-cleanup-failures':
            raise ValueError('C1 test diagnostics destination is outside the registered artifact path')
        diagnostic_root=Path(configured)
        diagnostic_root.mkdir(parents=True,exist_ok=True)
        if diagnostic_root.is_symlink() or not diagnostic_root.is_dir():
            raise ValueError('C1 test diagnostics destination is unsafe')
        safe_name=re.sub(r'[^A-Za-z0-9_.-]+','_',test_name).strip('._-')
        test_dir=diagnostic_root/f'{safe_name}-{hashlib.sha256(test_name.encode()).hexdigest()[:10]}'
        test_dir.mkdir(mode=0o700,exist_ok=True)
        if test_dir.is_symlink() or not test_dir.is_dir():
            raise ValueError('C1 test diagnostics test directory is unsafe')
        retained=test_dir/f'harness-{harness_index:03d}'
        retained.mkdir(mode=0o700)  # Existing evidence is never overwritten.
    else:
        retained=Path(tempfile.mkdtemp(prefix='m2a2-c1-cleanup-failure-'))
    entries=[]
    sources=[]
    test_root=Path(test_root)
    evidence=test_root/'evidence'
    if not test_root.is_symlink() and test_root.is_dir() and not evidence.is_symlink() and evidence.is_dir():
        for name in sorted(CLEANUP_DIAGNOSTIC_FILES):
            sources.append((evidence/name,Path('evidence')/name))
    for task_id in sorted(set(TASK_IDS.findall(body))):
        task_root=Path('/tmp')/task_id
        if (task_root.is_symlink() or not task_root.is_dir() or
                task_root.stat().st_uid!=os.getuid()):
            continue
        for name in sorted(CLEANUP_DIAGNOSTIC_FILES):
            sources.append((task_root/name,Path('tasks')/task_id/name))
    total=0
    for source,relative in sources:
        try:
            if source.is_symlink() or not source.is_file():
                continue
            fd=os.open(source,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
            with os.fdopen(fd,'rb') as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise ValueError('diagnostic source is not a regular file')
                data=stream.read(100_001)
            size=len(data)
            if size>100_000 or total+size>500_000:
                entries.append({'path':str(relative),'retained':False,'reason':'size_cap'})
                continue
        except (OSError,ValueError):
            entries.append({'path':str(relative),'retained':False,'reason':'unavailable'})
            continue
        data=re.sub(rb'(?i)(["\']?(?:password|secret|token|api[_-]?key)["\']?\s*:\s*)["\']?[^"\'\s,}]+["\']?',
                    rb'\1"[REDACTED]"',data)
        data=re.sub(rb'(?i)((?:password|secret|token|api[_-]?key)\s*=\s*)\S+',
                    rb'\1[REDACTED]',data)
        target=retained/relative
        target.parent.mkdir(parents=True,exist_ok=True)
        with target.open('xb') as output:
            output.write(data)
        target.chmod(0o600)
        total+=len(data)
        entries.append({'path':str(relative),'retained':True,'bytes':len(data)})
    with (retained/'README.json').open('x',encoding='utf-8') as output:
        output.write(json.dumps({
        'test_data':True,'test_name':test_name,'harness_index':harness_index,
        'total_bytes':total,'files':entries,
        'credentials_included':False},sort_keys=True)+'\n')
    (retained/'README.json').chmod(0o600)
    return retained


class C1InfrastructureHelperTests(unittest.TestCase):
    def setUp(self):
        self._harnesses=[]

    def tearDown(self):
        outcome=getattr(self,'_outcome',None)
        result=getattr(outcome,'result',None)
        failed_cases=[] if result is None else result.failures+result.errors
        test_failed=any(case is self or getattr(case,'test_case',None) is self
                        for case,_traceback in failed_cases)
        for index,(temporary,root,body,result) in enumerate(self._harnesses,1):
            try:
                if test_failed:
                    _retain_cleanup_failure_diagnostics(root,body,self.id(),index)
            finally:
                temporary.cleanup()

    def test_cleanup_failure_diagnostics_are_bounded_allowlisted_and_redacted(self):
        workflow=(ROOT/'.github/workflows/m2a2-c1-calibration.yml').read_text()
        self.assertIn('C1_TEST_DIAGNOSTIC_DIR: c1-artifacts/tests/c1-cleanup-failures',workflow)
        self.assertIn('path: c1-artifacts/',workflow)
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); evidence=root/'evidence';evidence.mkdir()
            (evidence/'process-cleanup-verification-output.txt').write_text(
                '{"reason":"failure","password":"synthetic-secret-value"}\n')
            (evidence/'credentials.json').write_text('synthetic-secret-value')
            retained=_retain_cleanup_failure_diagnostics(root,'',self.id(),1)
            try:
                diagnostic=retained/'evidence/process-cleanup-verification-output.txt'
                self.assertTrue(diagnostic.is_file())
                self.assertIn('[REDACTED]',diagnostic.read_text())
                self.assertNotIn('synthetic-secret-value',diagnostic.read_text())
                self.assertFalse((retained/'evidence/credentials.json').exists())
                metadata=json.loads((retained/'README.json').read_text())
                self.assertIs(metadata['test_data'],True)
                self.assertFalse(metadata['credentials_included'])
                self.assertLessEqual(metadata['total_bytes'],500_000)
            finally:
                shutil.rmtree(retained)

        artifact_directory=Path('c1-artifacts/tests/c1-cleanup-failures')
        existing=set(artifact_directory.iterdir()) if artifact_directory.exists() else set()
        capture=None
        task_id=None
        try:
            with patch.dict(os.environ,{'C1_TEST_DIAGNOSTIC_DIR':str(artifact_directory)}):
                class AssertionFailingHarness(C1InfrastructureHelperTests):
                    def test_intentionally_fails_after_verifier_rejection(self):
                        task=task_id
                        result,_,root=self.harness(f'''id={task}
root=$(c1_task_create "$id")
mkdir -p "$TEST_ROOT/evidence"
printf '{{"task_id":"%s","role":"ingestor"}}\\n' "$id" > "$root/ingestor-launch.json"
c1_cleanup "$id" "$TEST_ROOT/evidence"''')
                        self.root_seen=root
                        self.assertNotEqual(0,result.returncode,'invalid lifecycle evidence must be rejected')
                        self.task_id_seen=task
                        self.fail('intentional assertion failure to exercise teardown retention')
                task_id='m2a2-c1-steady-ci.'+secrets.token_hex(3)
                self.assertFalse((Path('/tmp')/task_id).exists())
                nested=AssertionFailingHarness('test_intentionally_fails_after_verifier_rejection')
                nested_result=unittest.TestResult()
                unittest.TestSuite([nested]).run(nested_result)
                self.assertEqual(1,len(nested_result.failures))
                self.assertEqual([],nested_result.errors)
            created=set(artifact_directory.iterdir())-existing
            self.assertEqual(1,len(created))
            capture=created.pop()
            bundle=capture/'harness-001'
            receipt_path=bundle/'evidence/host-process-cleanup.json'
            task_receipt=bundle/'tasks'/task_id/'host-process-cleanup.json'
            self.assertTrue(receipt_path.is_file(),
                f'capture={capture} files={[str(p.relative_to(capture)) for p in capture.rglob("*")]}')
            self.assertTrue(task_receipt.is_file())
            self.assertEqual(receipt_path.read_bytes(),task_receipt.read_bytes())
            receipt=json.loads(receipt_path.read_text())
            diagnostic=bundle/'evidence/process-cleanup-verification-output.txt'
            self.assertIs(receipt['verified'],False)
            self.assertIn('ingestor',diagnostic.read_text())
            self.assertTrue(any('ingestor' in reason and 'identity' in reason
                                for reason in receipt['reasons']),receipt['reasons'])
            self.assertFalse(nested.root_seen.exists())
        finally:
            if capture is not None and capture.exists() and not capture.is_symlink():
                shutil.rmtree(capture)
            task_root=Path('/tmp')/task_id if task_id else None
            if (task_root is not None and TASK_IDS.fullmatch(task_id) and task_root.is_dir()
                    and not task_root.is_symlink()):
                if task_root.stat().st_uid==os.getuid(): shutil.rmtree(task_root)

    def test_cleanup_diagnostic_source_cap_and_collision_fail_closed(self):
        with tempfile.TemporaryDirectory() as td:
            test_root=Path(td);evidence=test_root/'evidence';evidence.mkdir()
            names=sorted(CLEANUP_DIAGNOSTIC_FILES)[:6]
            for name in names:
                (evidence/name).write_bytes(b'x'*90_000)
            test_name=self.id()+'-'+secrets.token_hex(3)
            destination=Path('c1-artifacts/tests/c1-cleanup-failures')
            test_dir=None
            try:
                with patch.dict(os.environ,{'C1_TEST_DIAGNOSTIC_DIR':str(destination)}):
                    retained=_retain_cleanup_failure_diagnostics(test_root,'',test_name,1)
                    test_dir=retained.parent
                    first=(retained/'README.json').read_bytes()
                    report=json.loads(first)
                    self.assertEqual(450_000,report['total_bytes'])
                    self.assertTrue(any(item.get('reason')=='size_cap' for item in report['files']))
                    with self.assertRaises(FileExistsError):
                        _retain_cleanup_failure_diagnostics(test_root,'',test_name,1)
                    self.assertEqual(first,(retained/'README.json').read_bytes())
            finally:
                if test_dir is not None and test_dir.exists() and not test_dir.is_symlink():
                    shutil.rmtree(test_dir)

    def harness(self, body, *, docker_exit='0', docker_behavior='', extra='', extra_env=None):
        temporary=tempfile.TemporaryDirectory()
        root=Path(temporary.name)
        self._harnesses.append((temporary,root,body,None))
        bin=root/'bin';bin.mkdir(); log=root/'commands.log'
        docker=bin/'docker'
        docker.write_text('#!/bin/bash\nprintf "docker" >> "$COMMAND_LOG"\nprintf " <%s>" "$@" >> "$COMMAND_LOG"\nprintf "\\n" >> "$COMMAND_LOG"\n'
                          'case "$1 $2" in "ps -aq") exit 0;; "volume inspect"|"network inspect") exit 1;; esac\n'
                          'if [[ "$1" == inspect && "$2" != --type ]]; then printf "running\\nrunning\\n"; fi\n'
                          f'{docker_behavior}\nexit {docker_exit}\n')
        docker.chmod(0o755)
        curl=bin/'curl';curl.write_text('#!/bin/bash\nprintf "%s\\n" "$CURL_BODY"\n');curl.chmod(0o755)
        ch=bin/'ch-client';ch.write_text('#!/bin/bash\nprintf "ch-client" >> "$COMMAND_LOG"; printf " <%s>" "$@" >> "$COMMAND_LOG"; printf "\\n" >> "$COMMAND_LOG"\n');ch.chmod(0o755)
        topicid=bin/'topicid';topicid.write_text('#!/bin/bash\nprintf "kafka-id:0123456789abcdef0123456789abcdef\\n"\nprintf "topicid kafka-id:0123456789abcdef0123456789abcdef" >> "$COMMAND_LOG"; printf " <%s>" "$@" >> "$COMMAND_LOG"; printf "\\n" >> "$COMMAND_LOG"\n');topicid.chmod(0o755)
        ready=bin/'kafkaready';ready.write_text('#!/bin/bash\nprintf "kafkaready" >> "$COMMAND_LOG"; printf " <%s>" "$@" >> "$COMMAND_LOG"; printf "\\n" >> "$COMMAND_LOG"\n');ready.chmod(0o755)
        env=os.environ.copy();env.update({'PATH':f'{bin}:{env["PATH"]}','COMMAND_LOG':str(log),
            'C1_CH_CLIENT':str(ch),'C1_TOPICID_BIN':str(topicid),'C1_READINESS_BIN':str(ready),'ROOT':str(ROOT),'TEST_ROOT':str(root),
            'C1_READY_SECONDS':'1','CURL_BODY':'{"status":"ready"}',
            'C1_CAPTURE':str(root/'client-env.txt')})
        env.update(extra_env or {})
        script=f'''set -euo pipefail
source "{HELPER}"
m1b_auth_prepare() {{ echo "auth_prepare <$1>" >> "$COMMAND_LOG"; }}
{extra}
{body}
'''
        result=subprocess.run(['bash','-c',script],env=env,text=True,capture_output=True)
        self._harnesses[-1]=(temporary,root,body,result)
        return result,log.read_text() if log.exists() else '',root

    def test_namespaces_and_task_path_validation(self):
        r,log,_=self.harness('c1_task_validate m2a2-c1-steady-ci.Abc123; c1_task_validate m2a2-c1-burst-ci.XyZ789; if c1_task_validate m2a2-c1-other-ci.Abc123; then exit 7; fi; test "$(c1_task_create m2a2-c1-steady-ci.Abc123)" = /tmp/m2a2-c1-steady-ci.Abc123; rm -rf /tmp/m2a2-c1-steady-ci.Abc123')
        self.assertEqual(r.returncode,0,r.stderr)
        bad,_,_=self.harness('c1_task_validate m2a2-c1-invalid-ci.Abc123')
        self.assertNotEqual(bad.returncode,0)

    def test_service_commands_pin_resources_versions_and_task_isolation(self):
        r,log,root=self.harness('id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id/creds"; printf "%s\\n" "$id" > "/tmp/$id/task-id.txt"; printf x > "/tmp/$id/ch.env"; c1_start_services "$id" "/tmp/$id"; c1_stop_startup_diagnostic "$id" "/tmp/$id"; rm -rf "/tmp/$id"',
             extra='m1b_auth_prepare() { :; }')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertIn('--memory=768m',log);self.assertIn('--cpus=1',log);self.assertIn('--pids-limit=256',log)
        self.assertIn('clickhouse/clickhouse-server:24.3-alpine',log)
        self.assertIn('confluentinc/cp-kafka:7.6.0',Path(ROOT/'scripts/m1b_ci_kafka_auth.sh').read_text())
        self.assertIn('m2a2-c1-steady-ci.Abc123-net',log)
        self.assertIn('m2a2-c1-steady-ci.Abc123-kafka',log)
        self.assertIn('KAFKA_SASL_ENABLED_MECHANISMS=PLAIN',log)
        self.assertIn('m2a2-c1-steady-ci.Abc123-ch-data',log)
        self.assertIn('<KAFKA_NUM_NETWORK_THREADS=1>',log)
        self.assertIn('<KAFKA_NUM_IO_THREADS=2>',log)
        self.assertIn('<KAFKA_HEAP_OPTS=-Xms256M -Xmx256M>',log)
        self.assertIn('<--memory-swap=768m>',log)
        self.assertIn('<KAFKA_PROCESS_ROLES=broker,controller>',log)
        self.assertIn('<KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SASL:SASL_PLAINTEXT,SASL_HOST:SASL_PLAINTEXT>',log)
        self.assertIn('C1_READINESS_BIN',HELPER.read_text())
        self.assertNotIn('kafka-topics --bootstrap-server localhost:9092',HELPER.read_text().split('c1_wait_services() {',1)[1].split('c1_initialize_services() {',1)[0])
        self.assertIn('<KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=false>',log)

    def test_one_cpu_broker_threads_are_c1_only(self):
        for task in ('m1c-c5-ci.Abc123','m2a2-s0-ci.Abc123','m2a2-s1-ci.Abc123'):
            r,log,_=self.harness(
                f'm1b_auth_start_broker {task}-kafka net /tmp/{task} 29096 29096 m1c.task',
                extra='m1b_auth_prepare() { :; }')
            self.assertEqual(r.returncode,0,r.stderr)
            self.assertNotIn('KAFKA_NUM_NETWORK_THREADS',log)
            self.assertNotIn('KAFKA_NUM_IO_THREADS',log)
        c5='m1c-c5-ci.Abc123'
        refused,log,_=self.harness(
            f'if m1b_auth_start_broker {c5}-kafka net /tmp/{c5} 29096 29096 m1c.task c1-one-cpu; then exit 9; fi',
            extra='m1b_auth_prepare() { :; }')
        self.assertEqual(refused.returncode,0,refused.stderr)
        self.assertEqual(log,'')
        refused,log,_=self.harness(
            'if m1b_auth_start_broker other-kafka net /tmp/m2a2-c1-steady-ci.Abc123 29096 29096 m1c.task c1-one-cpu; then exit 9; fi',
            extra='m1b_auth_prepare() { :; }')
        self.assertEqual(refused.returncode,0,refused.stderr)
        self.assertEqual(log,'')

    def test_startup_diagnostic_precedes_kafka_and_stops_before_workload(self):
        r,log,root=self.harness('''
id=m2a2-c1-steady-ci.Start1
c1_task_create "$id" >/dev/null
mkdir -p "$TEST_ROOT/evidence"
c1_start_services "$id" "/tmp/$id"
test -s "/tmp/$id/startup-process-registered.tsv"
test ! -e "/tmp/$id/processor-identity.json"
c1_wait_services "$id" 2
python3 scripts/m2a2_c1_process_cleanup.py "/tmp/$id" "$TEST_ROOT/evidence" "$id" --startup >/dev/null
c1_cleanup "$id" "$TEST_ROOT/evidence"
test ! -e "/tmp/$id"
''',extra='m1b_auth_prepare() { :; }',
            docker_behavior='''if [[ "$*" == *confluentinc/cp-kafka:7.6.0* ]]; then
  test -s /tmp/m2a2-c1-steady-ci.Start1/startup-process-registered.tsv || exit 42
  test -s /tmp/m2a2-c1-steady-ci.Start1/startup-identity.json || exit 43
fi''')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertLess(log.index('clickhouse/clickhouse-server:24.3-alpine'),
                        log.index('m2a2-c1-steady-ci.Start1-kafka'))
        self.assertTrue((root/'evidence/kafka-startup-samples.jsonl').is_file())
        status=json.loads((root/'evidence/kafka-startup-status.json').read_text())
        self.assertEqual(status['reason'],'stop_file')
        receipt=json.loads((root/'evidence/startup-process-cleanup.json').read_text())
        self.assertTrue(receipt['verified']);self.assertEqual(receipt['registered_count'],1)

    def test_startup_evidence_is_in_hosted_upload_tree(self):
        workflow=(ROOT/'.github/workflows/m2a2-c1-calibration.yml').read_text()
        cleanup=(ROOT/'scripts/m1b_ci_cleanup.sh').read_text()
        infra=HELPER.read_text()
        self.assertIn('evidence="c1-artifacts/c1/$arm"',workflow)
        self.assertIn('path: c1-artifacts/',workflow)
        self.assertIn('if: always()',workflow[workflow.index('name: Retain bounded evidence'):])
        self.assertIn('c1_retain_startup_diagnostic "$id" "$root" "$evidence"',infra)
        self.assertIn('"$evidence_dir/$name-final-state.txt"',cleanup)
        self.assertIn('bash scripts/m1b_ci_cleanup.sh "$id" "$evidence"',infra)
        self.assertIn('"startup-process-cleanup.json"',
                      (ROOT/'scripts/m2a2_c1_process_cleanup.py').read_text())
        for name in ('kafka-startup-samples.jsonl','kafka-startup-status.json',
                     'startup-process-registered.tsv','startup-identity.json',
                     'startup-runner-status.json'):
            self.assertIn(name,infra)

    def test_failed_kafka_startup_retains_verified_diagnostic(self):
        r,_,root=self.harness('''
id=m2a2-c1-steady-ci.Fail01
c1_task_create "$id" >/dev/null
mkdir -p "$TEST_ROOT/evidence"
if c1_start_services "$id" "/tmp/$id"; then exit 9; fi
c1_cleanup "$id" "$TEST_ROOT/evidence"
''',extra='m1b_auth_prepare() { :; }; m1b_auth_start_broker() { return 31; }')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertTrue((root/'evidence/kafka-startup-samples.jsonl').is_file())
        self.assertTrue(json.loads((root/'evidence/startup-process-cleanup.json').read_text())['verified'])
        log_capture=json.loads((root/'evidence/kafka-startup-log-capture.json').read_text())
        self.assertEqual(log_capture['status'],'capture_failed')
        self.assertLessEqual((root/'evidence/kafka-startup-log-capture.json').stat().st_size,1000)

    def test_startup_logs_bind_immutable_container_id_redact_credentials_and_obey_cap(self):
        cid='a'*64
        behavior=f'''if [[ "$1 $2" == "inspect --type" ]]; then
  printf '%s\\n' '[{{"Id":"{cid}","Name":"/m2a2-c1-steady-ci.Log001-kafka","Config":{{"Labels":{{"m1c.task":"m2a2-c1-steady-ci.Log001"}}}}}}]'; exit 0
fi
        if [[ "$1" == logs ]]; then printf 'startup password=super-secret readiness=replaylens-invalid-readiness-password jaas password="quoted-secret" pthread_create(EAGAIN)'; exit 0; fi'''
        body=f'''id=m2a2-c1-steady-ci.Log001
root=$(c1_task_create "$id")
mkdir -p "$TEST_ROOT/evidence" "$root/creds"
printf 'super-secret\\n' > "$root/creds/admin.password"
printf 'replaylens-invalid-readiness-password\\n' > "$root/creds/readiness-invalid.password"
printf '{{"task_id":"%s","container_name":"%s-kafka","container_id":"{cid}"}}\\n' "$id" "$id" > "$root/kafka-startup-status.json"
c1_retain_startup_diagnostic "$id" "$root" "$TEST_ROOT/evidence"
rm -rf "$root"
'''
        r,log,root=self.harness(body,docker_behavior=behavior)
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertTrue((root/'evidence/kafka-startup-logs.txt').is_file(),
                        (root/'evidence/kafka-startup-log-capture.json').read_text()+' '+log)
        retained=(root/'evidence/kafka-startup-logs.txt').read_text()
        self.assertIn('[REDACTED]',retained);self.assertNotIn('super-secret',retained)
        self.assertNotIn('quoted-secret',retained)
        self.assertNotIn('replaylens-invalid-readiness-password',retained)
        receipt=json.loads((root/'evidence/kafka-startup-log-capture.json').read_text())
        self.assertEqual(receipt['status'],'captured');self.assertEqual(receipt['container_id'],cid)
        self.assertIn(f'docker <logs> <--tail> <200> <{cid}>',log)

    def test_startup_log_output_cap_is_bounded(self):
        cid='b'*64
        behavior=f'''if [[ "$1 $2" == "inspect --type" ]]; then
  printf '%s\\n' '[{{"Id":"{cid}","Name":"/m2a2-c1-steady-ci.Cap001-kafka","Config":{{"Labels":{{"m1c.task":"m2a2-c1-steady-ci.Cap001"}}}}}}]'; exit 0
fi
        if [[ "$1" == logs ]]; then head -c 1100000 /dev/zero | tr '\\0' X; exit 0; fi'''
        body=f'''id=m2a2-c1-steady-ci.Cap001
root=$(c1_task_create "$id")
mkdir -p "$TEST_ROOT/evidence" "$root/creds"
printf '{{"task_id":"%s","container_name":"%s-kafka","container_id":"{cid}"}}\\n' "$id" "$id" > "$root/kafka-startup-status.json"
c1_retain_startup_diagnostic "$id" "$root" "$TEST_ROOT/evidence"
rm -rf "$root"
'''
        r,_,root=self.harness(body,docker_behavior=behavior)
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertLessEqual((root/'evidence/kafka-startup-logs.txt').stat().st_size,1_000_000)
        receipt=json.loads((root/'evidence/kafka-startup-log-capture.json').read_text())
        self.assertEqual(receipt['status'],'docker_logs_failed')

    def test_startup_log_capture_resolves_immutable_id_when_sampler_missed_first_sample(self):
        cid='c'*64
        behavior=f'''if [[ "$1 $2" == "inspect --type" ]]; then
  printf '%s\\n' '[{{"Id":"{cid}","Name":"/m2a2-c1-burst-ci.Miss01-kafka","Config":{{"Labels":{{"m1c.task":"m2a2-c1-burst-ci.Miss01"}}}}}}]'; exit 0
fi
if [[ "$1" == logs ]]; then printf 'early startup failure'; exit 0; fi'''
        body='''id=m2a2-c1-burst-ci.Miss01
root=$(c1_task_create "$id")
mkdir -p "$TEST_ROOT/evidence"
printf '{"task_id":"%s","container_name":"%s-kafka","container_id":null}\\n' "$id" "$id" > "$root/kafka-startup-status.json"
c1_retain_startup_diagnostic "$id" "$root" "$TEST_ROOT/evidence"
rm -rf "$root"
'''
        r,log,root=self.harness(body,docker_behavior=behavior)
        self.assertEqual(r.returncode,0,r.stderr)
        receipt=json.loads((root/'evidence/kafka-startup-log-capture.json').read_text())
        self.assertEqual(receipt['container_id'],cid);self.assertEqual(receipt['status'],'captured')
        self.assertEqual(log.count(f'<{cid}>'),2)

    def test_interrupted_startup_is_cleaned_from_fresh_shell(self):
        r,_,root=self.harness('''
id=m2a2-c1-burst-ci.Int001
c1_task_create "$id" >/dev/null
mkdir -p "$TEST_ROOT/evidence"
c1_start_startup_diagnostic "$id" "/tmp/$id"
bash -c 'source scripts/m2a2_c1_infra.sh; c1_cleanup "$1" "$2"' _ "$id" "$TEST_ROOT/evidence"
test ! -e "/tmp/$id"
''')
        self.assertEqual(r.returncode,0,r.stderr)
        receipt=json.loads((root/'evidence/startup-process-cleanup.json').read_text())
        self.assertTrue(receipt['verified'])

    def test_startup_identity_tamper_fails_cleanup(self):
        r,_,root=self.harness('''
id=m2a2-c1-steady-ci.Tamper
c1_task_create "$id" >/dev/null
mkdir -p "$TEST_ROOT/evidence"
c1_start_startup_diagnostic "$id" "/tmp/$id"
cp "/tmp/$id/startup-identity.json" "$TEST_ROOT/original-identity.json"
python3 - "/tmp/$id/startup-identity.json" <<'PY'
import json,sys
p=sys.argv[1]; row=json.load(open(p)); row['monitor_start_ticks']='1'
open(p,'w').write(json.dumps(row)+'\\n')
PY
if c1_cleanup "$id" "$TEST_ROOT/evidence"; then exit 10; fi
test -d "/tmp/$id"
cp "$TEST_ROOT/original-identity.json" "/tmp/$id/startup-identity.json"
c1_cleanup "$id" "$TEST_ROOT/evidence"
''')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertTrue(json.loads((root/'evidence/startup-process-cleanup.json').read_text())['verified'])

    def test_unverified_startup_termination_prevents_cleanup(self):
        r,_,root=self.harness('''
id=m2a2-c1-steady-ci.BadEnd
c1_task_create "$id" >/dev/null
mkdir -p "$TEST_ROOT/evidence"
c1_start_startup_diagnostic "$id" "/tmp/$id"
c1_stop_startup_diagnostic "$id" "/tmp/$id"
cp "/tmp/$id/startup-runner-status.json" "$TEST_ROOT/original-status.json"
python3 - "/tmp/$id/startup-runner-status.json" <<'PY'
import json,sys
p=sys.argv[1]; row=json.load(open(p));row['group_stopped']=False
open(p,'w').write(json.dumps(row)+'\\n')
PY
if c1_cleanup "$id" "$TEST_ROOT/evidence"; then exit 10; fi
test -d "/tmp/$id"
cp "$TEST_ROOT/original-status.json" "/tmp/$id/startup-runner-status.json"
c1_cleanup "$id" "$TEST_ROOT/evidence"
''')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertTrue(json.loads((root/'evidence/startup-process-cleanup.json').read_text())['verified'])

    def test_service_start_failure_propagates_before_container_start(self):
        r,log,_=self.harness('id=m2a2-c1-steady-ci.Abc123; c1_start_services "$id" "/tmp/$id"',
            docker_behavior='if [[ "$1 $2" == "network create" ]]; then exit 31; fi',
            extra='m1b_auth_prepare() { :; }')
        self.assertNotEqual(r.returncode,0)
        self.assertNotIn('docker <run>',log)

    def test_kafka_auth_helper_retains_c5_and_s0_s1_task_namespaces(self):
        ids=('m1c-c5-ci.Abc123','m2a2-s0-ci.Abc123','m2a2-s1-ci.Abc123',
             'm2a2-c1-steady-ci.Abc123','m2a2-c1-burst-ci.Abc123')
        calls='; '.join(f'm1b_auth_start_broker "{task}-kafka" net /tmp/{task} 29096 29096 m1c.task' for task in ids)
        r,log,_=self.harness(calls)
        self.assertEqual(r.returncode,0,r.stderr)
        for task in ids:
            self.assertIn(task+'-kafka',log)

    def test_clickhouse_credentials_and_role_are_private_and_bound(self):
        r,_,root=self.harness('''id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id"; c1_prepare_clickhouse "$id" "/tmp/$id"; test "$(stat -c %a "/tmp/$id/admin.password")" = 600; test "$(stat -c %a "/tmp/$id/processor-role.sql")" = 600; grep -q "CREATE USER IF NOT EXISTS m1c_processor" "/tmp/$id/processor-role.sql"; grep -q "metric_event_attempts_v2" "/tmp/$id/processor-role.sql"; grep -q "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1" "/tmp/$id/ch.env"; rm -rf "/tmp/$id"''')
        self.assertEqual(r.returncode,0,r.stderr)

    def test_actual_kafka_acl_initialization_is_task_scoped(self):
        r,log,_=self.harness('m1b_auth_acls task-kafka task.raw task.alerts task.dlq task.group')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertIn('User:ingestor',log);self.assertIn('task.raw',log)
        self.assertIn('User:processor',log);self.assertIn('task.alerts',log)
        self.assertIn('task.dlq',log);self.assertIn('task.group',log)

    def test_c1_generation_identity_gets_only_task_scoped_alert_dlq_describe(self):
        task='m2a2-c1-steady-ci.Abc123'
        r,log,_=self.harness(
            f'm1b_auth_acls task-kafka {task}.raw {task}.alerts {task}.dlq {task}.group; '
            f'c1_grant_generation_describe task-kafka {task}.alerts {task}.dlq')
        self.assertEqual(r.returncode,0,r.stderr)
        rows=[line for line in log.splitlines() if 'kafka-acls' in line and
              'User:ingestor' in line and '--operation> <Describe>' in line and
              (task+'.alerts' in line or task+'.dlq' in line)]
        self.assertEqual(len(rows),2,log)
        raw=next(line for line in log.splitlines() if 'kafka-acls' in line and task+'.raw' in line)
        self.assertIn('User:ingestor',raw)
        self.assertIn('--operation> <Write>',raw)
        self.assertIn('--operation> <Describe>',raw)
        for topic in (task+'.alerts',task+'.dlq'):
            row=next(line for line in rows if topic in line)
            self.assertIn('User:ingestor',row)
            self.assertIn('--operation> <Describe>',row)
            self.assertNotIn('--operation> <Read>',row)
            self.assertNotIn('--operation> <Write>',row)
        denied,_,_=self.harness('c1_grant_generation_describe task-kafka unrelated.alerts')
        self.assertNotEqual(denied.returncode,0)

    def test_initialization_binds_topics_schema_acls_and_generation(self):
        r,log,root=self.harness('''id=m2a2-c1-burst-ci.Abc123; mkdir -p "/tmp/$id/creds" "$TEST_ROOT/evidence"; touch "/tmp/$id/creds/ingestor.password"; c1_prepare_clickhouse "$id" "/tmp/$id"; c1_initialize_services "$id" "/tmp/$id" "$TEST_ROOT/evidence"; rm -rf "/tmp/$id"''',
            extra='m1b_auth_prepare() { :; }',
        )
        self.assertEqual(r.returncode,0,r.stderr+"\n"+log)
        self.assertIn('kafka-topics',log);self.assertIn('<--partitions> <1>',log)
        self.assertIn('clickhouse-client',log);self.assertIn('kafka-acls',log)
        self.assertIn('kafka-id:0123456789abcdef0123456789abcdef', (root/'evidence/topic-generation.txt').read_text() if (root/'evidence/topic-generation.txt').exists() else log)
        self.assertIn('metric_event_attempts_v2',Path(ROOT/'infra/clickhouse/schema.sql').read_text())

    def test_cleanup_rejects_unrelated_namespace(self):
        r,_,_=self.harness('c1_cleanup m1c-c5-ci.Abc123 "$TEST_ROOT/evidence"')
        self.assertNotEqual(r.returncode,0)

    def test_cleanup_accepts_only_registered_c1_resources(self):
        r,log,root=self.harness('''id=m2a2-c1-burst-ci.Abc123; mkdir -p "/tmp/$id" "$TEST_ROOT/evidence"; c1_cleanup "$id" "$TEST_ROOT/evidence"; test ! -e "/tmp/$id"''',
            extra='''cat > "$(command -v docker)" <<'SH'
#!/bin/bash
printf 'docker' >> "$COMMAND_LOG"; printf ' <%s>' "$@" >> "$COMMAND_LOG"; printf '\\n' >> "$COMMAND_LOG"
case "$1 $2" in
  "ps -aq") exit 0 ;;
  "volume inspect"|"network inspect") exit 1 ;;
esac
exit 0
SH
chmod +x "$(command -v docker)"''')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertNotIn('devsync-db-1',log)

    def test_core_over_cap_still_attempts_independent_docker_teardown(self):
        result, calls, _ = self.harness(r'''
source scripts/m2a2_core_infra.sh
root=$(mktemp -d /tmp/m2a2-core-c2a-ci.XXXXXX)
trap 'rmdir "$root" 2>/dev/null || true' EXIT
id=${root##*/}
evidence="$TEST_ROOT/evidence"
mkdir -m 0700 "$evidence"
truncate -s $((32 * 1024 * 1024 + 1)) "$evidence/capture.jsonl"
c1_stop_clients() { printf 'stop-clients\n' >> "$COMMAND_LOG"; }
python3() {
  case "$1" in
    scripts/m2a2_c1_process_cleanup.py) printf 'verify-processes\n' >> "$COMMAND_LOG" ;;
    scripts/m2a2_c1_container_cleanup.py) printf 'verify-containers\n' >> "$COMMAND_LOG"; return 1 ;;
    *) command python3 "$@" ;;
  esac
}
export TASK_ID="$id"
if c1_cleanup "$id" "$evidence"; then exit 11; fi
test ! -e "$root"
test "$(stat -c %s "$evidence/capture.jsonl")" -eq $((32 * 1024 * 1024 + 1))
''', extra=r'''
cat > "$(command -v docker)" <<'SH'
#!/bin/bash
printf 'docker' >> "$COMMAND_LOG"; printf ' <%s>' "$@" >> "$COMMAND_LOG"; printf '\n' >> "$COMMAND_LOG"
case "$1 $2" in
  'ps -aq') exit 0 ;;
  'volume inspect'|'network inspect') printf '%s\n' "$TASK_ID" ;;
  'volume rm'|'network rm') exit 0 ;;
esac
SH
''')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('C1 retained evidence exceeds 32 MiB', result.stderr)
        self.assertIn('stop-clients', calls)
        self.assertIn('verify-processes', calls)
        self.assertIn('verify-containers', calls)
        self.assertRegex(calls, r'<volume> <rm> <[^>]+-kafka-data>')
        self.assertRegex(calls, r'<volume> <rm> <[^>]+-ch-data>')
        self.assertRegex(calls, r'<network> <rm> <[^>]+-net>')

    def test_cleanup_preserves_c5_and_s0_s1_namespaces(self):
        ids=('m1c-c5-ci.Abc123','m2a2-s0-ci.Abc123','m2a2-s1-ci.Abc123')
        calls='; '.join(f'bash scripts/m1b_ci_cleanup.sh {task} "$TEST_ROOT/evidence"' for task in ids)
        behavior='''if [[ "$1 $2" == "ps -aq" ]]; then exit 0; fi
if [[ "$1 $2" == "volume inspect" || "$1 $2" == "network inspect" ]]; then exit 1; fi'''
        r,log,_=self.harness(calls,docker_behavior=behavior)
        self.assertEqual(r.returncode,0,r.stderr)

    def test_readiness_timeout_and_initialization_failure_propagate(self):
        timeout,_,_=self.harness('c1_wait_services m2a2-c1-steady-ci.Abc123 1',
            docker_behavior='if [[ "$1" == inspect ]]; then exit 0; else exit 1; fi')
        self.assertNotEqual(timeout.returncode,0)
        self.assertIn('readiness timed out',timeout.stderr)

        failed,log,_=self.harness('''id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id/creds" "$TEST_ROOT/evidence"; touch "/tmp/$id/creds/ingestor.password"; c1_prepare_clickhouse "$id" "/tmp/$id"; c1_initialize_services "$id" "/tmp/$id" "$TEST_ROOT/evidence"; rm -rf "/tmp/$id"''',
            docker_behavior='if [[ "$*" == *--multiquery* ]]; then exit 23; fi')
        self.assertNotEqual(failed.returncode,0)
        self.assertNotIn('<--create>',log)

    def test_readiness_deadline_and_command_failure_propagate(self):
        r,_,_=self.harness('c1_wait_services m2a2-c1-steady-ci.Abc123 1',docker_exit='1')
        self.assertNotEqual(r.returncode,0)

    def test_bad_password_probe_uses_disposable_task_file_and_fails_closed(self):
        source=HELPER.read_text()
        readiness=source.split('c1_wait_services() {',1)[1].split('c1_initialize_services() {',1)[0]
        self.assertIn("readiness-invalid.password",readiness)
        self.assertIn("os.O_EXCL",readiness)
        self.assertIn("path.unlink(missing_ok=True)",readiness)
        self.assertIn("KAFKA_READINESS_NEGATIVE_TEST",readiness)
        self.assertIn("credential_file_removed':True",readiness)
        self.assertNotRegex(readiness,r"replace\(original\)|open\(.*admin\.password.*O_TRUNC")

    def test_bad_password_probe_removes_temporary_file_and_preserves_admin_credential(self):
        body='''id=m2a2-c1-steady-ci.Auth01
root=$(c1_task_create "$id")
mkdir -p "$root/creds"
printf 'original-admin-secret\\n' > "$root/creds/admin.password"
cat > "$TEST_ROOT/bin/kafkaready" <<'SH'
#!/bin/bash
if [[ "${KAFKA_READINESS_NEGATIVE_TEST:-0}" == 1 ]]; then
  if grep -q replaylens-invalid-readiness-password "$KAFKA_SASL_PASSWORD_FILE"; then
    printf 'authentication_failure\\n' >&2; exit 1
  fi
fi
printf 'ready\\n'
SH
chmod 0755 "$TEST_ROOT/bin/kafkaready"
export C1_READINESS_BIN="$TEST_ROOT/bin/kafkaready" C1_READINESS_AUTH_NEGATIVE_TEST=1
c1_wait_services "$id" 3 >/dev/null
test "$(cat "$root/creds/admin.password")" = original-admin-secret
test ! -e "$root/creds/readiness-invalid.password"
python3 - "$root/readiness-auth-negative.json" "$id" <<'PY'
import json,sys
r=json.load(open(sys.argv[1])); assert r=={'version':1,'task_id':sys.argv[2],'status':'rejected_bad_credentials','exit_code':1,'diagnostic':'authentication_failure','credential_file_removed':True}
PY
rm -rf "$root"
'''
        r,_,_=self.harness(body,extra_env={'KAFKA_READINESS_NEGATIVE_TEST':'1','KAFKA_TLS_CA_FILE':'/deliberately-unreadable'})
        self.assertEqual(r.returncode,0,r.stderr)

    def test_readiness_rejects_exited_service_immediately(self):
        r,_,_=self.harness('c1_wait_services m2a2-c1-steady-ci.Abc123 30',
            docker_behavior='if [[ "$1" == inspect ]]; then printf "running\\nexited\\n"; exit 0; fi; exit 1')
        self.assertNotEqual(r.returncode,0)
        self.assertIn('service exited before readiness',r.stderr)

    def test_client_http_readiness_timeout_and_early_exit(self):
        timeout,_,_=self.harness('''id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id"; c1_assert_runner_alive() { :; }; export CURL_BODY='{"status":"not_ready"}'; if c1_wait_http_ready "$id" "/tmp/$id" ingestor http://127.0.0.1:18080/ready 1; then exit 8; fi; rm -rf "/tmp/$id"''')
        self.assertEqual(timeout.returncode,0,timeout.stderr)
        self.assertIn('readiness timed out',timeout.stderr)
        exited,_,_=self.harness('''id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id"; c1_assert_runner_alive() { echo runner-exited >&2; return 1; }; if c1_wait_http_ready "$id" "/tmp/$id" processor http://127.0.0.1:19194/ready 30; then exit 9; fi; rm -rf "/tmp/$id"''')
        self.assertEqual(exited.returncode,0)
        self.assertIn('runner-exited',exited.stderr)

    def test_actual_ingestor_and_processor_launch_binding_readiness_and_cleanup(self):
        task='m2a2-c1-steady-ci.'+secrets.token_hex(3)
        script=f'''set -euo pipefail
source "{HELPER}"
id={task}
root=$(c1_task_create "$id")
mkdir -p "$root/creds"
printf kafka-secret > "$root/creds/ingestor.password"
printf processor-secret > "$root/creds/processor.password"
printf '%s\\n' "$id.raw" > "$root/topic.txt"
printf 'kafka-id:0123456789abcdef0123456789abcdef\\n' > "$root/topic-generation.txt"
printf '%s\\n' "$id.group" > "$root/group.txt"
c1_prepare_clickhouse "$id" "$root"
test "$(stat -c %a "$root/processor-ch.password")" = 600
cat > "$TEST_ROOT/fake-production-binary" <<'BIN'
#!/bin/bash
printf 'topic=%s tenant_keys=%s kafka_user=%s password_file=%s ch_user=%s ledger=%s generation=%s\\n' \\
  "$KAFKA_TOPIC_RAW" "$API_KEYS_PATH" "$KAFKA_SASL_USERNAME" "$KAFKA_SASL_PASSWORD_FILE" \\
  "$CLICKHOUSE_USER" "$PROCESSOR_EVENT_LEDGER_V2" "$PROCESSOR_EXPECTED_TOPIC_GENERATION" >> "$C1_CAPTURE"
trap 'exit 0' TERM INT
while :; do sleep .1; done
BIN
chmod 0700 "$TEST_ROOT/fake-production-binary"
c1_start_ingestor "$id" "$root" "$TEST_ROOT/fake-production-binary" "$TEST_ROOT/evidence" >/dev/null
c1_wait_http_ready "$id" "$root" ingestor http://127.0.0.1:18080/ready 10
c1_start_processor "$id" "$root" "$TEST_ROOT/fake-production-binary" "$TEST_ROOT/evidence" >/dev/null
c1_wait_http_ready "$id" "$root" processor http://127.0.0.1:19194/ready 10
c1_start_sampler "$id" "$root" "$TEST_ROOT/evidence" 30 >/dev/null
# Match production: drain stops clients, sampler shutdown is a separate helper,
# and final cleanup starts another shell with no in-memory runner arrays.
bash -c 'source scripts/m2a2_c1_infra.sh; c1_stop_clients "$1" "$2"' _ "$id" "$root"
bash -c 'source scripts/m2a2_c1_infra.sh; c1_stop_sampler "$1" "$2" "$3"' _ "$id" "$root" "$TEST_ROOT/evidence"
grep -q ':tenant-a$' "$root/api-keys"
test "$(stat -c %a "$root/api.header")" = 600
bash -c 'source scripts/m2a2_c1_infra.sh; c1_cleanup "$1" "$2"' _ "$id" "$TEST_ROOT/evidence"
python3 - "$TEST_ROOT/evidence/host-process-cleanup.json" <<'PY'
import json,sys
r=json.load(open(sys.argv[1]))
assert r['verified'] is True and r['registered_count']==3
assert {{p['role'] for p in r['processes']}}=={{'ingestor','processor','sampler'}}
assert all(p['disposition']=='already_stopped_verified' for p in r['processes'])
PY
bash -c 'source scripts/m2a2_c1_infra.sh; c1_fallback_cleanup "$1" "$2"' _ "$id" "$TEST_ROOT/fallback-evidence"
cat "$C1_CAPTURE"
cat "$TEST_ROOT/evidence/ingestor-runner-status.json" "$TEST_ROOT/evidence/processor-runner-status.json"
cat "$TEST_ROOT/evidence/sampler-runner-status.json" "$TEST_ROOT/evidence/host-process-registered.tsv"
cat "$TEST_ROOT/evidence/ingestor.log" "$TEST_ROOT/evidence/processor.log"
cat "$TEST_ROOT/evidence/ingestor-launch.json" "$TEST_ROOT/evidence/processor-launch.json"
'''
        r,_,_=self.harness(script)
        self.assertEqual(r.returncode,0,r.stderr)
        capture=r.stdout
        self.assertIn('topic='+task+'.raw',capture)
        self.assertIn('kafka_user=ingestor',capture)
        self.assertIn('password_file=/tmp/'+task+'/creds/ingestor.password',capture)
        self.assertIn('ch_user=m1c_processor',capture)
        self.assertIn('ledger=true',capture)
        self.assertIn('generation=kafka-id:0123456789abcdef0123456789abcdef',capture)
        self.assertGreaterEqual(r.stdout.count('"group_stopped": true'),2)
        self.assertIn('"process_group_rss_ceiling_mib": 128',r.stdout)
        self.assertIn('"process_group_rss_ceiling_mib": 384',r.stdout)
        self.assertGreaterEqual(r.stdout.count('"reserve_gib": 2'),2)
        self.assertGreaterEqual(r.stdout.count('"group_stopped": true'),3)
        self.assertNotIn('CLICKHOUSE_PASSWORD=',r.stdout)
        self.assertFalse(Path('/tmp/'+task).exists())

    def test_missing_relative_and_symlink_binaries_fail_closed(self):
        r,log,root=self.harness('''id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id"; touch "$TEST_ROOT/fake"; chmod 0700 "$TEST_ROOT/fake"; ln -s "$TEST_ROOT/fake" "$TEST_ROOT/link"; if c1_validate_binary missing; then exit 8; fi; if c1_validate_binary relative/path; then exit 9; fi; if c1_validate_binary "$TEST_ROOT/link"; then exit 10; fi; rm -rf "/tmp/$id"''')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertEqual(log,'')

    def test_immediate_client_exit_is_detected_and_cleaned(self):
        task='m2a2-c1-steady-ci.'+secrets.token_hex(3)
        script=f'''set -euo pipefail
source "{HELPER}"
id={task}; root=$(c1_task_create "$id"); mkdir -p "$root/creds"
printf x > "$root/creds/ingestor.password"
printf '%s\\n' "$id.raw" > "$root/topic.txt"
printf 'kafka-id:0123456789abcdef0123456789abcdef\\n' > "$root/topic-generation.txt"
if c1_start_ingestor "$id" "$root" /usr/bin/false "$TEST_ROOT/evidence"; then exit 9; fi
c1_cleanup "$id" "$TEST_ROOT/evidence"
'''
        r,_,_=self.harness(script)
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertFalse(Path('/tmp/'+task).exists())

    def test_real_sampler_start_identity_stop_receipt_and_interrupted_cleanup(self):
        task='m2a2-c1-burst-ci.'+secrets.token_hex(3)
        script=f'''set -euo pipefail
source "{HELPER}"
id={task}
root=$(c1_task_create "$id")
c1_start_sampler "$id" "$root" "$TEST_ROOT/evidence" 30 >/dev/null
c1_assert_runner_alive "$id" "$root" sampler
bash -c 'source scripts/m2a2_c1_infra.sh; c1_stop_sampler "$1" "$2" "$3"' _ "$id" "$root" "$TEST_ROOT/evidence"
bash -c 'source scripts/m2a2_c1_infra.sh; c1_cleanup "$1" "$2"' _ "$id" "$TEST_ROOT/evidence"
printf 'SAMPLER_STATUS='; cat "$TEST_ROOT/evidence/sampler-status.json"
printf 'CLEANUP='; cat "$TEST_ROOT/evidence/host-process-cleanup.json"
printf 'SAMPLE='; head -n 1 "$TEST_ROOT/evidence/resource-samples.jsonl"
printf 'RUNNER_STATUS='; cat "$TEST_ROOT/evidence/sampler-runner-status.json"
printf 'LAUNCH='; cat "$TEST_ROOT/evidence/sampler-launch.json"
'''
        r,_,_=self.harness(script)
        self.assertEqual(r.returncode,0,r.stderr)
        status_line=next(line for line in r.stdout.splitlines() if line.startswith('SAMPLER_STATUS='))
        status=__import__('json').loads(status_line.split('=',1)[1])
        self.assertEqual(status['reason'],'stop_file')
        self.assertGreater(status['samples'],0)
        self.assertTrue(any(line.startswith('SAMPLE={') for line in r.stdout.splitlines()))
        self.assertIn('"group_stopped": true',r.stdout)
        self.assertIn('"process_group_rss_ceiling_mib": 64',r.stdout)
        self.assertFalse(Path('/tmp/'+task).exists())

    def test_sampler_invalid_deadline_fails_before_launch(self):
        r,log,_=self.harness('''id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id"; if c1_start_sampler "$id" "/tmp/$id" "$TEST_ROOT/evidence" 0; then exit 8; fi; rm -rf "/tmp/$id"''')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertNotIn('run_bounded.py',log)


if __name__=='__main__':unittest.main()
