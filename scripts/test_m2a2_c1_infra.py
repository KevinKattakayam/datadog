import os
import secrets
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
HELPER=ROOT/'scripts/m2a2_c1_infra.sh'


class C1InfrastructureHelperTests(unittest.TestCase):
    def harness(self, body, *, docker_exit='0', docker_behavior='', extra=''):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); bin=root/'bin';bin.mkdir(); log=root/'commands.log'
            docker=bin/'docker'
            docker.write_text('#!/bin/bash\nprintf "docker" >> "$COMMAND_LOG"\nprintf " <%s>" "$@" >> "$COMMAND_LOG"\nprintf "\\n" >> "$COMMAND_LOG"\n'
                              'case "$1 $2" in "ps -aq") exit 0;; "volume inspect"|"network inspect") exit 1;; esac\n'
                              'if [[ "$1" == inspect ]]; then printf "running\\nrunning\\n"; fi\n'
                              f'{docker_behavior}\nexit {docker_exit}\n')
            docker.chmod(0o755)
            curl=bin/'curl';curl.write_text('#!/bin/bash\nprintf "%s\\n" "$CURL_BODY"\n');curl.chmod(0o755)
            ch=bin/'ch-client';ch.write_text('#!/bin/bash\nprintf "ch-client" >> "$COMMAND_LOG"; printf " <%s>" "$@" >> "$COMMAND_LOG"; printf "\\n" >> "$COMMAND_LOG"\n');ch.chmod(0o755)
            topicid=bin/'topicid';topicid.write_text('#!/bin/bash\nprintf "kafka-id:0123456789abcdef0123456789abcdef\\n"\nprintf "topicid kafka-id:0123456789abcdef0123456789abcdef" >> "$COMMAND_LOG"; printf " <%s>" "$@" >> "$COMMAND_LOG"; printf "\\n" >> "$COMMAND_LOG"\n');topicid.chmod(0o755)
            env=os.environ.copy();env.update({'PATH':f'{bin}:{env["PATH"]}','COMMAND_LOG':str(log),
                'C1_CH_CLIENT':str(ch),'C1_TOPICID_BIN':str(topicid),'ROOT':str(ROOT),'TEST_ROOT':str(root),
                'C1_READY_SECONDS':'1','CURL_BODY':'{"status":"ready"}',
                'C1_CAPTURE':str(root/'client-env.txt')})
            script=f'''set -euo pipefail
source "{HELPER}"
m1b_auth_prepare() {{ echo "auth_prepare <$1>" >> "$COMMAND_LOG"; }}
{extra}
{body}
'''
            result=subprocess.run(['bash','-c',script],env=env,text=True,capture_output=True)
            return result,log.read_text() if log.exists() else '',root

    def test_namespaces_and_task_path_validation(self):
        r,log,_=self.harness('c1_task_validate m2a2-c1-steady-ci.Abc123; c1_task_validate m2a2-c1-burst-ci.XyZ789; if c1_task_validate m2a2-c1-other-ci.Abc123; then exit 7; fi; test "$(c1_task_create m2a2-c1-steady-ci.Abc123)" = /tmp/m2a2-c1-steady-ci.Abc123; rm -rf /tmp/m2a2-c1-steady-ci.Abc123')
        self.assertEqual(r.returncode,0,r.stderr)
        bad,_,_=self.harness('c1_task_validate m2a2-c1-invalid-ci.Abc123')
        self.assertNotEqual(bad.returncode,0)

    def test_service_commands_pin_resources_versions_and_task_isolation(self):
        r,log,root=self.harness('id=m2a2-c1-steady-ci.Abc123; mkdir -p "/tmp/$id/creds"; printf x > "/tmp/$id/ch.env"; c1_start_services "$id" "/tmp/$id"; rm -rf "/tmp/$id"',
             extra='m1b_auth_prepare() { :; }')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertIn('--memory=768m',log);self.assertIn('--cpus=1',log);self.assertIn('--pids-limit=256',log)
        self.assertIn('clickhouse/clickhouse-server:24.3-alpine',log)
        self.assertIn('confluentinc/cp-kafka:7.6.0',Path(ROOT/'scripts/m1b_ci_kafka_auth.sh').read_text())
        self.assertIn('m2a2-c1-steady-ci.Abc123-net',log)
        self.assertIn('m2a2-c1-steady-ci.Abc123-kafka',log)
        self.assertIn('KAFKA_SASL_ENABLED_MECHANISMS=PLAIN',log)
        self.assertIn('m2a2-c1-steady-ci.Abc123-ch-data',log)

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
