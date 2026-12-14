#!/usr/bin/env python3
"""Host-only regressions for bounded task process groups and port reuse."""
import json
import pathlib
import shlex
import socket
import subprocess
import sys
import tempfile
import time
import unittest

REPO = pathlib.Path(__file__).resolve().parent.parent
RUNNER = REPO / 'scripts/run_bounded.py'


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class ProcessLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m1b-process-test-')
        self.root = pathlib.Path(self.temp.name)
        self.monitors = []

    def tearDown(self):
        incomplete = []
        for proc, status in self.monitors:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            if status.exists():
                lifecycle = json.loads(status.read_text())
                if not lifecycle['group_stopped']:
                    # The status file alone does not prove current PGID
                    # ownership. Never signal an old numeric group ID here.
                    incomplete.append(str(status))
        self.temp.cleanup()
        if incomplete:
            self.fail(f'monitors did not prove group cleanup: {incomplete}')

    def start(self, code):
        status = self.root / f'status-{len(self.monitors)}.json'
        cmd = [sys.executable, str(RUNNER), '--timeout', '8', '--address-gib', '1',
               '--reserve-gib', '2', '--rss-mib', '64', '--status-file', str(status),
               '--', sys.executable, '-c', code]
        proc = subprocess.Popen(cmd, cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.monitors.append((proc, status))
        return proc, status

    def wait_marker(self, marker):
        for _ in range(80):
            if marker.exists():
                return
            time.sleep(.05)
        self.fail(f'task did not create readiness marker: {marker}')

    def wait_active_status(self, proc, status):
        for _ in range(80):
            if status.exists():
                state = json.loads(status.read_text())
                self.assertEqual(state['monitor_pid'], proc.pid)
                self.assertGreater(state['group_id'], 0)
                self.assertIs(state['group_stopped'], False)
                return state
            if proc.poll() is not None:
                self.fail(f'monitor exited before status publication: {proc.returncode}')
            time.sleep(.05)
        self.fail(f'monitor status was not published: {status}')

    def assert_port_reusable(self, port):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', port))

    def listener_code(self, port, marker, exit_code=None):
        listener = f"import socket,time,pathlib;s=socket.socket();s.bind(('127.0.0.1',{port}));s.listen();pathlib.Path({str(marker)!r}).write_text('ready');time.sleep(60)"
        if exit_code is None:
            return listener
        return f"import subprocess,sys,time,pathlib;p=subprocess.Popen([sys.executable,'-c',{listener!r}]);m=pathlib.Path({str(marker)!r});[(time.sleep(.05)) for _ in range(80) if not m.exists()];sys.exit({exit_code})"

    def test_normal_completion_reaps_child_process_group(self):
        port = free_port(); marker = self.root / 'normal-ready'
        proc, status = self.start(self.listener_code(port, marker, 0))
        self.wait_marker(marker)
        out, err = proc.communicate(timeout=12)
        self.assertEqual(proc.returncode, 0, (out, err))
        self.assertTrue(json.loads(status.read_text())['group_stopped'])
        self.assert_port_reusable(port)

    def test_early_failure_reaps_child_process_group(self):
        port = free_port(); marker = self.root / 'failure-ready'
        proc, status = self.start(self.listener_code(port, marker, 7))
        self.wait_marker(marker)
        proc.communicate(timeout=12)
        self.assertEqual(proc.returncode, 7)
        self.assertTrue(json.loads(status.read_text())['group_stopped'])
        self.assert_port_reusable(port)

    def test_signal_interruption_releases_port_immediately(self):
        port = free_port(); marker = self.root / 'signal-ready'
        proc, status = self.start(self.listener_code(port, marker))
        self.wait_marker(marker)
        proc.terminate()
        proc.communicate(timeout=12)
        self.assertEqual(proc.returncode, 143)
        self.assertTrue(json.loads(status.read_text())['group_stopped'])
        self.assert_port_reusable(port)

    def test_status_publication_failure_reaps_child(self):
        # A directory cannot be replaced by the monitor's status file. This
        # exercises failure immediately after Popen, inside the cleanup block.
        status = self.root / 'invalid-status.json'
        status.mkdir()
        marker = f'm1b-status-failure-{time.monotonic_ns()}'
        code = f'import time; time.sleep(60)  # {marker}'
        cmd = [sys.executable, str(RUNNER), '--timeout', '8', '--address-gib', '1',
               '--reserve-gib', '2', '--rss-mib', '64', '--status-file', str(status),
               '--', sys.executable, '-c', code]
        result = subprocess.run(cmd, cwd=REPO, capture_output=True, text=True, timeout=12)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Is a directory', result.stderr)
        processes = subprocess.run(['ps', '-eo', 'args='], capture_output=True, text=True, check=True)
        self.assertFalse(any(marker in line and 'time.sleep(60)' in line
                             for line in processes.stdout.splitlines()), processes.stdout)

    def test_status_is_complete_during_shutdown(self):
        port = free_port(); marker = self.root / 'atomic-ready'
        proc, status = self.start(self.listener_code(port, marker))
        self.wait_marker(marker)
        self.wait_active_status(proc, status)
        proc.terminate()
        while proc.poll() is None:
            state = json.loads(status.read_text())
            self.assertEqual(state['monitor_pid'], proc.pid)
            time.sleep(.01)
        proc.communicate(timeout=12)
        self.assertTrue(json.loads(status.read_text())['group_stopped'])

    def test_registered_runner_shutdown_and_readiness(self):
        port = free_port(); marker = self.root / 'registered-ready'; status = self.root / 'registered-status.json'
        code = self.listener_code(port, marker)
        command = f'''source scripts/m1b_ci_processes.sh
python3 scripts/run_bounded.py --timeout 8 --address-gib 1 --reserve-gib 2 --rss-mib 64 --status-file {status} -- python3 -c {__import__('shlex').quote(code)} > {self.root / 'runner.log'} 2>&1 &
pid=$!
m1b_register_runner "$pid" "{status}"
m1b_wait_runner_file "$pid" "{marker}" listener
m1b_stop_runner "$pid"
m1b_cleanup_processes
'''
        result = subprocess.run(['bash', '-e', '-c', command], cwd=REPO, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(status.read_text())['group_stopped'])
        self.assert_port_reusable(port)

    def test_marker_precedes_delayed_atomic_status_publication(self):
        port = free_port(); marker = self.root/'delayed-ready'
        status = self.root/'delayed-status.json'; log = self.root/'delayed.log'
        hook = self.root/'hook'; hook.mkdir()
        ordering = self.root/'marker-before-status'
        (hook/'sitecustomize.py').write_text(
            'import os,pathlib,time\n'
            '_replace=os.replace\n'
            'def replace(src,dst):\n'
            f'    if str(dst)=={str(status)!r}:\n'
            f'        marker=pathlib.Path({str(marker)!r})\n'
            '        for _ in range(100):\n'
            '            if marker.exists(): break\n'
            '            time.sleep(.01)\n'
            '        assert marker.exists()\n'
            f'        pathlib.Path({str(ordering)!r}).write_text("marker visible; status absent")\n'
            '        time.sleep(.4)\n'
            '    return _replace(src,dst)\n'
            'os.replace=replace\n')
        code = self.listener_code(port, marker)
        command = f'''set -euo pipefail
source scripts/m1b_ci_processes.sh
PYTHONPATH={shlex.quote(str(hook))} python3 scripts/run_bounded.py --timeout 8 --address-gib 1 --reserve-gib 2 --rss-mib 64 --status-file {shlex.quote(str(status))} -- python3 -c {shlex.quote(code)} > {shlex.quote(str(log))} 2>&1 &
pid=$!
m1b_register_runner "$pid" {shlex.quote(str(status))}
m1b_wait_runner_file "$pid" {shlex.quote(str(marker))} delayed {shlex.quote(str(log))}
m1b_stop_runner "$pid"
m1b_cleanup_processes
'''
        result = subprocess.run(['bash','-c',command], cwd=REPO, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr+'\n'+log.read_text())
        self.assertTrue(ordering.exists(), 'controlled ordering was not exercised')
        self.assertTrue(json.loads(status.read_text())['group_stopped'])
        self.assert_port_reusable(port)

    def test_missing_malformed_and_wrong_pid_status_fail_closed(self):
        port = free_port(); marker = self.root/'invalid-ready'
        status = self.root/'invalid-lifecycle.json'; log = self.root/'invalid.log'
        code = self.listener_code(port, marker)
        command = f'''set -euo pipefail
source scripts/m1b_ci_processes.sh
python3 scripts/run_bounded.py --timeout 8 --address-gib 1 --reserve-gib 2 --rss-mib 64 --status-file {shlex.quote(str(status))} -- python3 -c {shlex.quote(code)} > {shlex.quote(str(log))} 2>&1 &
pid=$!
m1b_register_runner "$pid" {shlex.quote(str(status))}
m1b_wait_runner_file "$pid" {shlex.quote(str(marker))} listener {shlex.quote(str(log))}
rm {shlex.quote(str(status))}
M1B_READY_ATTEMPTS=3
if m1b_wait_runner_file "$pid" {shlex.quote(str(marker))} missing {shlex.quote(str(log))}; then exit 41; fi
printf 'not-json' > {shlex.quote(str(status))}
if m1b_wait_runner_file "$pid" {shlex.quote(str(marker))} malformed {shlex.quote(str(log))}; then exit 42; fi
printf '{{"monitor_pid":999999,"group_id":123,"group_stopped":false}}' > {shlex.quote(str(status))}
if m1b_wait_runner_file "$pid" {shlex.quote(str(marker))} mismatch {shlex.quote(str(log))}; then exit 43; fi
m1b_stop_runner "$pid"
m1b_cleanup_processes
'''
        result = subprocess.run(['bash','-c',command], cwd=REPO, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr+'\n'+log.read_text())
        self.assertIn('monitor status not yet published', result.stderr)
        self.assertIn('malformed monitor status', result.stderr)
        self.assertIn('monitor PID mismatch', result.stderr)
        self.assertTrue(json.loads(status.read_text())['group_stopped'])
        self.assert_port_reusable(port)

    def test_failed_group_verification_blocks_fixture_cleanup(self):
        status = self.root / 'incomplete.json'
        status.write_text(json.dumps({'monitor_pid': 999999, 'group_id': 999999, 'group_stopped': False}))
        command = f'''source scripts/m1b_ci_processes.sh
M1B_RUNNER_START[999999]=1
M1B_RUNNER_STATUS[999999]={status}
M1B_RUNNERS+=(999999)
m1b_cleanup_processes
'''
        result = subprocess.run(['bash', '-c', command], cwd=REPO, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('task process cleanup incomplete', result.stderr)

    def test_proxy_bind_failure_is_reported_before_downstream_wait(self):
        port = free_port()
        with socket.socket() as occupied:
            occupied.bind(('127.0.0.1', port))
            occupied.listen()
            status = self.root / 'failed-bind.json'
            ready = self.root / 'must-not-exist.ready'
            code = f"import socket;s=socket.socket();s.bind(('127.0.0.1',{port}));s.listen()"
            command = f'''source scripts/m1b_ci_processes.sh
python3 scripts/run_bounded.py --timeout 5 --address-gib 1 --reserve-gib 2 --rss-mib 64 --status-file {status} -- python3 -c {__import__('shlex').quote(code)} > {self.root / 'bind.log'} 2>&1 &
pid=$!
m1b_register_runner "$pid" "{status}"
m1b_wait_runner_file "$pid" "{ready}" proxy
'''
            result = subprocess.run(['bash', '-c', command], cwd=REPO, capture_output=True, text=True, timeout=12)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('proxy exited before readiness', result.stderr)

    def test_generation_background_monitors_identity_restart_and_port_reuse(self):
        port = free_port()
        root = self.root/'m1b-generation-ci.ABC123'
        (root/'creds').mkdir(parents=True)
        for principal in ('ingestor', 'processor'):
            (root/'creds'/f'{principal}.password').write_text('test-only')
        env_file = self.root/'child-environments.jsonl'
        status_files = [self.root/f'{principal}-status.json' for principal in ('ingestor','processor')]
        commands = []
        for principal, status in zip(('ingestor','processor'), status_files):
            marker = self.root/f'{principal}-ready'
            code = ("import json,os,pathlib,socket,time;"
                    f"s=socket.socket();s.bind(('127.0.0.1',{port}));s.listen();"
                    f"pathlib.Path({str(env_file)!r}).open('a').write(json.dumps({{'role':os.environ['KAFKA_SASL_USERNAME'],'password_file':os.environ['KAFKA_SASL_PASSWORD_FILE']}})+'\\n');"
                    f"pathlib.Path({str(marker)!r}).write_text('ready');time.sleep(60)")
            commands.append(f'''m1b_generation_start {shlex.quote(str(root))} {principal} {shlex.quote(str(self.root/f'{principal}.log'))} {shlex.quote(str(status))} python3 scripts/run_bounded.py --timeout 8 --address-gib 1 --reserve-gib 2 --rss-mib 64 --status-file {shlex.quote(str(status))} -- python3 -c {shlex.quote(code)}
pid=$M1B_GENERATION_PID
m1b_wait_runner_file "$pid" {shlex.quote(str(marker))} {principal} {shlex.quote(str(self.root/f'{principal}.log'))}
python3 - "$pid" {shlex.quote(str(status))} <<'PY'
import json,sys
assert json.load(open(sys.argv[2]))['monitor_pid']==int(sys.argv[1])
PY
test "$KAFKA_SASL_USERNAME" = sentinel
m1b_stop_runner "$pid"
''')
        command = f'''set -euo pipefail
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_generation_principal.sh
source scripts/m1b_ci_processes.sh
export KAFKA_SASL_USERNAME=sentinel KAFKA_SASL_PASSWORD_FILE=sentinel
sleep 30 & unrelated=$!
trap 'm1b_cleanup_processes || true; kill "$unrelated" 2>/dev/null || true; wait "$unrelated" 2>/dev/null || true' EXIT
{commands[0]}
kill -0 "$unrelated"
{commands[1]}
kill -0 "$unrelated"
'''
        result = subprocess.run(['bash','-c',command], cwd=REPO, capture_output=True, text=True, timeout=25)
        logs = '\n'.join(p.read_text() for p in self.root.glob('*.log'))
        self.assertEqual(result.returncode, 0, result.stderr + '\n' + logs)
        for status in status_files:
            self.assertTrue(json.loads(status.read_text())['group_stopped'])
        environments = [json.loads(line) for line in env_file.read_text().splitlines()]
        self.assertEqual([row['role'] for row in environments], ['ingestor','processor'])
        self.assertEqual([row['password_file'] for row in environments],
                         [str(root/'creds'/f'{principal}.password') for principal in ('ingestor','processor')])
        self.assert_port_reusable(port)
        self.assertEqual(json.loads((self.root/'host-process-cleanup.json').read_text()),
                         {'registered_count':2,'verified':True})

    def test_generation_background_early_exit_and_setup_failures(self):
        root = self.root/'m1b-generation-ci.ABC123'
        (root/'creds').mkdir(parents=True)
        (root/'creds/processor.password').write_text('test-only')
        status = self.root/'early-status.json'
        command = f'''set -euo pipefail
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_generation_principal.sh
source scripts/m1b_ci_processes.sh
if m1b_generation_start {shlex.quote(str(root))} ingestor {shlex.quote(str(self.root/'missing.log'))} {shlex.quote(str(self.root/'missing-status.json'))} true; then exit 40; fi
m1b_generation_start {shlex.quote(str(root))} processor {shlex.quote(str(self.root/'early.log'))} {shlex.quote(str(status))} python3 scripts/run_bounded.py --timeout 8 --address-gib 1 --reserve-gib 2 --rss-mib 64 --status-file {shlex.quote(str(status))} -- python3 -c 'import sys; sys.exit(7)'
pid=$M1B_GENERATION_PID
set +e
wait "$pid"
rc=$?
set -e
test "$rc" = 7
m1b_stop_runner "$pid"
m1b_cleanup_processes
'''
        result = subprocess.run(['bash','-c',command], cwd=REPO, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(status.read_text())['group_stopped'], True)
        self.assertFalse((self.root/'missing.log').exists())

    def test_generation_monitor_start_failure_is_not_verified_cleanup(self):
        root = self.root/'m1b-generation-ci.ABC123'
        (root/'creds').mkdir(parents=True)
        (root/'creds/processor.password').write_text('test-only')
        status = self.root/'missing-monitor-status.json'
        command = f'''set -euo pipefail
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_generation_principal.sh
source scripts/m1b_ci_processes.sh
m1b_generation_start {shlex.quote(str(root))} processor {shlex.quote(str(self.root/'missing-monitor.log'))} {shlex.quote(str(status))} /definitely/not/a/monitor
pid=$M1B_GENERATION_PID
set +e
wait "$pid"
monitor_rc=$?
m1b_cleanup_processes
cleanup_rc=$?
set -e
test "$monitor_rc" -ne 0 && test "$cleanup_rc" -ne 0
'''
        result = subprocess.run(['bash','-c',command], cwd=REPO, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(status.exists())
        self.assertEqual(json.loads((self.root/'host-process-cleanup.json').read_text()),
                         {'registered_count':1,'verified':False})

    def test_host_cleanup_gate_blocks_next_fixture_on_unverified_process(self):
        task = self.root/'generation'
        task.mkdir()
        (task/'task-id.txt').write_text('m1b-generation-ci.ABC123\n')
        status = task/'processor-status.json'
        status.write_text(json.dumps({'monitor_pid':12345,'group_stopped':False})+'\n')
        (task/'host-process-registered.tsv').write_text(f'12345\t{status}\n')
        (task/'host-process-cleanup.json').write_text('{"registered_count":1,"verified":false}\n')
        sentinel = self.root/'next-fixture-started'
        command = f'''python3 scripts/m1b_ci_host_cleanup_gate.py {shlex.quote(str(task))} failure success && touch {shlex.quote(str(sentinel))}'''
        result = subprocess.run(['bash','-c',command], cwd=REPO, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(sentinel.exists())
        self.assertEqual(json.loads((task/'host-cleanup-gate.json').read_text())['classification'], 'cleanup_unverified')
        status.write_text(json.dumps({'monitor_pid':12345,'group_stopped':True})+'\n')
        (task/'host-process-cleanup.json').write_text('{"registered_count":1,"verified":true}\n')
        result = subprocess.run(['bash','-c',command], cwd=REPO, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(sentinel.exists())
        self.assertEqual(json.loads((task/'host-cleanup-gate.json').read_text())['classification'],
                         'scenario_failure_cleanup_verified')
        skipped = self.root/'skipped'
        result = subprocess.run(['python3','scripts/m1b_ci_host_cleanup_gate.py',str(skipped),'skipped','skipped'],
                                cwd=REPO, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        workflow = (REPO/'.github/workflows/m1b-distributed-manual.yml').read_text()
        self.assertLess(workflow.index('id: generation'),
                        workflow.index('Verify generation host-process cleanup before compatibility'))
        self.assertLess(workflow.index('Verify generation host-process cleanup before compatibility'),
                        workflow.index('id: compatibility'))


if __name__ == '__main__':
    unittest.main()
