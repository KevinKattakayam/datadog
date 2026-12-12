#!/usr/bin/env python3
"""Host-only regressions for bounded task process groups and port reuse."""
import json
import pathlib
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
        self.assertFalse(json.loads(status.read_text())['group_stopped'])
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


if __name__ == '__main__':
    unittest.main()
