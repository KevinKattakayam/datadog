#!/usr/bin/env python3
"""Small host-only regressions for task credentials and Docker lifecycle."""
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest


REPO = pathlib.Path(__file__).resolve().parent.parent


class FixtureLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = pathlib.Path(tempfile.mkdtemp(prefix="m1b-test-"))
        self.bin = self.temp / "bin"
        self.bin.mkdir()
        self.docker_log = self.temp / "docker-calls"
        self.sudo_log = self.temp / "sudo-calls"
        self.chgrp_log = self.temp / "chgrp-calls"
        (self.bin / "chgrp").write_text("""#!/bin/sh
[ "$1" = -- ] && [ "$2" = 1000 ] || exit 2
[ "${MOCK_CHGRP_OK:-0}" = 1 ] || exit 1
printf '%s\\n' "$@" > "$MOCK_CHGRP_LOG"
""")
        (self.bin / "sudo").write_text("""#!/bin/sh
printf '%s\\n' "$@" > "$MOCK_SUDO_LOG"
[ "$1" = -n ] && [ "$2" = chgrp ] && [ "$3" = -- ] && [ "$4" = 1000 ] || exit 2
[ "${MOCK_SUDO_FAIL:-0}" = 0 ]
""")
        (self.bin / "stat").write_text("""#!/bin/sh
if [ "$1" = -c ] && [ "$2" = %u:%g ]; then
  uid=$(/usr/bin/stat -c %u "$3") || exit 1
  if grep -Fxq -- "$3" "$MOCK_SUDO_LOG" "$MOCK_CHGRP_LOG" 2>/dev/null; then
    printf '%s:1000\\n' "$uid"
  else
    printf '%s:999\\n' "$uid"
  fi
else
  exec /usr/bin/stat "$@"
fi
""")
        (self.bin / "docker").write_text("""#!/bin/sh
printf '%s\\n' "$*" >> "$MOCK_DOCKER_LOG"
case "$1 $2" in
  'ps -aq') [ "${MOCK_PS_FAIL:-0}" = 1 ] && exit 4; [ "${MOCK_CONTAINER:-0}" = 1 ] && echo task-container; exit 0;;
  'volume inspect'|'network inspect') exit 1;;
  'inspect '*)
    case "$*" in *--format*) echo 'task running 0 false memory=0 pids=256';; *) echo "${MOCK_STATUS:-running}";; esac
    exit 0;;
  'logs '*) echo retained-startup-diagnostic; exit 0;;
  'rm -f') [ "${MOCK_RM_FAIL:-0}" = 1 ] && exit 4; exit 0;;
  'exec '*) exit 1;;
esac
exit 1
""")
        for item in self.bin.iterdir():
            item.chmod(0o755)
        self.env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}", MOCK_DOCKER_LOG=str(self.docker_log),
                        MOCK_SUDO_LOG=str(self.sudo_log), MOCK_CHGRP_LOG=str(self.chgrp_log))

    def tearDown(self):
        shutil.rmtree(self.temp)

    def call(self, command, **env):
        return subprocess.run(command, cwd=REPO, env={**self.env, **env}, text=True, capture_output=True)

    def test_credentials_are_private_and_client_uses_generated_path(self):
        root = pathlib.Path(subprocess.check_output(["mktemp", "-d", "/tmp/m1b-auth-ci.XXXXXX"], text=True).strip())
        try:
            result = self.call(["bash", "-c", 'source scripts/m1b_ci_kafka_auth.sh; m1b_auth_prepare "$1"; m1b_auth_client "$1" ingestor; test -r "$KAFKA_SASL_PASSWORD_FILE"; printf "%s" "$KAFKA_SASL_PASSWORD_FILE"', "bash", str(root)])
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, str(root / "creds/ingestor.password"))
            self.assertEqual((root / "creds").stat().st_mode & 0o777, 0o750)
            self.assertEqual((root / "creds/ingestor.password").stat().st_mode & 0o777, 0o640)
            self.assertEqual((root / "creds/ingestor.password").stat().st_uid, os.getuid())
            for file in (root / "creds").iterdir():
                self.assertEqual(file.stat().st_mode & 0o777, 0o640)
            self.assertNotIn("password=", result.stdout)
            sudo_args = self.sudo_log.read_text().splitlines()
            self.assertEqual(sudo_args[:4], ["-n", "chgrp", "--", "1000"])
            self.assertEqual(set(sudo_args[4:]), {str(root / "creds"), *(str(p) for p in (root / "creds").iterdir())})
        finally:
            shutil.rmtree(root)

    def test_failed_group_assignment_rejects_credentials(self):
        root = pathlib.Path(subprocess.check_output(["mktemp", "-d", "/tmp/m1b-auth-ci.XXXXXX"], text=True).strip())
        try:
            result = self.call(["bash", "-c", 'source scripts/m1b_ci_kafka_auth.sh; m1b_auth_prepare "$1"', "bash", str(root)], MOCK_SUDO_FAIL="1")
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(self.sudo_log.exists())
            self.assertEqual((root / "creds").stat().st_mode & 0o777, 0o700)
        finally:
            shutil.rmtree(root)

    def test_owner_group_assignment_needs_no_sudo(self):
        root = pathlib.Path(subprocess.check_output(["mktemp", "-d", "/tmp/m1b-auth-ci.XXXXXX"], text=True).strip())
        self.addCleanup(shutil.rmtree, root)
        result = self.call(["bash", "-c", 'source scripts/m1b_ci_kafka_auth.sh; m1b_auth_prepare "$1"',
                            "bash", str(root)], MOCK_CHGRP_OK="1", MOCK_SUDO_FAIL="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.sudo_log.exists())
        self.assertTrue(self.chgrp_log.exists())
        self.assertEqual((root / "creds").stat().st_mode & 0o777, 0o750)

    def test_invalid_credential_root_is_rejected(self):
        root = self.temp / "unrelated"
        root.mkdir()
        result = self.call(["bash", "-c", 'source scripts/m1b_ci_kafka_auth.sh; m1b_auth_prepare "$1"', "bash", str(root)])
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((root / "creds").exists())

    def test_partial_initialization_and_repeated_cleanup(self):
        task = "m1b-auth-ci.ABC123"
        directory = pathlib.Path("/tmp") / task
        directory.mkdir()
        evidence = self.temp / "evidence"
        try:
            command = ["bash", "scripts/m1b_ci_cleanup.sh", task, str(evidence)]
            self.assertEqual(self.call(command).returncode, 0)
            self.assertFalse(directory.exists())
            self.assertEqual(self.call(command).returncode, 0)
            self.assertFalse(list(evidence.glob("*-final.log")))
        finally:
            if directory.exists():
                directory.rmdir()

    def test_readiness_failure_keeps_diagnostic(self):
        evidence = self.temp / "readiness.txt"
        result = self.call(["bash", "-c", 'source scripts/m1b_ci_kafka_auth.sh; m1b_wait_ready k c "$1"', "bash", str(evidence)], MOCK_STATUS="exited")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("service exited before readiness", evidence.read_text())
        self.assertIn("retained-startup-diagnostic", evidence.read_text())

    def test_cleanup_failure_propagates_and_diagnostics_survive_repeat(self):
        task = "m1b-auth-ci.ABC123"
        evidence = self.temp / "evidence"
        command = ["bash", "scripts/m1b_ci_cleanup.sh", task, str(evidence)]
        first = self.call(command, MOCK_CONTAINER="1", MOCK_RM_FAIL="1")
        self.assertNotEqual(first.returncode, 0)
        log = evidence / f"{task}-kafka-final.log"
        self.assertIn("retained-startup-diagnostic", log.read_text())
        second = self.call(command, MOCK_CONTAINER="0")
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertIn("retained-startup-diagnostic", log.read_text())

    def test_invalid_cleanup_id_never_calls_docker(self):
        result = self.call(["bash", "scripts/m1b_ci_cleanup.sh", "devsync-db-1", str(self.temp / "evidence")])
        self.assertEqual(result.returncode, 2)
        self.assertFalse(self.docker_log.exists())

    def test_cleanup_fails_when_container_inventory_is_unavailable(self):
        result = self.call(["bash", "scripts/m1b_ci_cleanup.sh", "m1b-auth-ci.ABC123", str(self.temp / "evidence")], MOCK_PS_FAIL="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("cannot list task containers", result.stderr)

    def test_writer_fixture_registers_cleanup_before_admission_and_credentials(self):
        fixture = (REPO / "scripts/m1b_ci_writer_auth.sh").read_text()
        self.assertLess(fixture.index("trap cleanup EXIT"), fixture.index("resource_preflight.py"))
        self.assertLess(fixture.index("trap cleanup EXIT"), fixture.index('m1b_auth_prepare "$task_dir"'))

    def run_smoke_access(self, **settings):
        (self.bin / "docker").write_text("""#!/usr/bin/env python3
import os, sys
a = sys.argv[1:]
if a[:2] == ['exec', 'kafka']:
    if 'credential_uid=' in ' '.join(a):
        print('exec_uid=1000 exec_gid=1000')
        print('credential_uid=1000 credential_gid=1000 credential_mode=640')
        print('data_uid=1000 data_gid=1000 data_mode=750')
    if os.environ.get('MOCK_KAFKA_ACCESS_NO') and 'test -r /task/creds/kafka_server_jaas.conf' in ' '.join(a):
        sys.exit(1)
    sys.exit(0)
if a[:2] == ['exec', '--user']:
    sys.exit(1 if os.environ.get('MOCK_STORAGE_NO') else 0)
if a[:3] == ['exec', 'ch', 'sh']:
    print('exec_uid=0 exec_gid=0')
    print('data_uid=101 data_gid=101 data_mode=750')
    uid = '0' if os.environ.get('MOCK_ROOT_SERVER') else '101'
    print(f'server_pid=42 uid={uid} gid=101 comm=clickhouse-serv')
    sys.exit(0)
if a[:3] == ['exec', 'ch', 'clickhouse-client']:
    if os.environ.get('MOCK_AUTH_FAIL') and 'CREATE TABLE' in ' '.join(a):
        sys.exit(1)
    if 'SELECT id' in ' '.join(a):
        print('1')
    sys.exit(0)
sys.exit(2)
""")
        (self.bin / "docker").chmod(0o755)
        evidence = self.temp / "access"
        result = self.call(["bash", "scripts/m1b_ci_smoke_access.sh", "kafka", "ch", str(evidence)], **settings)
        return result, evidence

    def test_root_exec_shell_with_nonroot_clickhouse_server_passes(self):
        result, evidence = self.run_smoke_access()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("exec_uid=0", (evidence / "clickhouse-access.txt").read_text())
        self.assertIn("server_pid=42 uid=101", (evidence / "clickhouse-access.txt").read_text())
        self.assertIn("clickhouse_authenticated_read=PASS", (evidence / "access-assertions.txt").read_text())

    def test_root_clickhouse_server_is_rejected(self):
        result, evidence = self.run_smoke_access(MOCK_ROOT_SERVER="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("clickhouse_server_nonroot=FAIL", (evidence / "access-assertions.txt").read_text())

    def test_inaccessible_clickhouse_storage_is_rejected(self):
        result, evidence = self.run_smoke_access(MOCK_STORAGE_NO="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("clickhouse_service_storage_write=FAIL", (evidence / "access-assertions.txt").read_text())

    def test_failed_clickhouse_authentication_is_rejected(self):
        result, evidence = self.run_smoke_access(MOCK_AUTH_FAIL="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("clickhouse_authenticated_create=FAIL", (evidence / "access-assertions.txt").read_text())

    def test_kafka_credential_access_failure_is_named(self):
        result, evidence = self.run_smoke_access(MOCK_KAFKA_ACCESS_NO="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("kafka_jaas_read=FAIL exit=1", (evidence / "access-assertions.txt").read_text())


if __name__ == "__main__":
    unittest.main()
