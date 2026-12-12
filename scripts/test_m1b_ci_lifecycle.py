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
        (self.bin / "sudo").write_text("#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$MOCK_SUDO_LOG\"\nexec \"$@\"\n")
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
        self.env = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}", MOCK_DOCKER_LOG=str(self.docker_log), MOCK_SUDO_LOG=str(self.sudo_log))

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
            self.assertEqual((root / "creds/ingestor.password").stat().st_gid, 1000)
            self.assertEqual((root / "creds/ingestor.password").stat().st_uid, os.getuid())
            for file in (root / "creds").iterdir():
                self.assertEqual(file.stat().st_mode & 0o777, 0o640)
            self.assertNotIn("password=", result.stdout)
            sudo_args = self.sudo_log.read_text().splitlines()
            self.assertEqual(sudo_args[:4], ["-n", "chgrp", "--", "1000"])
            self.assertEqual(set(sudo_args[4:]), {str(root / "creds"), *(str(p) for p in (root / "creds").iterdir())})
        finally:
            shutil.rmtree(root)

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


if __name__ == "__main__":
    unittest.main()
