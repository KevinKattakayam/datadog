"""Synthetic lifecycle evidence tests for the C1 process cleanup verifier."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import sys

sys.path.insert(0, str(Path(__file__).parent))
from m2a2_c1_process_cleanup import verify_task_process_cleanup

TASK = "m2a2-c1-steady-ci.Abc123"
ROLES = ("ingestor", "processor", "sampler")


def _proc_stat(pid, *, state="S", pgid=700001, start="55"):
    # /proc/PID/stat fields following comm: state, ppid, pgrp, ... starttime.
    fields = [state, "1", str(pgid)] + ["0"] * 16 + [str(start)]
    return f"{pid} (synthetic) {' '.join(fields)}\n"


class C1ProcessCleanupVerifierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="c1-process-cleanup-test-")
        self.base = Path(self.temp.name)
        self.task_root = self.base / "task"
        self.evidence = self.base / "evidence"
        self.proc = self.base / "proc"
        self.task_root.mkdir()
        self.evidence.mkdir()
        self.proc.mkdir()
        self._populate()

    def tearDown(self):
        self.temp.cleanup()

    def _write(self, path, value):
        path.write_text(json.dumps(value, sort_keys=True) + "\n")

    def _populate(self):
        registrations = []
        for index, role in enumerate(ROLES):
            pid, group = 900001 + index, 910001 + index
            status_path = f"/tmp/{TASK}/{role}-runner-status.json"
            self._write(self.task_root / f"{role}-launch.json", {"task_id": TASK, "role": role})
            self._write(self.task_root / f"{role}-identity.json", {
                "task_id": TASK, "role": role, "monitor_pid": pid,
                "monitor_start_ticks": str(50 + index), "status_file": status_path})
            self._write(self.task_root / f"{role}-runner-status.json", {
                "monitor_pid": pid, "group_id": group, "group_stopped": True})
            registrations.append(f"{pid}\t{status_path}\n")
        (self.task_root / "host-process-registered.tsv").write_text("".join(registrations))

    def verify(self):
        return verify_task_process_cleanup(self.task_root, self.evidence, TASK,
                                           proc_root=self.proc)

    def test_already_stopped_during_drain_and_sampler_separate_helper_are_verified(self):
        result = self.verify()
        self.assertTrue(result["verified"], result["reasons"])
        self.assertEqual(3, result["registered_count"])
        self.assertEqual({"already_stopped_verified"},
                         {row["disposition"] for row in result["processes"]})
        self.assertEqual(3, len((self.evidence / "host-process-registered.tsv").read_text().splitlines()))
        for role in ROLES:
            self.assertTrue((self.evidence / f"{role}-identity.json").is_file())
            self.assertTrue((self.evidence / f"{role}-runner-status.json").is_file())

    def test_repeated_cleanup_verification_is_idempotent(self):
        first = self.verify()
        second = self.verify()
        self.assertEqual(first, second)
        self.assertTrue(second["verified"])

    def test_missing_registration_fails(self):
        path = self.task_root / "host-process-registered.tsv"
        path.write_text("".join(path.read_text().splitlines(keepends=True)[1:]))
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("absent from registration" in reason for reason in result["reasons"]))

    def test_missing_runner_status_fails(self):
        (self.task_root / "processor-runner-status.json").unlink()
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("processor" in reason for reason in result["reasons"]))

    def test_missing_launch_registration_fails(self):
        (self.task_root / "sampler-launch.json").unlink()
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("sampler" in reason for reason in result["reasons"]))

    def test_changed_pid_or_start_time_identity_fails_closed(self):
        identity_path = self.task_root / "ingestor-identity.json"
        identity = json.loads(identity_path.read_text())
        identity["monitor_pid"] += 200
        self._write(identity_path, identity)
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("registration evidence" in reason for reason in result["reasons"]))

        self._populate()
        pid = 900001
        (self.proc / str(pid)).mkdir()
        (self.proc / str(pid) / "stat").write_text(_proc_stat(pid, start="999"))
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("start-time differs" in reason for reason in result["reasons"]))

    def test_unrelated_proc_churn_and_malformed_rows_do_not_block_absent_group_proof(self):
        # The kernel's ESRCH result is scoped to the registered PGID. An
        # unrelated malformed proc row is outside that proof.
        (self.proc / "920001").mkdir()
        (self.proc / "920001" / "stat").write_text("malformed transient row\n")
        result = self.verify()
        self.assertTrue(result["verified"], result["reasons"])
        self.assertTrue(all(row["active_group_members"] == [] for row in result["processes"]))

    def test_unrelated_process_disappearing_during_probe_does_not_block_cleanup(self):
        unrelated = self.proc / "920001"
        unrelated.mkdir()
        (unrelated / "stat").write_text(_proc_stat(920001, pgid=920001, start="100"))

        def process_exits(_group_id, _signal):
            if unrelated.exists():
                (unrelated / "stat").unlink()
                unrelated.rmdir()
            raise ProcessLookupError

        with patch("m2a2_c1_process_cleanup.os.killpg", side_effect=process_exits):
            result = self.verify()
        self.assertTrue(result["verified"], result["reasons"])

    def test_live_registered_group_member_fails(self):
        group = 910002
        (self.proc / "920001").mkdir()
        (self.proc / "920001" / "stat").write_text(
            _proc_stat(920001, pgid=group, start="100"))
        with patch("m2a2_c1_process_cleanup.os.killpg", return_value=None):
            result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("still has live members" in reason for reason in result["reasons"]))
        self.assertIn(920001, next(row for row in result["processes"]
                                  if row["role"] == "processor")["active_group_members"])

    def test_group_id_reuse_or_unattributable_presence_fails_closed(self):
        # killpg success proves only that this numeric group exists. It cannot
        # distinguish a task descendant from a newly reused PGID.
        with patch("m2a2_c1_process_cleanup.os.killpg", return_value=None):
            result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("PGID reuse is ambiguous" in reason for reason in result["reasons"]))

    def test_existing_group_with_unreadable_proc_membership_fails_ambiguous(self):
        (self.proc / "920001").mkdir()
        (self.proc / "920001" / "stat").write_text("unreadable or malformed\n")
        with patch("m2a2_c1_process_cleanup.os.killpg", return_value=None):
            result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("membership is ambiguous" in reason for reason in result["reasons"]))

    def test_permission_failure_while_probing_group_is_ambiguous(self):
        with patch("m2a2_c1_process_cleanup.os.killpg", side_effect=PermissionError()):
            result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("permission denied" in reason for reason in result["reasons"]))

    def test_unreaped_monitor_zombie_is_not_complete_cleanup(self):
        pid = 900001
        (self.proc / str(pid)).mkdir()
        (self.proc / str(pid) / "stat").write_text(_proc_stat(pid, state="Z", start="50"))
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("unreaped zombie" in reason for reason in result["reasons"]))

    def test_unstopped_or_contradictory_group_evidence_fails(self):
        status_path = self.task_root / "processor-runner-status.json"
        status = json.loads(status_path.read_text())
        status["group_stopped"] = False
        self._write(status_path, status)
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("did not confirm" in reason for reason in result["reasons"]))

        self._populate()
        group = 910002
        (self.proc / "920001").mkdir()
        (self.proc / "920001" / "stat").write_text(_proc_stat(920001, pgid=group, start="100"))
        with patch("m2a2_c1_process_cleanup.os.killpg", return_value=None):
            result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("live members" in reason for reason in result["reasons"]))

    def test_missing_malformed_and_contradictory_receipts_fail_closed(self):
        (self.task_root / "sampler-identity.json").unlink()
        result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("sampler" in reason for reason in result["reasons"]))
        receipt = json.loads((self.evidence / "host-process-cleanup.json").read_text())
        self.assertIs(receipt["verified"], False)

        (self.task_root / "host-process-registered.tsv").write_text("malformed\n")
        result = self.verify()
        self.assertFalse(result["verified"])

    def test_evidence_retention_failure_prevents_verified_receipt(self):
        original = __import__("m2a2_c1_process_cleanup")
        real_atomic = original._atomic_json

        def fail_cleanup_receipt(path, value):
            if path == self.evidence / "host-process-cleanup.json":
                raise OSError("synthetic retention failure")
            return real_atomic(path, value)

        with patch("m2a2_c1_process_cleanup._atomic_json", side_effect=fail_cleanup_receipt):
            result = self.verify()
        self.assertFalse(result["verified"])
        self.assertTrue(any("receipt retention failed" in reason for reason in result["reasons"]))


if __name__ == "__main__":
    unittest.main()
