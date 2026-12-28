import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import m2a2_diagnostic_process_evidence as process
import m2a2_startup_diagnostic as diagnostic


class ProcessEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        base = Path(self.temp.name)
        self.tasks, self.proc = base / 'tasks', base / 'proc'
        self.tasks.mkdir(); self.proc.mkdir()
        self.task = 'm2a2-core-c2a-ci.Ab12Cd'
        self.root = self.tasks / self.task
        self.root.mkdir(mode=0o700)
        self.revision = 'a' * 40
        self.binary = base / 'ingestor'
        self.binary.write_bytes(b'expected executable')
        self.binary_hash = hashlib.sha256(self.binary.read_bytes()).hexdigest()
        config = {'bootstrap': 'localhost:29096', 'topic': '{task}.raw',
                  'generation_file': 'topic-generation.txt', 'auth_file': 'api-keys',
                  'port': 18080, 'drain_delay_seconds': 1}
        self.config_hash = hashlib.sha256((json.dumps(config, sort_keys=True,
            separators=(',', ':')) + '\n').encode()).hexdigest()
        self.args = (self.task, self.revision, self.binary_hash, self.config_hash)
        (self.root / 'task-id.txt').write_text(self.task + '\n')
        (self.root / 'topic-generation.txt').write_text('kafka-id:' + 'b' * 32 + '\n')
        self.log = self.root / 'ingestor.log'
        self.log.write_text('startup\n')
        self.write_json('ingestor-identity.json', {'task_id': self.task, 'role': 'ingestor',
            'monitor_pid': 123, 'monitor_start_ticks': '100',
            'status_file': str(self.root / 'ingestor-runner-status.json')})
        self.write_json('ingestor-runner-status.json', {'monitor_pid': 123, 'group_id': 456,
                                                       'group_stopped': False})
        self.write_json('ingestor-launch.json', {'task_id': self.task, 'role': 'ingestor',
                                                 'binary': str(self.binary), 'binary_sha256': self.binary_hash})
        monitor = self.proc / '123'; child = self.proc / '456'
        monitor.mkdir(); child.mkdir()
        self.stat_file(123, 1, 123, 100)
        self.stat_file(456, 123, 456, 200)
        (monitor / 'cmdline').write_bytes(b'python3\0scripts/run_bounded.py\0--status-file\0' +
                                          str(self.root / 'ingestor-runner-status.json').encode() + b'\0')
        (child / 'exe').symlink_to(self.binary)
        env = {'KAFKA_BOOTSTRAP_SERVERS': 'localhost:29096', 'KAFKA_TOPIC_RAW': self.task + '.raw',
               'KAFKA_TOPIC_GENERATION': 'kafka-id:' + 'b' * 32, 'API_KEYS_PATH': str(self.root / 'api-keys'),
               'INGESTOR_PORT': '18080', 'INGESTOR_DRAIN_DELAY_SECONDS': '1'}
        (child / 'environ').write_bytes(b''.join((k + '=' + v).encode() + b'\0' for k, v in env.items()))
        (child / 'fd').mkdir(); (child / 'net').mkdir()
        for fd in ('1', '2'):
            (child / 'fd' / fd).symlink_to(self.log)
        (child / 'fd' / '3').symlink_to('socket:[777]')
        (child / 'net' / 'tcp').write_text('header\n 0: 00000000:46A0 00000000:0000 0A 0:0 0:0 0 0 0 777\n')
        (child / 'net' / 'tcp6').write_text('header\n')
        for name, value in [('TASKS', self.tasks), ('PROC', self.proc)]:
            p = patch.object(process, name, value); p.start(); self.addCleanup(p.stop)
        p = patch.object(process, '_revision', return_value=self.revision); p.start(); self.addCleanup(p.stop)
        p = patch.object(process, '_build_revision', return_value=self.revision); p.start(); self.addCleanup(p.stop)

    def write_json(self, name, value):
        (self.root / name).write_text(json.dumps(value) + '\n')

    def stat_file(self, pid, ppid, group, start):
        fields = ['S', str(ppid), str(group)] + ['0'] * 16 + [str(start)]
        (self.proc / str(pid) / 'stat').write_text(f'{pid} (test) ' + ' '.join(fields))

    def trace(self, **extra):
        return {'time': '2026-01-01T00:00:00Z', 'level': 'INFO',
                'msg': 'first single ingest timing', 'status': 202,
                **{key: i for i, key in enumerate(diagnostic.TRACE_FIELDS)}, **extra}

    def append(self, trace):
        with self.log.open('a') as out:
            out.write(json.dumps(trace) + '\n')

    def test_valid_live_process_listener_log_and_trace(self):
        process.capture_launch(*self.args)
        self.append(self.trace())
        self.assertEqual(diagnostic.verify_trace(*self.args)['produce_return_ns'], 1)

    def test_process_identity_changes_fail(self):
        mutations = [lambda: self.stat_file(123, 1, 123, 101),
                     lambda: self.stat_file(456, 123, 456, 201),
                     lambda: self.stat_file(456, 123, 457, 200),
                     lambda: self.binary.write_bytes(b'wrong'),
                     lambda: (self.proc / '456' / 'fd' / '3').unlink()]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                # Each mutation runs with a fresh independent fixture.
                with tempfile.TemporaryDirectory() as _unused:
                    fixture = ProcessEvidenceTests('test_valid_live_process_listener_log_and_trace')
                    fixture.setUp()
                    try:
                        process.capture_launch(*fixture.args)
                        fixture.append(fixture.trace())
                        # Apply the equivalent mutation to this fixture.
                        index = mutations.index(mutation)
                        [lambda: fixture.stat_file(123, 1, 123, 101),
                         lambda: fixture.stat_file(456, 123, 456, 201),
                         lambda: fixture.stat_file(456, 123, 457, 200),
                         lambda: fixture.binary.write_bytes(b'wrong'),
                         lambda: (fixture.proc / '456' / 'fd' / '3').unlink()][index]()
                        with self.assertRaises(diagnostic.DiagnosticError):
                            diagnostic.verify_trace(*fixture.args)
                    finally:
                        fixture.doCleanups()

    def test_log_replacement_truncation_and_symlink_fail(self):
        process.capture_launch(*self.args)
        self.append(self.trace())
        replacement = self.root / 'replacement'
        replacement.write_bytes(self.log.read_bytes())
        os.replace(replacement, self.log)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_log_truncation_fails(self):
        process.capture_launch(*self.args)
        self.log.write_text('')
        self.append(self.trace())
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_symlink_log_fails(self):
        process.capture_launch(*self.args)
        original = self.root / 'original-log'
        self.log.rename(original)
        self.log.symlink_to(original)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_foreign_process_group_member_fails(self):
        process.capture_launch(*self.args)
        (self.proc / '789').mkdir()
        self.stat_file(789, 1, 456, 300)
        self.append(self.trace())
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_wrong_listener_fails(self):
        process.capture_launch(*self.args)
        self.append(self.trace())
        (self.proc / '456' / 'net' / 'tcp').write_text('header\n')
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_exited_process_fails(self):
        process.capture_launch(*self.args)
        self.append(self.trace())
        (self.proc / '456' / 'stat').unlink()
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_wrong_executable_path_fails(self):
        process.capture_launch(*self.args)
        self.append(self.trace())
        wrong = self.binary.parent / 'wrong-ingestor'
        wrong.write_bytes(self.binary.read_bytes())
        exe = self.proc / '456' / 'exe'
        exe.unlink(); exe.symlink_to(wrong)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_foreign_log_descriptor_fails(self):
        process.capture_launch(*self.args)
        self.append(self.trace())
        foreign = self.root / 'foreign.log'
        foreign.write_bytes(self.log.read_bytes())
        descriptor = self.proc / '456' / 'fd' / '1'
        descriptor.unlink(); descriptor.symlink_to(foreign)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_invalid_trace_timing_fails(self):
        process.capture_launch(*self.args)
        self.append(self.trace(produce_returned_ns=0))
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_trace_count_shape_and_sensitive_fields(self):
        process.capture_launch(*self.args)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)
        self.append(self.trace(bearer='secret'))
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)
        self.append(self.trace())
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace(*self.args)

    def test_existing_trace_prevents_forged_new_generation(self):
        self.append(self.trace())
        with self.assertRaises(process.ProcessEvidenceError):
            process.capture_launch(*self.args)

    def test_provenance_mismatch_and_forged_boolean(self):
        with self.assertRaises(process.ProcessEvidenceError):
            process.capture_launch(self.task, self.revision, '0' * 64, self.config_hash)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.verify_trace([self.trace()], {'verified': True})
        for args in ((self.task, 'c' * 40, self.binary_hash, self.config_hash),
                     (self.task, self.revision, self.binary_hash, 'd' * 64)):
            with self.assertRaises(process.ProcessEvidenceError):
                process.capture_launch(*args)
        with patch.object(process, '_build_revision', return_value='c' * 40):
            with self.assertRaises(process.ProcessEvidenceError):
                process.capture_launch(*self.args)


class BuildProvenanceTests(unittest.TestCase):
    def test_clean_vcs_revision_and_dirty_or_missing_metadata(self):
        clean = 'binary: go1.26\n\tbuild\tvcs=git\n\tbuild\tvcs.revision=' + 'a' * 40 + '\n\tbuild\tvcs.modified=false\n'
        with patch.object(process.subprocess, 'run', return_value=SimpleNamespace(stdout=clean)):
            self.assertEqual(process._build_revision('/proc/456/exe'), 'a' * 40)
        for output in (clean.replace('modified=false', 'modified=true'), 'binary: go1.26\n'):
            with patch.object(process.subprocess, 'run', return_value=SimpleNamespace(stdout=output)):
                with self.assertRaises(process.ProcessEvidenceError):
                    process._build_revision('/proc/456/exe')


if __name__ == '__main__':
    unittest.main()
