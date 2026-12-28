import copy
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import m2a2_diagnostic_runner as runner
import m2a2_startup_diagnostic as diagnostic
from m2a2_core_manifest import RUNTIME_DIGESTS
from m2a2_core_fixture import RESOURCE_CAPS
import test_m2a2_startup_diagnostic as fixtures


class FakeOps:
    def __init__(self, base, fixture):
        self.fixture, self.task_id = fixture, 'm2a2-core-c2a-ci.Ab12Cd'
        self.evidence, self.root = base / 'evidence', base / 'task'
        self.args = SimpleNamespace(topicid='/topicid', groupoffset='/groupoffset', rawobserver='/rawobserver')
        self.created, self.sent, self.cleaned = False, False, False
        self.deadline = time.monotonic() + 30
        self.failure = None
        self.bad_broker = False
        self.bad_ledger = False
        self.bad_commit = False
        self.bad_dlq = False
        self.bad_ack = False
        self.http_status = 202

    def fail(self, name):
        if self.failure == name:
            raise ValueError(name)

    def admit(self): self.fail('admit')
    def verify_runtime(self, _manifest): self.fail('runtime')
    def create(self): self.root.mkdir(); self.created = True; self.fail('create')
    def start_services(self): self.fail('services')
    def start_clients(self): self.fail('clients')
    def verify_started_config(self, _manifest): self.fail('config')
    def start_sampler(self): self.fail('sampler')
    def capture_diagnostic_ingestor(self, _registration):
        self.fail('process')
        for name in ('diagnostic-ingestor-launch.json', 'ingestor-identity.json',
                     'ingestor-launch.json', 'ingestor-runner-status.json'):
            (self.root / name).write_text('{}\n')
    def cleanup(self):
        self.cleaned = True
        self.fail('cleanup')
        self.created = False

    def call(self, name, *_args):
        self.fail(name)
        if name == 'core_frontiers':
            end = 1 if self.sent else 0
            rows = [{'topic': self.task_id + suffix, 'generation': self.fixture.generation,
                     'partition': 0, 'log_end_next_offset':
                         ((1 if self.bad_dlq else 0) if suffix == '.dlq' else (end if suffix == '.raw' else 0)),
                     **({'committed_next_offset': (0 if self.bad_commit and self.sent else (end if self.sent else -1))}
                        if suffix == '.raw' else {})}
                    for suffix in ('.raw', '.alerts', '.dlq')]
            (self.evidence / 'frontier-current.json').write_text(json.dumps(
                {'version': 1, 'task_id': self.task_id, 'frontiers': rows}))
        elif name == 'core_ledger_counts':
            (self.root / 'core-ledger-count-current.json').write_text(json.dumps(
                {'task_id': self.task_id, 'physical_attempts': int(self.sent), 'distinct_sources': int(self.sent)}))
        elif name == 'core_diagnostic_capture_broker':
            row = copy.deepcopy(self.fixture.broker[0])
            if self.bad_broker: row['offset'] = 7
            self.write_rows('broker', [row])
        elif name == 'core_diagnostic_capture_ledger':
            attempts = copy.deepcopy(self.fixture.attempts)
            if self.bad_ledger: attempts[0]['event_id'] = 'wrong'
            for name, rows in (('attempts', attempts), ('sources', self.fixture.sources),
                               ('canonical', self.fixture.canonical), ('conflicts', [])):
                self.write_rows(name, rows)
        elif name != 'core_diagnostic_stop_clients':
            raise AssertionError(name)

    def write_rows(self, name, rows):
        (self.evidence / ('diagnostic-' + name + '.jsonl')).write_text(
            ''.join(json.dumps(row) + '\n' for row in rows))


class DiagnosticRunnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.fixture = fixtures.StartupDiagnosticTests(); self.fixture.setUp()
        self.ops = FakeOps(Path(self.temp.name), self.fixture)
        self.revision = 'a' * 40
        self.registration = {'protocol': diagnostic.PROTOCOL, 'classification': 'diagnostic_only',
            'status': 'prepared', 'source_revision': self.revision, 'task_id': self.ops.task_id,
            'records': [self.fixture.record], 'runtime_provenance': {key: 'b' * 64 for key in RUNTIME_DIGESTS},
            'resource_caps': dict(RESOURCE_CAPS), 'resource_preflight_profile': 'm2a2-c1',
            'request_timeout_ms': 2000, 'drain_timeout_seconds': 120, 'evidence_cap_bytes': 32 << 20,
            'readiness_timeout_seconds': 90, 'task_deadline_seconds': 600, 'sampler_seconds': 360,
            'requirements': ['single_request', 'trace', 'broker', 'ledger', 'canonical', 'frontier', 'dlq', 'cleanup']}
        self.registration['runtime_provenance']['resource_profile_sha256'] = runner.limits_digest(self.registration)
        digest = diagnostic.validate_registration(self.registration, None, self.revision)
        self.approval = {'protocol': diagnostic.PROTOCOL, 'source_revision': self.revision,
                         'registration_sha256': digest, 'status': 'approved'}
        self.trace = {'time': '2026-01-01T00:00:00Z', 'level': 'INFO', 'msg': 'first single ingest timing',
                      'status': 202, **{key: i for i, key in enumerate(diagnostic.TRACE_FIELDS)}}
        self.offers = 0

    def execute(self, approval=None, verify=None, cleanup=None):
        outer = self
        class Sender:
            def __init__(self, *_args, **_kwargs): pass
            def send(self, record):
                outer.offers += 1
                outer.ops.sent = True
                row = copy.deepcopy(outer.fixture.receipt)
                if outer.ops.bad_ack: row['acknowledgement'] = 'ambiguous'
                row['http_status'] = outer.ops.http_status
                return row
        with patch.object(runner.process_evidence, '_revision', return_value=self.revision), \
                patch.object(runner, 'source_tree_clean', return_value=True):
            return runner.run_diagnostic(self.registration, self.approval if approval is None else approval,
                self.revision, self.ops, self.ops.evidence, transport_factory=Sender,
                verify_trace=verify or (lambda *_: diagnostic._check_trace_shape([self.trace])),
                trace_log=lambda *_: [self.trace], cleanup_verify=cleanup or (lambda *_a, **_k: None))

    def test_one_request_reconciles_and_cleans_up(self):
        result = self.execute()
        self.assertEqual((result['status'], result['cleanup'], self.offers), ('PASS', 'PASS', 1))
        self.assertTrue(self.ops.cleaned)
        self.assertEqual(result['result']['committed_next_offset'], 1)

    def test_bad_approval_prevents_start(self):
        result = self.execute(approval=dict(self.approval, registration_sha256='0' * 64))
        self.assertEqual(result['status'], 'FAIL')
        self.assertEqual(self.offers, 0)
        self.assertFalse(self.ops.created)

    def test_private_input_size_and_symlink_limits(self):
        path = self.ops.evidence.parent / 'input.json'
        path.write_text('{"a":1}\n'); path.chmod(0o600)
        self.assertEqual(runner.private_json(path, 32), {'a': 1})
        with self.assertRaises(runner.RunnerError):
            runner.private_json(path, 4)
        link = path.parent / 'linked.json'; link.symlink_to(path)
        with self.assertRaises(runner.RunnerError):
            runner.private_json(link, 32)

    def test_bad_resource_profile_prevents_start_even_with_matching_approval(self):
        self.registration['runtime_provenance']['resource_profile_sha256'] = 'c' * 64
        self.approval['registration_sha256'] = diagnostic.validate_registration(self.registration, None, self.revision)
        result = self.execute()
        self.assertEqual((result['status'], self.offers), ('FAIL', 0))
        self.assertFalse(self.ops.created)

    def test_wrong_checkout_revision_prevents_start(self):
        with patch.object(runner.process_evidence, '_revision', return_value='c' * 40):
            result = runner.run_diagnostic(self.registration, self.approval, self.revision,
                                           self.ops, self.ops.evidence)
        self.assertEqual(result['status'], 'FAIL')
        self.assertFalse(self.ops.created)

    def test_modified_source_tree_prevents_start(self):
        with patch.object(runner.process_evidence, '_revision', return_value=self.revision), \
                patch.object(runner, 'source_tree_clean', return_value=False):
            result = runner.run_diagnostic(self.registration, self.approval, self.revision,
                                           self.ops, self.ops.evidence)
        self.assertEqual(result['status'], 'FAIL')
        self.assertFalse(self.ops.created)

    def test_admission_or_runtime_failure_never_offers(self):
        for stage in ('admit', 'runtime'):
            with self.subTest(stage=stage):
                child = DiagnosticRunnerTests('test_one_request_reconciles_and_cleans_up'); child.setUp()
                try:
                    child.ops.failure = stage
                    result = child.execute()
                    self.assertEqual(result['status'], 'FAIL')
                    self.assertEqual(child.offers, 0)
                    self.assertFalse(child.ops.created)
                finally:
                    child.doCleanups()

    def test_existing_evidence_directory_is_not_modified(self):
        self.ops.evidence.mkdir(mode=0o700)
        marker = self.ops.evidence / 'existing.txt'
        marker.write_text('preserve')
        result = self.execute()
        self.assertEqual(result['status'], 'FAIL')
        self.assertEqual(marker.read_text(), 'preserve')
        self.assertEqual(sorted(p.name for p in self.ops.evidence.iterdir()), ['existing.txt'])

    def test_linked_evidence_parent_is_rejected_before_creation(self):
        base = self.ops.evidence.parent
        real = base / 'real'; real.mkdir()
        link = base / 'linked'; link.symlink_to(real, target_is_directory=True)
        self.ops.evidence = link / 'evidence'
        result = self.execute()
        self.assertEqual(result['status'], 'FAIL')
        self.assertFalse((real / 'evidence').exists())

    def test_ambiguous_response_is_not_retried_and_cleans_up(self):
        self.ops.bad_ack = True
        result = self.execute()
        self.assertEqual((result['status'], result['primary_error']['stage'], self.offers), ('FAIL', 'request', 1))
        self.assertTrue(self.ops.cleaned)

    def test_response_must_match_trace_status(self):
        self.ops.http_status = 207
        result = self.execute()
        self.assertEqual((result['status'], result['primary_error']['stage']), ('FAIL', 'request'))
        self.assertTrue(self.ops.cleaned)

    def test_wrong_committed_frontier_times_out_and_cleans_up(self):
        self.ops.bad_commit = True
        self.ops.deadline = time.monotonic() + 0.01
        result = self.execute()
        self.assertEqual((result['status'], result['primary_error']['stage']), ('FAIL', 'drain'))
        self.assertTrue(self.ops.cleaned)

    def test_evidence_cap_failure_still_cleans_up(self):
        with patch.object(runner.core, '_tree_bytes', return_value=(32 << 20) + 1):
            result = self.execute()
        self.assertEqual(result['status'], 'FAIL')
        self.assertTrue(self.ops.cleaned)

    def test_failures_after_creation_cleanup(self):
        for stage in ('create', 'services', 'clients', 'config', 'sampler', 'process',
                      'core_frontiers', 'core_diagnostic_stop_clients', 'core_diagnostic_capture_broker',
                      'core_diagnostic_capture_ledger'):
            with self.subTest(stage=stage):
                child = DiagnosticRunnerTests('test_one_request_reconciles_and_cleans_up'); child.setUp()
                try:
                    child.ops.failure = stage
                    result = child.execute()
                    self.assertEqual(result['status'], 'FAIL')
                    self.assertTrue(child.ops.cleaned)
                finally:
                    child.doCleanups()

    def test_trace_and_reconciliation_fail_closed(self):
        for mode in ('trace', 'broker', 'ledger', 'dlq'):
            with self.subTest(mode=mode):
                child = DiagnosticRunnerTests('test_one_request_reconciles_and_cleans_up'); child.setUp()
                try:
                    if mode != 'trace': setattr(child.ops, 'bad_' + mode, True)
                    def invalid_trace(*_): raise ValueError('not verified')
                    result = child.execute(verify=invalid_trace if mode == 'trace' else None)
                    self.assertEqual(result['status'], 'FAIL')
                    self.assertTrue(child.ops.cleaned)
                finally:
                    child.doCleanups()

    def test_cleanup_failure_does_not_replace_primary_error(self):
        def invalid_trace(*_): raise ValueError('not verified')
        self.ops.failure = 'cleanup'
        result = self.execute(verify=invalid_trace)
        self.assertEqual(result['primary_error']['stage'], 'trace')
        self.assertEqual(result['cleanup'], 'FAIL')
        self.assertEqual(result['cleanup_error']['type'], 'ValueError')


if __name__ == '__main__':
    unittest.main()
