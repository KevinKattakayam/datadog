import base64
import copy
import hashlib
import json
import unittest

import m2a2_startup_diagnostic as diagnostic
from m2a2_core_manifest import RUNTIME_DIGESTS, semantic_hash
from m2a2_core_fixture import RESOURCE_CAPS


class StartupDiagnosticTests(unittest.TestCase):
    def setUp(self):
        self.ident = 'm2a2:diagnostic:Ab12Cd:0000'
        self.topic = 'm2a2-core-c2a-ci.Ab12Cd.raw'
        self.generation = 'kafka-id:' + 'a' * 32
        event = {'schema_version': 2, 'event_id': self.ident, 'name': 'diagnostic',
                 'host': 'fixture', 'unit': 'count', 'value': 1, 'timestamp': 1800000000, 'tags': {}}
        body = json.dumps(event, separators=(',', ':'))
        semantic = semantic_hash(event, 'tenant-a')
        self.record = {'event_id': self.ident, 'body': body, 'tenant': 'tenant-a',
                       'payload_sha256': hashlib.sha256(body.encode()).hexdigest(), 'semantic_hash': semantic}
        wire = dict(event, tenant_id='tenant-a', identity_kind='client', payload_hash=semantic)
        payload = json.dumps(wire, separators=(',', ':'))
        headers = {'tenant_id': 'tenant-a', 'schema_version': '2', 'source_topic_generation': self.generation}
        self.broker = [{'topic': self.topic, 'partition': 0, 'offset': 0,
                        'payload_base64': base64.b64encode(payload.encode()).decode(),
                        'headers_base64': {k: base64.b64encode(v.encode()).decode() for k, v in headers.items()}}]
        self.receipt = {'event_id': self.ident, 'payload_sha256': self.record['payload_sha256'],
                        'acknowledgement': 'acknowledged', 'http_status': 202, 'response_complete': True,
                        'response_body_base64': base64.b64encode(b'{"accepted":1,"errors":[]}').decode(),
                        'request_started_monotonic': 10., 'completed_monotonic': 10.1,
                        'request_duration_seconds': .1}
        source = {'tenant_id': 'tenant-a', 'source_topic': self.topic, 'source_generation': self.generation,
                  'generation_known': 1, 'source_partition': 0, 'source_offset': 0}
        self.sources = [source]
        self.attempts = [dict(source, event_id=self.ident, payload_hash=semantic, payload_json=payload,
                              attempt_row_id='00000000-0000-0000-0000-000000000001')]
        self.canonical = [{'tenant_id': 'tenant-a', 'logical_key': 'client:' + self.ident}]
        self.frontier = {'source_topic': self.topic, 'source_generation': self.generation, 'source_partition': 0,
                         'committed_next_offset': 1, 'log_end_next_offset': 1}
        self.starting = dict(self.frontier, committed_next_offset=0, log_end_next_offset=0,
                             existing_broker_records=0, existing_durable_records=0, dlq_log_end_next_offset=0)

    def run_oracle(self, **changes):
        values = dict(record=self.record, receipt=self.receipt, broker=self.broker, attempts=self.attempts,
                      sources=self.sources, canonical=self.canonical, conflicts=[], frontier=self.frontier,
                      dlq=0, topic=self.topic, generation=self.generation, starting_frontier=self.starting)
        values.update(changes)
        return diagnostic.reconcile(**values)

    def test_exact_identity_and_dispositions(self):
        self.assertEqual(self.run_oracle()['status'], 'DIAGNOSTIC_MEMBERSHIP_PASS')
        cases = [dict(broker=[]), dict(broker=self.broker * 2), dict(attempts=[]),
                 dict(attempts=self.attempts * 2), dict(canonical=[{'tenant_id': 'tenant-a', 'logical_key': 'wrong'}]),
                 dict(frontier=dict(self.frontier, committed_next_offset=0)), dict(dlq=1),
                 dict(receipt=dict(self.receipt, acknowledgement='ambiguous'))]
        altered = copy.deepcopy(self.attempts)
        altered[0]['payload_json'] += ' '
        cases.append(dict(attempts=altered))
        for case in cases:
            with self.subTest(case=list(case)):
                with self.assertRaises(diagnostic.DiagnosticError):
                    self.run_oracle(**case)

    def test_nonzero_start_and_explicit_exact_retries(self):
        start = dict(self.starting, committed_next_offset=7, log_end_next_offset=7)
        broker = [dict(self.broker[0], offset=7)]
        sources = [dict(self.sources[0], source_offset=7)]
        first = dict(self.attempts[0], source_offset=7)
        second = dict(first, attempt_row_id='00000000-0000-0000-0000-000000000002')
        frontier = dict(self.frontier, committed_next_offset=8, log_end_next_offset=8)
        arguments = dict(starting_frontier=start, broker=broker, sources=sources,
                         attempts=[first, second], frontier=frontier)
        with self.assertRaises(diagnostic.DiagnosticError):
            self.run_oracle(**arguments)
        result = self.run_oracle(**arguments, allow_physical_retries=True)
        self.assertEqual(result['physical_attempts'], 2)
        self.assertEqual(result['committed_next_offset'], 8)
        with self.assertRaises(diagnostic.DiagnosticError):
            self.run_oracle(**dict(arguments, attempts=[first, first]), allow_physical_retries=True)
        with self.assertRaises(diagnostic.DiagnosticError):
            self.run_oracle(**dict(arguments, starting_frontier=dict(start, existing_broker_records=1)),
                            allow_physical_retries=True)

    def test_absent_initial_commit_is_distinct_from_committed_zero(self):
        absent = dict(self.starting, committed_next_offset=-1, committed_status='absent')
        self.assertEqual(self.run_oracle(starting_frontier=absent)['committed_next_offset'], 1)
        for bad in (dict(absent, committed_status='committed'),
                    dict(absent, log_end_next_offset=1),
                    dict(absent, committed_next_offset=-2)):
            with self.assertRaises(diagnostic.DiagnosticError):
                self.run_oracle(starting_frontier=bad)

    def test_trace_requires_exact_boundaries_and_rejects_sensitive_fields(self):
        trace = {'time': '2026-01-01T00:00:00Z', 'level': 'INFO',
                 'msg': 'first single ingest timing', 'status': 202,
                 **{key: value for value, key in enumerate(diagnostic.TRACE_FIELDS)}}
        self.assertEqual(diagnostic._check_trace_shape([trace])['produce_return_ns'], 1)
        with self.assertRaisesRegex(diagnostic.DiagnosticError, 'ingestor_process_identity_unverified'):
            diagnostic.verify_trace([trace], {'verified': True})
        for lines, process in [([], {'verified': True}), ([trace, trace], {'verified': True}),
                               ([dict(trace, bearer='secret')], {'verified': True}),
                               ([dict(trace, produce_returned_ns=0)], {'verified': True}),
                               ([trace], {'verified': False})]:
            with self.assertRaises(diagnostic.DiagnosticError):
                diagnostic.verify_trace(lines, process)
        for lines in ([], [trace, trace], [dict(trace, bearer='secret')],
                      [dict(trace, produce_returned_ns=0)]):
            with self.assertRaises(diagnostic.DiagnosticError):
                diagnostic._check_trace_shape(lines)

    def test_registration_is_one_record_revision_bound_and_needs_explicit_approval(self):
        revision = 'a' * 40
        registration = {'protocol': diagnostic.PROTOCOL, 'classification': 'diagnostic_only',
                        'status': 'prepared', 'source_revision': revision,
                        'task_id': 'm2a2-core-c2a-ci.Ab12Cd', 'records': [self.record],
                        'runtime_provenance': {key: 'b' * 64 for key in RUNTIME_DIGESTS},
                        'resource_caps': dict(RESOURCE_CAPS), 'resource_preflight_profile': 'm2a2-c1',
                        'request_timeout_ms': 2000, 'drain_timeout_seconds': 120,
                        'evidence_cap_bytes': 32 << 20, 'readiness_timeout_seconds': 90,
                        'task_deadline_seconds': 600, 'sampler_seconds': 360,
                        'requirements': ['single_request', 'trace', 'broker', 'ledger', 'canonical',
                                         'frontier', 'dlq', 'cleanup']}
        digest = diagnostic.validate_registration(registration, None, revision)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.validate_registration(registration, None, revision, execution=True)
        approval = {'protocol': diagnostic.PROTOCOL, 'source_revision': revision,
                    'registration_sha256': digest, 'status': 'approved'}
        self.assertEqual(diagnostic.validate_registration(registration, approval, revision, execution=True), digest)
        for change in ({'records': []}, {'records': [self.record, self.record]},
                       {'source_revision': 'c' * 40}, {'evidence_cap_bytes': 64 << 20},
                       {'runtime_provenance': {}}):
            invalid = dict(registration, **change)
            with self.assertRaises(diagnostic.DiagnosticError):
                diagnostic.validate_registration(invalid, None, revision)
        with self.assertRaises(diagnostic.DiagnosticError):
            diagnostic.validate_registration(registration, dict(approval, registration_sha256='0' * 64),
                                             revision, execution=True)


if __name__ == '__main__':
    unittest.main()
