import hashlib
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

import m2a2_diagnostic_transport as transport


def _success(pipe, _header, _body, _timeout):
    pipe.send({'status': 202, 'body': b'{"accepted":1,"errors":[]}',
               'response_complete': True, 'error_type': None,
               'completed_monotonic': time.monotonic()})
    pipe.close()


def _stall(pipe, _header, _body, _timeout):
    time.sleep(10)
    pipe.close()


def _abrupt(pipe, _header, _body, _timeout):
    pipe.close()


def _sensitive(pipe, _header, _body, _timeout):
    pipe.send({'status': 202, 'body': b'{"accepted":1,"credential":"secret-value"}',
               'response_complete': True, 'error_type': None, 'completed_monotonic': time.monotonic()})
    pipe.close()


def _error_body(pipe, _header, _body, _timeout):
    pipe.send({'status': 503, 'body': b'{"message":"secret-value"}',
               'response_complete': True, 'error_type': None, 'completed_monotonic': time.monotonic()})
    pipe.close()


class DiagnosticTransportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.auth = Path(self.temp.name) / 'api.header'
        self.auth.write_text('Authorization: Bearer ' + 'x' * 32 + '\n')
        self.auth.chmod(0o600)
        body = '{"event_id":"diagnostic"}'
        self.record = {'body': body, 'event_id': 'diagnostic', 'tenant': 'tenant-a',
                       'payload_sha256': hashlib.sha256(body.encode()).hexdigest()}

    def test_acknowledged_receipt_and_single_invocation(self):
        sender = transport.SingleRequestTransport(self.auth, 1)
        with patch.object(transport, '_request_worker', _success):
            receipt = sender.send(self.record)
        self.assertEqual(receipt['acknowledgement'], 'acknowledged')
        self.assertEqual(receipt['http_status'], 202)
        self.assertEqual(receipt['event_id'], self.record['event_id'])
        self.assertEqual(receipt['timing_boundary'], 'parent_dispatch_to_response_read_or_failure')
        self.assertGreaterEqual(receipt['completed_monotonic'], receipt['request_started_monotonic'])
        self.assertNotIn('x' * 32, str(receipt))
        with self.assertRaises(transport.DiagnosticTransportError):
            sender.send(self.record)

    def test_stalled_worker_is_terminated_and_ambiguous(self):
        sender = transport.SingleRequestTransport(self.auth, 0.05)
        with patch.object(transport, '_request_worker', _stall):
            result = sender.send(self.record)
        self.assertEqual(result['acknowledgement'], 'ambiguous')
        self.assertEqual(result['transport_error_type'], 'RequestDeadlineExceeded')
        self.assertLess(result['request_duration_seconds'], 3)

    def test_missing_response_is_ambiguous(self):
        sender = transport.SingleRequestTransport(self.auth, 1)
        with patch.object(transport, '_request_worker', _abrupt):
            result = sender.send(self.record)
        self.assertEqual(result['acknowledgement'], 'ambiguous')
        self.assertEqual(result['transport_error_type'], 'WorkerExitedWithoutReceipt')

    def test_untrusted_response_body_is_not_retained_in_base64(self):
        for worker, expected in ((_sensitive, 'ambiguous'), (_error_body, 'retryable')):
            sender = transport.SingleRequestTransport(self.auth, 1)
            with patch.object(transport, '_request_worker', worker):
                result = sender.send(self.record)
            self.assertEqual(result['acknowledgement'], expected)
            self.assertTrue(result['response_body_redacted'])
            self.assertIsNone(result['response_body_base64'])
            self.assertNotIn('secret-value', str(result))
            self.assertIsNotNone(result['response_sha256'])

    def test_rejects_invalid_payload_and_expired_task_deadline(self):
        sender = transport.SingleRequestTransport(self.auth, 1)
        with self.assertRaises(transport.DiagnosticTransportError):
            sender.send(dict(self.record, body='wrong'))
        sender = transport.SingleRequestTransport(self.auth, 1, deadline_monotonic=time.monotonic() - 1)
        result = sender.send(self.record)
        self.assertEqual(result['transport_error_type'], 'TaskDeadlineExceeded')
        self.assertEqual(result['acknowledgement'], 'ambiguous')


if __name__ == '__main__':
    unittest.main()
