"""Host-only tests for the bounded, sanitized M2 resource sampler."""
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import json

sys.path.insert(0, str(Path(__file__).parent))
from m2_resource_sample import metrics, sample
from m2_resource_evidence import evaluate


class Response:
    def __init__(self, body):
        self.body = io.BytesIO(body)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, n):
        return self.body.read(n)


class ResourceSamplerTests(unittest.TestCase):
    def test_only_fixed_resource_series_are_retained(self):
        body = (b'# HELP ignored\nprocessor_native_queue_bytes{role="consumer"} 12\n'
                b'processor_owned_estimate_bytes{category="batch"} 42\n'
                b'processor_messages_consumed_total{partition="7"} 9\n')
        with patch('m2_resource_sample.urlopen', return_value=Response(body)):
            self.assertEqual(metrics('http://127.0.0.1:19194/metrics'), [
                'processor_native_queue_bytes{role="consumer"} 12',
                'processor_owned_estimate_bytes{category="batch"} 42'])

    def test_nonloopback_and_oversized_response_are_rejected(self):
        with self.assertRaises(ValueError):
            metrics('http://example.test/metrics')
        with patch('m2_resource_sample.urlopen', return_value=Response(b'x' * 524289)):
            with self.assertRaises(ValueError):
                metrics('http://localhost:19194/metrics')

    def test_absent_task_and_malformed_id_are_explicit(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'task-id.txt'
            self.assertEqual(sample(path, 'http://127.0.0.1:19194/metrics')['status'], 'waiting_for_task')
            path.write_text('../other-task')
            with self.assertRaises(ValueError):
                sample(path, 'http://127.0.0.1:19194/metrics')

    def evidence(self, root, timestamp=100):
        fixture = root/'fixture'
        fixture.mkdir()
        (fixture/'assertions.json').write_text(json.dumps({
            'status': 'PASS', 'snapshot_a': 'a', 'snapshot_b': 'b',
            'checksum_a': 'c', 'checksum_b': 'd'}))
        (fixture/'exits.txt').write_text('fixture_exit=0 host_cleanup_exit=0 docker_cleanup_exit=0\n')
        row = {'status': 'observed', 'observed_unix_ns': 100_000_000_000,
               'groups': [{'rss_bytes': 2048, 'cgroup': {'memory_current': 4096,
                    'shared_with_sampler': True}}],
               'metrics': ['processor_native_queue_sample_available{role="consumer"} 1',
                           f'processor_native_queue_sample_unix_seconds{{role="consumer"}} {timestamp}',
                           'processor_native_queue_bytes{role="consumer"} 256',
                           'processor_native_queue_sample_available{role="alerts"} 1',
                           f'processor_native_queue_sample_unix_seconds{{role="alerts"}} {timestamp}',
                           'processor_native_queue_bytes{role="alerts"} 0',
                           'processor_native_queue_sample_available{role="dlq"} 1',
                           f'processor_native_queue_sample_unix_seconds{{role="dlq"}} {timestamp}',
                           'processor_native_queue_bytes{role="dlq"} 0',
                           'processor_owned_estimate_available{category="batch"} 1',
                           'processor_owned_estimate_bytes{category="batch"} 2048',
                           'processor_clickhouse_inflight_requests 1']}
        (root/'samples.jsonl').write_text(json.dumps(row)+'\n')
        return fixture

    def test_sanitized_measurement_requires_fresh_native_and_verified_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = self.evidence(root)
            self.assertEqual(evaluate(root)['peak_sampled_group_rss_bytes'], 2048)
            (fixture/'exits.txt').write_text('fixture_exit=0 host_cleanup_exit=1 docker_cleanup_exit=0\n')
            with self.assertRaises(AssertionError):
                evaluate(root)

    def test_stale_native_statistics_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.evidence(root, timestamp=1)
            with self.assertRaises(AssertionError):
                evaluate(root)


if __name__ == '__main__':
    unittest.main()
