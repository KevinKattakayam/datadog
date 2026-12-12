"""Host-only synthetic evidence checks for the three distributed fixtures."""
import base64
import json
import pathlib
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from m1b_ci_offset_evidence import check as check_offset
from m1b_ci_rebalance_oracle import callback_partitions, released_partition, transfer, RELEASE_MESSAGE
from m1b_ci_compat_oracle import check_dlq, compat_input_path
from m1b_ci_http_inputs import write_inputs


def log_event(message, level='INFO', **fields):
    return json.dumps({'level':level, 'fields':{'message':message, **fields},
                       'target':'processor::consumer'}) + '\n'


class OracleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.d = pathlib.Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def write(self, name, content):
        (self.d/name).write_text(content)

    def test_absent_commit_requires_successful_exact_query(self):
        self.write('offset-mismatch.json', json.dumps({'group':'g','topic':'t','partition':0,'status':'absent','offset':-1}))
        self.write('end-mismatch.txt', 't:0:1\n')
        check_offset(self.d, 'mismatch', 'g', 't', 'absent', '1')
        for value in ('', '{}', '{"status":"absent"}'):
            self.write('offset-mismatch.json', value)
            with self.assertRaises((ValueError, KeyError, AssertionError)):
                check_offset(self.d, 'mismatch', 'g', 't', 'absent', '1')
        self.write('offset-mismatch.json', json.dumps({'group':'g','topic':'t','partition':0,'status':'absent','offset':-1}))
        self.write('end-mismatch.txt', '')
        with self.assertRaises(AssertionError):
            check_offset(self.d, 'mismatch', 'g', 't', 'absent', '1')

    def test_transfer_rejects_empty_or_wrong_partition(self):
        self.write('processor-old.txt', log_event('partitions assigned', partitions='[0, 1]') +
                   log_event('partitions revoked', partitions='[]'))
        self.write('processor-new.txt', log_event('partitions assigned', partitions='[1]'))
        self.write('group-members.txt', 't(0)\nt(1)\n')
        with self.assertRaises(AssertionError): transfer(self.d, 't')
        self.write('processor-old.txt', log_event('partitions assigned', partitions='[0, 1]') +
                   log_event('partitions revoked', partitions='[0]'))
        with self.assertRaises(AssertionError): transfer(self.d, 't')
        self.write('processor-new.txt', log_event('partitions assigned', partitions='[0]'))
        self.assertEqual(transfer(self.d, 't'), {0})
        self.write('group-members.txt', 't(0)\nt(0)\n')
        with self.assertRaises(AssertionError): transfer(self.d, 't')

    def test_structured_rebalance_evidence_rejects_malformed_and_unrelated(self):
        good = log_event('partitions assigned', partitions='[0, 1]')
        self.assertEqual(callback_partitions(good, 'assigned'), [{0, 1}])
        self.assertEqual(callback_partitions(log_event('partitions revoked', partitions='[1]'), 'revoked'), [{1}])
        self.assertEqual(callback_partitions(log_event('partitions assigned', partitions='[]'), 'assigned'), [set()])
        for bad in (good.replace('processor::consumer', 'other'),
                    log_event('some other event', partitions='[0, 1]'),
                    log_event('partitions assigned', partitions=[0, 1]),
                    log_event('partitions assigned', partitions='[0, nope]'),
                    log_event('partitions assigned', partitions='[0, 0]'),
                    'partitions assigned partitions=[0, 1]\n'):
            self.assertEqual(callback_partitions(bad, 'assigned'), [])
        release = log_event(RELEASE_MESSAGE, level='WARN', partition=1, records=1)
        self.assertTrue(released_partition(release, 1))
        self.assertFalse(released_partition(release, 0))
        for bad in (log_event(RELEASE_MESSAGE, level='WARN', partition='1', records=1),
                    log_event(RELEASE_MESSAGE, level='WARN', partition=1, records=0),
                    log_event(RELEASE_MESSAGE, partition=1, records=1),
                    log_event('unrelated release', partition=1, records=1),
                    release.replace('processor::consumer', 'other')):
            self.assertFalse(released_partition(bad, 1))

    def test_http_inputs_use_seconds_window_and_stable_replay_identity(self):
        now = int(time.time())
        generation = write_inputs(self.d, 'generation', now)
        payload = json.loads((self.d/'input.json').read_text())
        self.assertEqual(payload, generation['input.json'])
        self.assertEqual(payload['timestamp'], now)
        self.assertEqual(payload['event_id'], 'event:topic-reused')
        self.assertTrue(now - 86400 <= payload['timestamp'] <= now + 60)
        self.assertEqual(json.loads((self.d/'input.json').read_text()), payload)
        compatibility = write_inputs(self.d, 'compatibility', now)
        self.assertEqual({p['timestamp'] for p in compatibility.values()}, {now})
        self.assertEqual((self.d/'fixture-timestamp-seconds.txt').read_text(), f'{now}\n')
        self.assertEqual(compatibility['input-v2-client.json']['event_id'], 'event:compat-v2')
        self.assertEqual(compatibility['input-legacy-client.json']['name'], 'm1b.compat.legacyclient')
        with self.assertRaises(ValueError): write_inputs(self.d, 'generation', now * 1000)

    def test_compat_fixture_filenames_and_exact_dlq_bytes(self):
        # Resolve the actual files the oracle reads, including both client names.
        fixture = (pathlib.Path(__file__).parent/'m1b_ci_compat.sh').read_text()
        write_inputs(self.d, 'compatibility', int(time.time()))
        for label in ('legacy-client', 'v2-client'):
            name = f'input-{label}.json'
            self.assertEqual(compat_input_path(self.d, label).name, name)
            self.assertEqual(json.loads(compat_input_path(self.d, label).read_text())['name'],
                             f'm1b.compat.{label.replace("-", "")}')
        self.write('retained-legacy-source.json', '{"name":"old"}')
        self.assertEqual(json.loads(compat_input_path(self.d, 'oldingestor').read_text())['name'], 'old')
        with self.assertRaises(ValueError): compat_input_path(self.d, 'legacyclient')
        self.assertNotIn('/task/creds/processor.properties --group "$group.dlq"', fixture)
        self.assertIn('m1b_auth_client "$task_dir" admin', fixture)
        original = b'{"schema_version":99}\n'
        self.write('invalid-source.json', original.decode())
        self.write('dlq-end-offsets.txt', 'x.dlq:0:1\n')
        record={'topic':'x.dlq','partition':0,'offset':0,'payload_base64':base64.b64encode(original).decode(),
                'headers':{'dlq.reason':'deserialize_error','dlq.detail':'unsupported schema_version',
                           'dlq.source_topic':'x.raw','dlq.source_partition':'0','dlq.source_offset':'3'}}
        self.write('dlq-observed.json', json.dumps(record))
        check_dlq(self.d, 'x.raw')
        record['payload_base64']=base64.b64encode(original.rstrip()).decode()
        self.write('dlq-observed.json', json.dumps(record))
        with self.assertRaises(AssertionError): check_dlq(self.d, 'x.raw')
        record['payload_base64']=base64.b64encode(original).decode()
        record['headers']['dlq.source_offset']='2'
        self.write('dlq-observed.json', json.dumps(record))
        with self.assertRaises(AssertionError): check_dlq(self.d, 'x.raw')


if __name__ == '__main__':
    unittest.main()
