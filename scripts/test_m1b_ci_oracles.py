"""Host-only synthetic evidence checks for the three distributed fixtures."""
import base64
import json
import pathlib
import os
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from m1b_ci_offset_evidence import check as check_offset
from m1b_ci_rebalance_oracle import callback_partitions, released_partition, transfer, RELEASE_MESSAGE
from m1b_ci_compat_oracle import check_dlq, compat_input_path
from m1b_ci_http_inputs import write_inputs
from m1b_ci_generation_oracle import semantic_hash, validate_forged_source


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

    def test_generation_principal_transitions_and_failed_publication(self):
        root = self.d/'task'
        (root/'creds').mkdir(parents=True)
        for principal in ('ingestor', 'processor'):
            (root/'creds'/f'{principal}.password').write_text('test-only')
        mock = self.d/'kafka-command'
        mock.write_text('''#!/usr/bin/env bash
printf '%s %s %s\\n' "$1" "$KAFKA_SASL_USERNAME" "$KAFKA_SASL_PASSWORD_FILE" >> "$MOCK_CALLS"
if [ "$1" = producer ]; then
  [ "${MOCK_FAIL_PRODUCER:-0}" = 0 ] || exit 17
  printf 'acknowledged partition=0 offset=1\\n'
fi
''')
        mock.chmod(0o755)
        calls = self.d/'calls'
        auth = pathlib.Path(__file__).parent/'m1b_ci_kafka_auth.sh'
        helper = pathlib.Path(__file__).parent/'m1b_ci_generation_principal.sh'
        env = {**os.environ, 'MOCK_CALLS': str(calls)}
        script = f'''set -euo pipefail
source "{auth}"
source "{helper}"
m1b_generation_as "$1" processor "$2" offset
m1b_generation_as "$1" ingestor "$2" producer > "$3"
m1b_generation_as "$1" processor "$2" offset
m1b_generation_as "$1" processor "$2" processor
'''
        ack = self.d/'ack'
        result = subprocess.run(['bash', '-c', script, 'bash', str(root), str(mock), str(ack)],
                                env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(ack.read_text(), 'acknowledged partition=0 offset=1\n')
        observed = [line.split() for line in calls.read_text().splitlines()]
        self.assertEqual([line[:2] for line in observed],
                         [['offset','processor'], ['producer','ingestor'],
                          ['offset','processor'], ['processor','processor']])
        for command, principal, password_file in observed:
            self.assertEqual(password_file, str(root/'creds'/f'{principal}.password'))
        calls.write_text('')
        ack.unlink()
        failed = subprocess.run(['bash', '-c', script, 'bash', str(root), str(mock), str(ack)],
                                env={**env, 'MOCK_FAIL_PRODUCER': '1'}, capture_output=True, text=True)
        self.assertEqual(failed.returncode, 17)
        self.assertEqual(ack.read_text(), '')
        self.assertEqual([line.split()[0] for line in calls.read_text().splitlines()],
                         ['offset', 'producer'])

    def test_forged_source_requires_preserved_authorized_payload(self):
        source = write_inputs(self.d, 'generation', int(time.time()))['input.json']
        payload = {**source, 'tenant_id':'tenant-a',
                   'payload_hash': semantic_hash(source, 'tenant-a')}
        self.write('forged-source.json', json.dumps(payload) + '\n')
        validate_forged_source(self.d)
        payload['value'] = 99
        self.write('forged-source.json', json.dumps(payload) + '\n')
        with self.assertRaises(AssertionError): validate_forged_source(self.d)
        self.write('forged-source.json', '')
        with self.assertRaises(ValueError): validate_forged_source(self.d)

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
