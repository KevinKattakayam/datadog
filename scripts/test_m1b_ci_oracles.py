"""Host-only synthetic evidence checks for the three distributed fixtures."""
import base64
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from m1b_ci_offset_evidence import check as check_offset
from m1b_ci_rebalance_oracle import transfer
from m1b_ci_compat_oracle import check_dlq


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
        self.write('processor-old.txt', 'partitions assigned partitions=[0, 1]\npartitions revoked partitions=[]\n')
        self.write('processor-new.txt', 'partitions assigned partitions=[1]\n')
        self.write('group-members.txt', 't(0)\nt(1)\n')
        with self.assertRaises(AssertionError): transfer(self.d, 't')
        self.write('processor-old.txt', 'partitions assigned partitions=[0, 1]\npartitions revoked partitions=[0]\n')
        with self.assertRaises(AssertionError): transfer(self.d, 't')
        self.write('processor-new.txt', 'partitions assigned partitions=[0]\n')
        self.assertEqual(transfer(self.d, 't'), {0})
        self.write('group-members.txt', 't(0)\nt(0)\n')
        with self.assertRaises(AssertionError): transfer(self.d, 't')

    def test_compat_fixture_filenames_and_exact_dlq_bytes(self):
        # Static contract: the writer and oracle must agree on the two exact filenames.
        fixture = (pathlib.Path(__file__).parent/'m1b_ci_compat.sh').read_text()
        oracle = (pathlib.Path(__file__).parent/'m1b_ci_compat_oracle.py').read_text()
        for name in ('input-legacy-client.json','input-v2-client.json'):
            self.assertIn(name, fixture)
            self.assertIn(name.replace('input-', ''), oracle)
        self.assertNotIn('/task/creds/processor.properties --group "$group.dlq"', fixture)
        self.assertIn('m1b_auth_client "$task_dir" admin', fixture)
        self.assertIn('base64.b64decode', oracle)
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
