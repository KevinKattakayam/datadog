"""Host-only behavior checks for the focused M1B security fixtures."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
from m1b_ci_tls_oracle import check as tls_oracle
from m1b_ci_generation_oracle import semantic_hash
from m1b_ci_sanitize import sanitize


class SecurityFixtureTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m1b-security-test-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_ephemeral_certificate_trust_and_hostname(self):
        task, evidence = self.root / 'task', self.root / 'evidence'
        task.mkdir(); evidence.mkdir()
        result = subprocess.run(['bash', 'scripts/m1b_ci_tls_cert.sh', str(task), str(evidence)],
                                cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        cert = task / 'tls/server.crt'
        for ca, hostname, expected in ((task/'tls/ca.crt', 'localhost', 0),
                                       (task/'tls/ca.crt', '127.0.0.1', 1),
                                       (task/'tls/untrusted.crt', 'localhost', 1)):
            result = subprocess.run(['openssl', 'verify', '-CAfile', str(ca),
                                     '-verify_hostname', hostname, str(cert)], capture_output=True)
            self.assertEqual(result.returncode == 0, expected == 0)
        self.assertTrue((task/'broker-tls/server.p12').exists())
        self.assertEqual((task/'broker-tls/keystore.password').stat().st_mode & 0o007, 0)
        self.assertFalse(any('PRIVATE KEY' in p.read_text() for p in evidence.iterdir()))
        self.assertEqual((task/'tls/ca.key').stat().st_mode & 0o077, 0)

    def test_tenant_provisioning_emits_restrictive_sql_and_fails_closed(self):
        password = self.root/'password'
        password.write_text('synthetic-onetime-password\n')
        os.chmod(password, 0o600)
        fake = self.root/'fake-client.py'
        fake.write_text('''#!/usr/bin/env python3
import os,pathlib,sys
if '--query' in sys.argv: print(os.getenv('FAKE_EXISTS','0'))
elif '--multiquery' in sys.argv: pathlib.Path(sys.argv[1]).write_text(sys.stdin.read())
else: sys.exit(2)
''')
        os.chmod(fake, 0o700)
        sql_file = self.root/'sql'
        cmd = ['python3','infra/clickhouse/provision_tenant_reader.py','alpha',str(password),'--',str(fake),str(sql_file)]
        result = subprocess.run(cmd,cwd=ROOT,capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr)
        sql = sql_file.read_text()
        self.assertEqual(sql.count('AS RESTRICTIVE FOR SELECT USING tenant_id = \'alpha\''),5)
        self.assertEqual(sql.count('GRANT SELECT ON observability.'),5)
        self.assertNotIn('dlq_events',sql)
        self.assertNotIn('metric_event_attempts_v2',sql)
        self.assertNotIn('synthetic-onetime-password',sql)
        self.assertNotIn('observability.*',sql)
        existing = subprocess.run(cmd,cwd=ROOT,capture_output=True,text=True,env={**os.environ,'FAKE_EXISTS':'1'})
        self.assertNotEqual(existing.returncode,0)
        result = subprocess.run(cmd[:2]+['alpha;DROP',*cmd[3:]],cwd=ROOT,capture_output=True,text=True)
        self.assertNotEqual(result.returncode,0)
        os.chmod(password,0o644)
        result = subprocess.run(cmd,cwd=ROOT,capture_output=True,text=True)
        self.assertNotEqual(result.returncode,0)

    def test_tls_oracle_requires_exact_source_and_payload(self):
        d=self.root
        payload={'schema_version':2,'name':'m1b.tls','value':3,'unit':'count','tags':{'scope':'tls'},
                 'timestamp':1797000000,'host':'tls-host','event_id':'event:tls','tenant_id':'forged'}
        (d/'input.json').write_text(json.dumps(payload)+'\n')
        (d/'http-code.txt').write_text('202\n')
        stored=dict(payload,tenant_id='tenant-a',payload_hash=semantic_hash(payload,'tenant-a'))
        row={'tenant_id':'tenant-a','source_topic':'test.raw','source_generation':'kafka-id:'+'a'*32,
             'source_partition':0,'source_offset':0,'event_id':'event:tls',
             'payload_hash':stored['payload_hash'],'payload_json':json.dumps(stored)}
        effect={'tenant_id':'tenant-a','logical_key':'client:event:tls','source_records':1,
                'physical_writes':1,'canonical_payload_json':json.dumps(stored)}
        (d/'attempts.jsonl').write_text(json.dumps(row)+'\n')
        (d/'canonical.jsonl').write_text(json.dumps(effect)+'\n')
        tls_oracle(d,'test.raw','kafka-id:'+'a'*32)
        row['source_offset']=1
        (d/'attempts.jsonl').write_text(json.dumps(row)+'\n')
        with self.assertRaises(AssertionError): tls_oracle(d,'test.raw','kafka-id:'+'a'*32)

    def test_retained_diagnostics_redact_task_credentials(self):
        task, evidence = self.root/'task', self.root/'evidence'
        (task/'creds').mkdir(parents=True); (task/'tls').mkdir()
        evidence.mkdir()
        (task/'creds/ingestor.password').write_text('ephemeral-secret\n')
        (task/'tls/keystore.password').write_text('keystore-secret\n')
        (evidence/'readiness.txt').write_text('ephemeral-secret m1b_local_only\n')
        (evidence/'probe-bad.txt').write_text('keystore-secret m1b-local-test-key\n')
        (evidence/'private.txt').write_text('-----BEGIN PRIVATE KEY-----\nunsafe\n')
        sanitize(task,evidence)
        for path in evidence.iterdir():
            data=path.read_text()
            for secret in ('ephemeral-secret','keystore-secret','m1b_local_only','m1b-local-test-key','PRIVATE KEY-----'):
                self.assertNotIn(secret,data)
        self.assertIn('[redacted]',(evidence/'sanitized-diagnostics.txt').read_text())


if __name__ == '__main__': unittest.main()
