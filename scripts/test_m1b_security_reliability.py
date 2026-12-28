"""Deterministic substitutes for security-fixture readiness and SQL framing."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'scripts'))
from m1b_ci_tls_offset_wait import classify as classify_offset, wait
from m1b_ci_tls_probe import classify as classify_probe
from m1b_ci_tenant_seed import seed


class SecurityReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m1b-security-reliability-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.status = self.root/'monitor.json'
        self.status.write_text(json.dumps({'monitor_pid':os.getpid(),
            'group_id':os.getpgid(os.getpid()),'group_stopped':False}))
        self.start = Path(f'/proc/{os.getpid()}/stat').read_text().split()[21]

    def offset_command(self, responses):
        script = self.root/'offset.py'; state = self.root/'calls'
        script.write_text('''import json,pathlib,sys
responses=json.loads(sys.argv[1]); state=pathlib.Path(sys.argv[2])
n=int(state.read_text()) if state.exists() else 0
state.write_text(str(n+1))
row=responses[min(n,len(responses)-1)]
print(row[1],file=sys.stderr if row[0] else sys.stdout)
sys.exit(row[0])
''')
        return [sys.executable,str(script),json.dumps(responses),str(state)],state

    def run_wait(self, responses, deadline=2):
        command,state=self.offset_command(responses)
        evidence=self.root/'attempts.jsonl'; output=self.root/'offset.json'
        count=wait(command,evidence,output,os.getpid(),self.start,self.status,
                   'group','topic',0,1,deadline)
        return count,[json.loads(x) for x in evidence.read_text().splitlines()],json.loads(output.read_text())

    def test_transient_coordinator_then_authenticated_frontier(self):
        good=json.dumps({'group':'group','topic':'topic','partition':0,'status':'committed','offset':1})
        count,attempts,row=self.run_wait([(1,'COORDINATOR_NOT_AVAILABLE: The coordinator is not available.'),(0,good)])
        self.assertEqual(count,2)
        self.assertEqual([x['classification'] for x in attempts],['transient_coordinator','expected'])
        self.assertEqual(row['offset'],1)

    def test_authorization_and_malformed_offset_fail_immediately(self):
        for response in ([(1,'GROUP_AUTHORIZATION_FAILED: Not authorized')],[(0,'')],[(0,'not json')]):
            with self.subTest(response=response):
                command,state=self.offset_command(response)
                state.unlink(missing_ok=True)
                with self.assertRaises(ValueError):
                    wait(command,self.root/'attempts.jsonl',self.root/'offset.json',os.getpid(),
                         self.start,self.status,'group','topic',0,1,2)
                self.assertEqual(state.read_text(),'1')

    def test_coordinator_retry_is_bounded_and_monitor_must_live(self):
        command,state=self.offset_command([(1,'COORDINATOR_NOT_AVAILABLE: The coordinator is not available.')])
        with self.assertRaises(TimeoutError):
            wait(command,self.root/'attempts.jsonl',self.root/'offset.json',os.getpid(),
                 self.start,self.status,'group','topic',0,1,.45)
        self.assertLessEqual(int(state.read_text()),4)
        self.status.write_text(json.dumps({'monitor_pid':999999,'group_id':os.getpgid(os.getpid()),'group_stopped':False}))
        with self.assertRaisesRegex(RuntimeError,'monitor unhealthy'):
            wait(command,self.root/'attempts.jsonl',self.root/'offset.json',os.getpid(),
                 self.start,self.status,'group','topic',0,1,2)

    def test_negative_probe_requires_diagnostic_and_rejects_resource_timeout(self):
        stopped={'monitor_pid':123,'group_id':456,'group_stopped':True}
        retry='Kafka SSL handshake failed: certificate verify failed\n'+json.dumps({'stop_reason':'timeout','exit_code':-15})
        self.assertEqual(classify_probe('rust-untrusted-ca',retry,stopped,124)['client_observation'],'bounded_retry')
        for text,reason in ((retry.replace('Kafka SSL handshake failed: certificate verify failed','broker unavailable'),'diagnostic'),
                            (retry.replace('"timeout"','"host reserve exhausted"'),'resource')):
            with self.subTest(reason=reason), self.assertRaises(ValueError):
                classify_probe('rust-untrusted-ca',text,stopped,124)
        with self.assertRaises(ValueError):
            classify_probe('go-plaintext-network','broker topic ID mode requires authenticated Kafka\n'+json.dumps({'stop_reason':None,'exit_code':1}),stopped,1)

    def test_artifact_plaintext_tls_alert_is_specific_and_lifecycle_verified(self):
        diagnostic=('connect kafka localhost:29096: invalid large response size 352518912 > limit '
                    '104857600; the first three bytes received appear to be a tls alert record for TLS v1.2; '
                    'is this a plaintext connection speaking to a tls endpoint?')
        log=diagnostic+'\n'+json.dumps({'stop_reason':None,'exit_code':1})
        status={'monitor_pid':123,'group_id':456,'group_stopped':True}
        verdict=classify_probe('go-plaintext-network',log,status,1)
        self.assertEqual(verdict['classification'],'plaintext-network')
        for bad, bad_status, rc in (
            ('connect kafka localhost:29096: connection refused',status,1),
            ('lookup broker: no such host',status,1),
            ('context deadline exceeded',status,124),
            ('host reserve exhausted',status,124),
            ('invalid Kafka security configuration',status,1),
            (diagnostic,{'monitor_pid':123,'group_id':456,'group_stopped':False},1),
            (diagnostic,{'group_stopped':True},1),
            (diagnostic,status,0),
        ):
            with self.subTest(bad=bad,bad_status=bad_status,rc=rc), self.assertRaises(ValueError):
                classify_probe('go-plaintext-network',bad+'\n'+json.dumps(
                    {'stop_reason': 'timeout' if rc==124 else None,'exit_code':-15 if rc==124 else rc}),
                    bad_status,rc)

    def test_tenant_seed_uses_one_statement_per_command_and_exact_membership(self):
        fake=self.root/'fake-clickhouse.py'; record=self.root/'queries.jsonl'
        fake.write_text('''import json,pathlib,sys
log=pathlib.Path(sys.argv[1]); sql=sys.argv[3]
with log.open('a') as out: out.write(json.dumps(sql)+'\\n')
if not sql.startswith('SELECT'): sys.exit(0)
if 'observability.alerts' in sql: names=('metric_name','host','value')
elif 'observability.metrics WHERE' in sql: names=('name','host','value')
else: names=('name','fixture_rows')
for tenant,host,value in (('alpha','host-a',1),('beta','host-b',2)):
    row={'tenant_id':tenant,names[0]:'security_fixture'}
    if __import__('os').getenv('BAD_SOURCE') and tenant=='beta' and 'observability.metrics WHERE' in sql: host='wrong-host'
    if len(names)==3: row.update({names[1]:host,names[2]:value})
    else: row['fixture_rows']='1'
    print(json.dumps(row))
''')
        evidence=self.root/'membership.json'
        seed([sys.executable,str(fake),str(record)],evidence)
        statements=[json.loads(line) for line in record.read_text().splitlines()]
        inserts=[s for s in statements if s.startswith('INSERT')]
        self.assertEqual(len(inserts),4)
        self.assertTrue(all(' SELECT ' in s and 'VALUES' not in s and ';' not in s for s in inserts))
        self.assertEqual({r['tenant_id'] for r in json.loads(evidence.read_text())['metrics']},{'alpha','beta'})
        evidence.unlink()
        with mock.patch.dict(os.environ, {'BAD_SOURCE':'1'}), self.assertRaisesRegex(ValueError,'source membership'):
            seed([sys.executable,str(fake),str(record)],evidence)
        self.assertFalse(evidence.exists())


if __name__ == '__main__': unittest.main()
