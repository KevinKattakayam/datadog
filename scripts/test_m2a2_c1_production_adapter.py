import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from m2a2_c1_fixture import FixtureFailure, ProductionAdapter, _redact_diagnostic, run_fixture


class Clock:
    def __init__(self): self.value=1.0
    def __call__(self): return self.value
    def sleep(self, delay): self.value += delay


class ProductionAdapterBindingTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.base=Path(self.tmp.name); self.task=self.base/'task';self.task.mkdir()
        self.evidence=self.base/'evidence';self.evidence.mkdir()
        self.args=SimpleNamespace(command_timeout=10,request_timeout=1,ingestor='/bin/true',processor='/bin/true',
          topicid='/bin/true',kafkaready='/bin/true',groupoffset='/bin/true',rawobserver='/bin/true',reducer='/bin/true',
          readiness_seconds=5,drain_seconds=30,source_revision='a'*40,timestamp=1700000000,
          manifest_config=ROOT/'scripts/m2a2_c1_manifest_config.json')
        self.adapter=ProductionAdapter(self.args);self.adapter.task_id='m2a2-c1-steady-ci.Abc123'
        self.adapter.task_root=self.task;self.adapter.evidence=self.evidence;self.adapter.arm='steady'
        self.calls=[]
        def helper(fn,*args,**kw):
            self.calls.append((fn,args))
            if fn=='c1_wait_drain':
                (self.evidence/'drain-result.json').write_text(json.dumps({'drained':True,'final_frontiers':[]}))
            if fn=='c1_capture_evidence':
                (self.evidence/'topic-generation.txt').write_text('kafka-id:'+('0'*32)+'\n')
                (self.evidence/'broker-records.jsonl').write_text('{"partition":0,"offset":0}\n')
        self.adapter._helper=Mock(side_effect=helper)
        (self.task/'api.header').write_text('Authorization: Bearer fake-token\n')

    def test_methods_bind_registered_helper_sequence_and_exact_arguments(self):
        manifest={'run':'Abc123','records':[]}
        name=self.adapter.write_manifest(self.evidence,manifest)
        saved=json.loads((self.evidence/'manifest.json').read_text())
        self.assertEqual(name,'manifest.json')
        self.assertEqual(saved['task_id'],self.adapter.task_id)
        self.assertEqual(saved['arm'],'steady')
        self.assertTrue((self.evidence/'registered-manifest-config.json').is_file())
        task=SimpleNamespace(task_id=self.adapter.task_id,root=self.task)
        self.adapter.start_services(task)
        self.adapter.wait_ready(task,45)
        self.adapter.start_clients(task)
        self.adapter.start_sampler(task,900)
        funcs=[x[0] for x in self.calls]
        self.assertEqual(funcs,['c1_preflight_adapter','c1_validate_binary','c1_validate_binary',
          'c1_start_services','c1_initialize_services','c1_wait_services','c1_start_ingestor',
          'c1_start_processor','c1_wait_http_ready','c1_wait_http_ready','c1_start_sampler'])
        self.assertEqual(self.calls[0][1][0],self.adapter.task_id)
        self.assertEqual(self.calls[3][1],(self.adapter.task_id,self.task))
        self.assertEqual(self.calls[4][1],(self.adapter.task_id,self.task,self.evidence,self.args.topicid))
        self.assertIn('http://127.0.0.1:18080/ready',self.calls[8][1])
        self.assertIn('http://127.0.0.1:19194/ready',self.calls[9][1])
        self.assertEqual(self.calls[-1][1][-1],900)

    def test_helper_enables_bounded_bad_credential_probe_without_password_arguments(self):
        process=Mock();process.communicate.return_value=("","");process.returncode=0
        del self.adapter._helper
        with patch('m2a2_c1_fixture.subprocess.Popen',return_value=process) as popen:
            self.adapter._helper('c1_wait_services',self.adapter.task_id,90)
        kwargs=popen.call_args.kwargs
        self.assertEqual(kwargs['env']['C1_READINESS_BIN'],'/bin/true')
        self.assertEqual(kwargs['env']['C1_READINESS_AUTH_NEGATIVE_TEST'],'1')
        args=popen.call_args.args[0]
        self.assertNotIn('KAFKA_SASL_PASSWORD',args)

    def test_receipts_drain_capture_and_cleanup_bind_evidence_helpers(self):
        receipts={'version':1,'arm':'steady','window_seconds':80,'start_monotonic':1.0,'receipts':[]}
        # Helper accepts the detailed scheduler package; its validator checks the full 1,600 rows.
        (self.task/'offer-receipts.json').touch()
        self.adapter.write_receipts(self.evidence,receipts)
        self.assertEqual(self.calls[-1][0],'c1_write_offer_receipts')
        self.assertEqual(self.calls[-1][1][0:2],(self.adapter.task_id,self.task))
        self.adapter.drain(SimpleNamespace(task_id=self.adapter.task_id,root=self.task),30)
        self.assertEqual(self.calls[-1][0],'c1_wait_drain')
        self.assertEqual(self.calls[-1][1][-2:],(1600,30))
        self.adapter.capture(SimpleNamespace(task_id=self.adapter.task_id,root=self.task),self.evidence)
        self.assertEqual(self.calls[-1][0],'c1_capture_evidence')
        self.assertEqual(self.calls[-1][1][-1],self.args.source_revision)

    def test_cli_requires_every_production_binary_and_registered_config(self):
        result=subprocess.run([sys.executable,str(ROOT/'scripts/m2a2_c1_fixture.py'),'steady','Abc123'],
                              cwd=ROOT,capture_output=True,text=True)
        self.assertEqual(result.returncode,2)
        self.assertIn('--task-namespace',result.stderr)
        self.assertNotIn('injected task-owned',result.stderr)

    def test_real_outcome_writer_accepts_path_manifest_config_and_preserves_digest(self):
        outcome={'version':1,'task_id':self.adapter.task_id,'arm':'steady','status':'PASS',
                 'cleanup':'PASS','fixture_exit_code':0,'stages':[]}
        self.adapter.write_outcome(self.evidence,outcome)
        saved=json.loads((self.evidence/'outcome.json').read_text())
        self.assertEqual(saved['status'],'PASS')
        self.assertEqual(set(saved['harness_sha256']),{
            'scripts/m2a2_c1_fixture.py','scripts/m2a2_c1_schedule.py',
            'scripts/m2a2_c1_infra.sh','scripts/m2_resource_sample.py',
            'ingestor/cmd/kafkaready/main.go',
            'scripts/m2_resource_evidence.py','scripts/run_bounded.py',
            'scripts/resource_preflight.py','scripts/m2a2_c1_manifest_config.json',
            'scripts/m2a2_c1_workflow_gate.py','scripts/m2a2_c1_process_cleanup.py',
            'scripts/m2a2_c1_container_cleanup.py'})
        import hashlib
        self.assertEqual(saved['harness_sha256']['scripts/m2a2_c1_manifest_config.json'],
                         hashlib.sha256(self.args.manifest_config.read_bytes()).hexdigest())
        self.assertTrue(all(type(key) is str for key in saved['harness_sha256']))

    def test_real_outcome_writer_retains_successful_fixture_completion(self):
        clock=Clock()
        self.adapter.admit=Mock(return_value={'admitted':True,'profile':'m2a2-c1'})
        self.adapter.write_manifest=Mock(side_effect=self.adapter.write_manifest)
        self.adapter.create_task=Mock(return_value=SimpleNamespace(task_id=self.adapter.task_id,root=self.task))
        self.adapter.start_services=Mock();self.adapter.wait_ready=Mock(return_value=True)
        self.adapter.start_clients=Mock();self.adapter.start_sampler=Mock();self.adapter.stop_sampler=Mock()
        self.adapter.send=Mock(return_value={'status':202,'body':'{"accepted":1}'})
        self.adapter.write_receipts=Mock(return_value='offer-receipts.json')
        self.adapter.drain=Mock(return_value={'drained':True,'frontiers':{'committed':1600,'end':1600}})
        self.adapter.capture=Mock(return_value={'topic_generation':'kafka-id:'+('0'*32),'partition_count':1,
                                               'coordinates':[{'partition':0,'offset':0}]})
        self.adapter.cleanup=Mock()
        result=run_fixture('steady','Abc123',int(time.time()),self.evidence,self.adapter,
                           clock=clock,sleep=clock.sleep)
        saved=json.loads((self.evidence/'outcome.json').read_text())
        self.assertEqual(result['status'],'FIXTURE_COMPLETE_UNRECONCILED')
        self.assertEqual(saved['status'],'FIXTURE_COMPLETE_UNRECONCILED')
        self.assertEqual(saved['fixture_exit_code'],0)

    def test_real_outcome_writer_retains_failure_and_cleanup_after_path_config_run(self):
        clock=Clock()
        self.adapter.admit=Mock(return_value={'admitted':True,'profile':'m2a2-c1'})
        self.adapter.create_task=Mock(return_value=SimpleNamespace(task_id=self.adapter.task_id,root=self.task))
        self.adapter.start_services=Mock(side_effect=FixtureFailure('c1_initialize_services failed (1): authorization'))
        self.adapter.cleanup=Mock()
        with self.assertRaises(FixtureFailure):
            run_fixture('steady','Abc123',int(time.time()),self.evidence,self.adapter,
                        clock=clock,sleep=clock.sleep)
        saved=json.loads((self.evidence/'outcome.json').read_text())
        self.assertEqual(saved['status'],'FAIL')
        self.assertEqual(saved['failed_stage'],'services')
        self.assertIn('c1_initialize_services failed',saved['message'])
        self.assertEqual(saved['cleanup'],'PASS')
        self.assertEqual(saved['harness_sha256']['scripts/m2a2_c1_manifest_config.json'],
                         __import__('hashlib').sha256(self.args.manifest_config.read_bytes()).hexdigest())

    def test_helper_diagnostics_redact_inline_credentials_and_remain_bounded(self):
        diagnostic='password=hunter2 api_key=abc123 token:secret sasl.jaas.config=private config'
        safe=_redact_diagnostic(diagnostic)
        self.assertNotIn('hunter2',safe)
        self.assertNotIn('abc123',safe)
        self.assertNotIn('secret',safe)
        self.assertLessEqual(len(_redact_diagnostic('x'*10000)),4096)


if __name__=='__main__': unittest.main()
