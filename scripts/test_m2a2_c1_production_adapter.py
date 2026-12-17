import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from m2a2_c1_fixture import ProductionAdapter


class ProductionAdapterBindingTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.base=Path(self.tmp.name); self.task=self.base/'task';self.task.mkdir()
        self.evidence=self.base/'evidence';self.evidence.mkdir()
        self.args=SimpleNamespace(command_timeout=10,request_timeout=1,ingestor='/bin/true',processor='/bin/true',
          topicid='/bin/true',groupoffset='/bin/true',rawobserver='/bin/true',reducer='/bin/true',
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


if __name__=='__main__': unittest.main()
