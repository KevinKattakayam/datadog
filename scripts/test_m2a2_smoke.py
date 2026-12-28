"""Host-only M2A-2 smoke contract tests; no broker or ClickHouse is claimed."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).parent))
from m2a2_smoke_fixture import generate, disposition, semantic_hash
from m2a2_smoke_oracle import reconcile
from m2a2_smoke_measure import evaluate
from m2a2_response_hold import HoldServer
from m2a2_evidence_cap import check
from m2a2_fallback_cleanup import cleanup
from m1c_broker_capture import TASK
from m2_resource_sample import TASK_ID
from test_m2_resource_sample import observation


class SmokeTests(unittest.TestCase):
    def test_fixture_completion_handoff_is_distinct_and_precedes_sampler_stop(self):
        root = Path(__file__).resolve().parents[1]
        lifecycle = (root/'scripts/m2a2_ci_smoke.sh').read_text()
        workflow = (root/'.github/workflows/m2a2-core-rehearsal.yml').read_text()
        staged = 'date +%s%N > "$evidence_dir/staged-finished-unix-ns.txt"'
        completed = 'date +%s%N > "$evidence_dir/../fixture-finished-unix-ns.txt"'
        oracle = 'python3 scripts/m2a2_smoke_oracle.py'
        self.assertIn(staged, lifecycle)
        self.assertIn(completed, lifecycle)
        s1_block = lifecycle.index('if [[ "$mode" == s1 ]]')
        s1_processor = lifecycle.index('start_processor smoke', s1_block)
        self.assertLess(lifecycle.index(staged), s1_processor)
        self.assertLess(lifecycle.index(oracle), lifecycle.index(completed))
        smoke_run = workflow.index('bash scripts/m1c_ci_broker_rollup.sh')
        sampler_stop = workflow.index('touch "$dir/stop-sampler"', smoke_run)
        sampler_wait = workflow.index('wait "$sampler"', sampler_stop)
        measurement = workflow.index('scripts/m2a2_smoke_measure.py', sampler_wait)
        self.assertLess(smoke_run, sampler_stop)
        self.assertLess(sampler_stop, sampler_wait)
        self.assertLess(sampler_wait, measurement)

    def test_fallback_cleanup_rejects_unrelated_task(self):
        with tempfile.TemporaryDirectory() as name:
            with self.assertRaises(ValueError): cleanup('devsync-db-1',Path(name))

    def test_manifest_semantic_hash_matches_frozen_cross_language_vectors(self):
        vectors=json.loads((Path(__file__).parent.parent/'contracts/scalar-v2-golden.json').read_text())
        for item in vectors:
            event=item['envelope']
            self.assertEqual(semantic_hash(event,event['tenant_id']),item['hash'])

    def test_oracle_rejects_missing_acknowledged_member(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name)
            manifest=generate('s0','ABC123',1_000_000,now=1_000_000)
            (root/'smoke-manifest.json').write_text(json.dumps(manifest))
            (root/'receipts.json').write_text(json.dumps({'receipts':[
                {'event_id':r['event_id'],'outcome':'acknowledged'} for r in manifest['records'][:-1]]}))
            with self.assertRaisesRegex(ValueError, 'population|acknowledged'):
                reconcile(root,root/'missing-snapshot',root/'missing-rebuild','topic','generation')

    def test_seeded_s0_exact_shapes_and_identity(self):
        first = generate('s0', 'ABC123', 1_000_000, now=1_000_000)
        self.assertEqual(first, generate('s0', 'ABC123', 1_000_000, now=1_000_000))
        self.assertEqual(first['count'], 96)
        self.assertEqual(len({r['event_id'] for r in first['records']}), 96)
        self.assertEqual([len(json.loads(r['body'])['tags'].get('shape', '')) for r in first['records']],
                         [0]*32+[64]*32+[192]*32)

    def test_seeded_s1_serialized_bound(self):
        data = generate('s1', 'ABC123', 1_000_000, now=1_000_000)
        self.assertEqual(data['count'], 1024)
        self.assertLessEqual(data['serialized_bytes'], 2 << 20)
        self.assertEqual(data['serialized_bytes'], sum(r['bytes'] for r in data['records']))
        self.assertTrue(all(len(json.loads(r['body'])['tags']) == 8 for r in data['records']))

    def test_expired_and_invalid_identity(self):
        for run, stamp in [('ABC123', 1), ('bad/path', 1_000_000)]:
            with self.subTest(run=run, stamp=stamp), self.assertRaises(ValueError):
                generate('s0', run, stamp, now=1_000_000)

    def test_partial_and_ambiguous_acknowledgement(self):
        body = json.dumps({'accepted':1,'rejected':1,'skipped':0,
                           'errors':[{'index':1,'retryable':True}]})
        self.assertEqual(disposition(207, body, 2), ['acknowledged','retryable'])
        self.assertEqual(disposition(None, None, 2), ['ambiguous','ambiguous'])
        self.assertEqual(disposition(207, '{}', 2), ['ambiguous','ambiguous'])
        self.assertEqual(disposition(500, '{"accepted":1}', 1), ['ambiguous'])

    def test_task_namespace_is_narrow(self):
        for task in ('m1c-c5-ci.ABC123','m2a2-s0-ci.ABC123','m2a2-s1-ci.ABC123'):
            self.assertIsNotNone(TASK.fullmatch(task))
            self.assertIsNotNone(TASK_ID.fullmatch(task))
        for task in ('m2a2-s2-ci.ABC123','m2a2-s0-ci../etc','other-ci.ABC123'):
            self.assertIsNone(TASK.fullmatch(task))
            self.assertIsNone(TASK_ID.fullmatch(task))

    def test_measurement_distinct_generations_and_positive_queue(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); fixture=root/'fixture'; fixture.mkdir()
            (fixture/'assertions.json').write_text('{"status":"PASS","mode":"s1"}')
            (fixture/'exits.txt').write_text('fixture_exit=0 host_cleanup_exit=0 docker_cleanup_exit=0\n')
            one = observation(); two = observation()
            for row in (one,two): row['groups'][0]['cgroup']['memory_events']['oom_kill']=0
            two['observed_unix_ns'] = 110_000_000_100
            two['metrics_scrape_unix_ns'] = 110_000_000_000
            two['metrics'] = [line.replace('unix_seconds{role="consumer"} 95',
                                           'unix_seconds{role="consumer"} 105')
                              .replace('unix_seconds{role="consumer"} 96',
                                       'unix_seconds{role="consumer"} 106')
                              for line in two['metrics']]
            (root/'samples.jsonl').write_text(json.dumps(one)+'\n'+json.dumps(two)+'\n')
            (root/'sampler-status.json').write_text(json.dumps({'reason':'stop_file','samples':2,
                'error_type':None,'ended_unix_ns':111_000_000_000}))
            (root/'fixture-finished-unix-ns.txt').write_text('110000000000\n')
            (fixture/'active-start-unix-ns.txt').write_text('90000000000\n')
            (fixture/'staged-finished-unix-ns.txt').write_text('80000000000\n')
            (fixture/'receipts.json').write_text(json.dumps({'receipts':[
                {'offered_monotonic_ns':1_000_000_000+i*125_000_000}
                for i in range(1024)]}))
            (fixture/'hold.jsonl').write_text(json.dumps({'selected':True,'upstream_status':200,
                'upstream_complete_unix_ns':1,'release_unix_ns':2})+'\n')
            (fixture/'hold-frontier.json').write_text('{"status":"absent","offset":-1}')
            self.assertEqual(evaluate(root,'s1')['status'], 'PASS')
            (root/'fixture-finished-unix-ns.txt').unlink()
            with self.assertRaises(FileNotFoundError):
                evaluate(root, 's1')
            (root/'fixture-finished-unix-ns.txt').write_text('110000000000\n')
            (root/'sampler-status.json').write_text(json.dumps({'reason':'stop_file','samples':2,
                'error_type':None,'ended_unix_ns':110_000_000_000}))
            with self.assertRaisesRegex(ValueError, 'sampler lifecycle'):
                evaluate(root, 's1')
            (root/'sampler-status.json').write_text(json.dumps({'reason':'stop_file','samples':2,
                'error_type':None,'ended_unix_ns':111_000_000_000}))
            zero = json.loads(json.dumps(one)); zero['metrics'] = [line.replace(
                'processor_native_queue_bytes{role="consumer"} 256',
                'processor_native_queue_bytes{role="consumer"} 0') for line in zero['metrics']]
            (root/'samples.jsonl').write_text(json.dumps(zero)+'\n'+json.dumps(two)+'\n')
            self.assertEqual(evaluate(root,'s1')['status'], 'PASS')
            (fixture/'staged-finished-unix-ns.txt').write_text('91000000000\n')
            with self.assertRaisesRegex(ValueError,'staged'):
                evaluate(root,'s1')
            (fixture/'staged-finished-unix-ns.txt').write_text('80000000000\n')
            (fixture/'exits.txt').write_text('fixture_exit=0 host_cleanup_exit=1 docker_cleanup_exit=0\n')
            with self.assertRaisesRegex(ValueError,'cleanup'):
                evaluate(root,'s1')
            (fixture/'exits.txt').write_text('fixture_exit=0 host_cleanup_exit=0 docker_cleanup_exit=0\n')
            two['metrics'] = one['metrics']
            (root/'samples.jsonl').write_text(json.dumps(one)+'\n'+json.dumps(two)+'\n')
            self.assertEqual(evaluate(root,'s1')['status'], 'INCONCLUSIVE')
            one['groups'][0]['rss_bytes'] = 0
            (root/'samples.jsonl').write_text(json.dumps(one)+'\n'+json.dumps(two)+'\n')
            with self.assertRaises(ValueError): evaluate(root,'s1')

    def test_response_hold_preserves_upstream_reply(self):
        class Upstream(BaseHTTPRequestHandler):
            calls = 0
            def log_message(self, *_): pass
            def do_POST(self):
                type(self).calls += 1
                body = self.rfile.read(int(self.headers['Content-Length']))
                self.send_response(200)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers(); self.wfile.write(body)
        with tempfile.TemporaryDirectory() as name:
            try:
                upstream = ThreadingHTTPServer(('127.0.0.1',0), Upstream)
            except PermissionError:
                self.skipTest('sandbox forbids local loopback listeners')
            uthread = threading.Thread(target=upstream.serve_forever, daemon=True); uthread.start()
            root=Path(name)
            proxy=HoldServer(0, upstream.server_port, root/'hold.jsonl', .02, root/'ready.json')
            pthread=threading.Thread(target=proxy.serve_forever, daemon=True); pthread.start()
            body=b'INSERT INTO metric_event_attempts_v2 FORMAT JSONEachRow\n{}\n'
            try:
                with urlopen(Request(f'http://127.0.0.1:{proxy.server_port}/', data=body),timeout=2) as reply:
                    self.assertEqual(reply.read(), body)
                event=json.loads((root/'hold.jsonl').read_text())
                self.assertEqual(Upstream.calls, 1)
                self.assertTrue(event['selected'])
                self.assertGreater(event['release_unix_ns'], event['upstream_complete_unix_ns'])
            finally:
                proxy.shutdown(); upstream.shutdown(); pthread.join(2); uthread.join(2)
                proxy.server_close(); upstream.server_close()

    def test_evidence_cap_rejects_oversize(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name)
            (root/'small').write_bytes(b'a')
            self.assertGreater(check(root,'s0'),0)
            (root/'large').write_bytes(bytes(range(256))*((21 << 20) // 256))
            with self.assertRaises(ValueError): check(root,'s0')


if __name__ == '__main__': unittest.main()
