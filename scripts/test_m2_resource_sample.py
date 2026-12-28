"""Host-only, synthetic regressions for M2 resource evidence and sampler."""
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).parent))
import m2_resource_sample as sampler
from m2_resource_evidence import evaluate, outage_record, process_and_cgroup


class Response:
    def __init__(self, body):
        self.body = io.BytesIO(body)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, n):
        return self.body.read(n)


def native(role, queue_bytes=0, generated=95, received=96, available=1):
    label = f'{{role="{role}"}}'
    return [f'processor_native_queue_sample_available{label} {available}',
            f'processor_native_queue_sample_unix_seconds{label} {generated}',
            f'processor_native_queue_callback_unix_seconds{label} {received}',
            f'processor_native_queue_callback_delay_seconds{label} {received-generated}',
            f'processor_native_queue_bytes{label} {queue_bytes}',
            f'processor_native_queue_records{label} 1']


def owned(category, current=100, peak=200, available=1):
    label = f'{{category="{category}"}}'
    return [f'processor_owned_estimate_available{label} {available}',
            f'processor_owned_estimate_bytes{label} {current}',
            f'processor_owned_estimate_peak_bytes{label} {peak}',
            f'processor_owned_estimate_samples_total{label} 2']


def observation():
    metrics = []
    for role in ('consumer', 'alerts', 'dlq'):
        metrics += native(role, queue_bytes=256 if role == 'consumer' else 0)
    for category in ('batch', 'detector', 'flush_clones'):
        metrics += owned(category)
    metrics += ['processor_logical_buffered_payload_peak_bytes 42',
                'processor_clickhouse_peak_inflight_requests 1',
                'processor_clickhouse_inflight_requests 0',
                'processor_clickhouse_requests_started_total 3',
                'processor_clickhouse_request_failures_total 0']
    return {'status': 'observed', 'observed_unix_ns': 100_000_000_100,
            'metrics_scrape_unix_ns': 100_000_000_000,
            'groups': [{'rss_bytes': 2048, 'cpu_seconds': 0.5,
                        'cgroup': {'memory_current': 4096, 'memory_peak': 8192,
                                   'memory_events': {'max': 0, 'oom': 0},
                                   'shared_with_sampler': True}}],
            'metrics': metrics}


def evidence(root, rows=None):
    fixture = root/'fixture'
    fixture.mkdir()
    (fixture/'assertions.json').write_text(json.dumps({
        'status': 'PASS', 'snapshot_a': 'a', 'snapshot_b': 'b',
        'checksum_a': 'c', 'checksum_b': 'd'}))
    (fixture/'exits.txt').write_text('fixture_exit=0 host_cleanup_exit=0 docker_cleanup_exit=0\n')
    rows = rows or [observation()]
    (root/'samples.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in rows))
    (root/'fixture-finished-unix-ns.txt').write_text('101000000000\n')
    (root/'sampler-status.json').write_text(json.dumps({
        'reason': 'stop_file', 'samples': len(rows), 'ended_unix_ns': 102000000000,
        'error_type': None})+'\n')
    return fixture


class ResourceSamplerTests(unittest.TestCase):
    def test_comparison_histograms_and_transition_labels_are_valid_resource_series(self):
        from m2_resource_evidence import series

        values = series([
            'processor_committed_batch_records_bucket{le="+Inf"} 4',
            'processor_ledger_write_duration_seconds_bucket{le="0.25"} 3',
            'processor_backpressure_transitions_total{action="pause"} 1',
            'processor_dlq_messages_total{reason="oversized_payload"} 0',
        ])
        self.assertEqual(values[("processor_backpressure_transitions_total", 'action="pause"')], 1)
        with self.assertRaisesRegex(ValueError, "unexpected resource metric labels"):
            series(['processor_backpressure_transitions_total{action="unexpected"} 1'])

    def test_core_experiment_task_namespace_uses_existing_sampler(self):
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/'task-id.txt'
            path.write_text('m2a2-core-c2a-ci.Ab12Cd\n')
            with patch.object(sampler,'metrics',return_value=[]):
                result=sampler.sample(path,'http://127.0.0.1:19194/metrics')
            self.assertEqual(result['status'],'waiting_for_processor')
            self.assertEqual(result['metrics'],[])

    def test_startup_observation_uses_docker_name_label_and_host_cgroup(self):
        task='m2a2-c1-steady-ci.Abc123'; name=task+'-kafka'
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); proc=root/'proc/123'; cg=root/'cgroup/docker'/('a'*64)
            proc.mkdir(parents=True);cg.mkdir(parents=True)
            (proc/'cgroup').write_text('0::/docker/'+('a'*64)+'\n')
            (cg/'cgroup.procs').write_text('123\n')
            for key,value in {'memory.current':'42','memory.max':'805306368',
                'memory.peak':'100','memory.events':'oom 1\noom_kill 1\n',
                'pids.current':'9','pids.max':'256','pids.events':'max 2\n',
                'memory.stat':'anon 30\nfile 12\n'}.items():
                (cg/key).write_text(value.rstrip('\n')+'\n')
            row={'Id':'a'*64,'Name':'/'+name,'Config':{'Labels':{'m1c.task':task}},
                 'State':{'Status':'running','Pid':123,'ExitCode':0,'OOMKilled':False},
                 'HostConfig':{'Memory':805306368,'PidsLimit':256}}
            def inspect(*_args,**_kwargs):
                return subprocess.CompletedProcess([],0,json.dumps([row]),'')
            actual=sampler.startup_container_observation(task,name,run=inspect,
                proc_root=root/'proc',cgroup_root=root/'cgroup')
            self.assertEqual(actual['status'],'observed')
            self.assertEqual(actual['cgroup']['memory_events']['oom_kill'],1)
            self.assertEqual(actual['cgroup']['pids_events']['max'],2)
            row['State']={'Status':'created','Pid':0}
            self.assertEqual(sampler.startup_container_observation(task,name,run=inspect,
                proc_root=root/'proc',cgroup_root=root/'cgroup')['status'],'unavailable')
            row['Name']='/unrelated'
            self.assertEqual(sampler.startup_container_observation(task,name,run=inspect,
                proc_root=root/'proc',cgroup_root=root/'cgroup')['status'],'identity_error')

    def test_startup_observation_rejects_reused_pid_and_missing_counters(self):
        task='m2a2-c1-steady-ci.Abc123'; name=task+'-kafka'
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); proc=root/'proc/123'; cg=root/'cgroup/docker'/('a'*64)
            proc.mkdir(parents=True);cg.mkdir(parents=True)
            row={'Id':'a'*64,'Name':'/'+name,'Config':{'Labels':{'m1c.task':task}},
                 'State':{'Status':'running','Pid':123},'HostConfig':{}}
            def inspect(*_a,**_k): return subprocess.CompletedProcess([],0,json.dumps([row]),'')
            (proc/'cgroup').write_text('0::/unrelated\n')
            self.assertEqual(sampler.startup_container_observation(task,name,run=inspect,
                proc_root=root/'proc',cgroup_root=root/'cgroup')['reason'],
                'cgroup_container_identity_mismatch')
            (proc/'cgroup').write_text('0::/docker/'+('a'*64)+'\n')
            (cg/'cgroup.procs').write_text('456\n')
            self.assertEqual(sampler.startup_container_observation(task,name,run=inspect,
                proc_root=root/'proc',cgroup_root=root/'cgroup')['reason'],
                'container_pid_not_in_cgroup')
            (cg/'cgroup.procs').write_text('123\n')
            missing=sampler.startup_container_observation(task,name,run=inspect,
                proc_root=root/'proc',cgroup_root=root/'cgroup')
            self.assertEqual(missing['status'],'unavailable')
            self.assertEqual(len(missing['counter_errors']),8)

    def test_startup_observation_keeps_zero_and_rejects_malformed_counter(self):
        task='m2a2-c1-burst-ci.Abc123'; name=task+'-kafka'
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); proc=root/'proc/7';cg=root/'cgroup'/('docker-'+('b'*64)+'.scope')
            proc.mkdir(parents=True);cg.mkdir(parents=True)
            (proc/'cgroup').write_text('0::/'+cg.name+'\n')
            (cg/'cgroup.procs').write_text('7\n')
            (cg/'memory.current').write_text('0\n')
            (cg/'pids.current').write_text('bad\n')
            row={'Id':'b'*64,'Name':'/'+name,'Config':{'Labels':{'m1c.task':task}},
                 'State':{'Status':'running','Pid':7},'HostConfig':{}}
            def inspect(*_a,**_k): return subprocess.CompletedProcess([],0,json.dumps([row]),'')
            result=sampler.startup_container_observation(task,name,run=inspect,
                proc_root=root/'proc',cgroup_root=root/'cgroup')
            self.assertEqual(result['status'],'partial')
            self.assertEqual(result['cgroup']['memory_current'],0)
            self.assertEqual(result['counter_errors']['pids.current'],'ValueError')

    def test_startup_exit_before_valid_sample_and_bounded_output(self):
        task='m2a2-c1-steady-ci.Abc123'; name=task+'-kafka'
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)
            status=sampler.run_startup_sampler(task,name,root/'exit.jsonl',root/'stop',
                root/'exit-status.json',observe=lambda *_: {'status':'container_exited',
                'container_id':'a'*64,'container_exit_code':137,'container_oom_killed':True},
                sleeper=lambda _:None)
            self.assertEqual(status['coverage_state'],'none')
            self.assertIsNone(status['last_valid_observation'])
            self.assertEqual(status['samples'],1)
            status=sampler.run_startup_sampler(task,name,root/'cap.jsonl',root/'stop',
                root/'cap-status.json',observe=lambda *_: {'status':'unavailable','detail':'x'*1_000_001},
                sleeper=lambda _:None)
            self.assertEqual(status['reason'],'evidence_cap')
            self.assertEqual((root/'cap.jsonl').stat().st_size,0)
            ticks=iter((0,0,2,2))
            status=sampler.run_startup_sampler(task,name,root/'deadline.jsonl',root/'stop',
                root/'deadline-status.json',clock=lambda:next(ticks),max_seconds=1)
            self.assertEqual(status['reason'],'deadline')
            self.assertEqual(status['coverage_state'],'none')

    def test_startup_retains_last_valid_counters_after_container_exit(self):
        task='m2a2-c1-steady-ci.Abc123'; name=task+'-kafka'
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)
            rows=iter(({'status':'observed','container_id':'a'*64,
                        'cgroup':{'memory_events':{'oom_kill':0},'pids_events':{'max':0}}},
                       {'status':'partial','container_id':'a'*64,
                        'cgroup':{'memory_events':{'oom_kill':1},'pids_events':{'max':2}}},
                       {'status':'container_exited','container_id':'a'*64,
                        'container_exit_code':137,'container_oom_killed':True}))
            status=sampler.run_startup_sampler(task,name,root/'out',root/'stop',root/'status',
                observe=lambda *_:next(rows),sleeper=lambda _:None)
            self.assertEqual(status['reason'],'container_exited')
            self.assertEqual(status['coverage_state'],'partial')
            self.assertEqual(status['first_valid_observation']['cgroup']['memory_events']['oom_kill'],0)
            self.assertEqual(status['last_valid_observation']['cgroup']['memory_events']['oom_kill'],1)
            self.assertEqual(status['last_valid_observation']['cgroup']['pids_events']['max'],2)

    def test_startup_sampler_rejects_container_replacement(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);ids=iter(('a'*64,'b'*64))
            def observe(*_): return {'status':'observed','container_id':next(ids),'cgroup':{}}
            status=sampler.run_startup_sampler('m2a2-c1-steady-ci.Abc123',
                'm2a2-c1-steady-ci.Abc123-kafka',root/'out',root/'stop',root/'status',
                observe=observe,sleeper=lambda _:None)
            self.assertEqual(status['reason'],'identity_changed')
            self.assertEqual(status['samples'],1)

    def test_startup_sampler_runs_without_processor_records_and_preserves_counter_changes(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); stop=root/'stop'
            rows=[{'status':'unavailable','reason':'container_not_yet_created'},
                  {'status':'observed','cgroup':{'memory_current':10,'memory_max':100,
                   'memory_peak':40,'memory_events':{'oom_kill':0},'pids_current':2,
                   'pids_max':20,'pids_events':{'max':0}}},
                  {'status':'observed','cgroup':{'memory_current':90,'memory_max':100,
                   'memory_peak':100,'memory_events':{'oom_kill':1},'pids_current':20,
                   'pids_max':20,'pids_events':{'max':1}}}]
            def observe(*_):
                row=rows.pop(0)
                if not rows: stop.touch()
                return row
            status=sampler.run_startup_sampler('m2a2-c1-steady-ci.Abc123',
                'm2a2-c1-steady-ci.Abc123-kafka',root/'startup.jsonl',stop,
                root/'status.json',observe=observe,sleeper=lambda _:None)
            self.assertEqual(status['reason'],'stop_file')
            self.assertEqual(status['valid_samples'],2)
            self.assertEqual(status['last_valid_observation']['cgroup']['memory_events']['oom_kill'],1)
            retained=[json.loads(x) for x in (root/'startup.jsonl').read_text().splitlines()]
            self.assertTrue(all(x['startup_diagnostic'] for x in retained))
            self.assertNotIn('metrics',retained[0])

    def test_startup_sampler_rejects_wrong_container_or_unbounded_interval(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)
            with self.assertRaises(ValueError):
                sampler.run_startup_sampler('m2a2-c1-steady-ci.Abc123','other',
                    root/'out',root/'stop',root/'status')
            with self.assertRaises(ValueError):
                sampler.run_startup_sampler('m2a2-c1-steady-ci.Abc123',
                    'm2a2-c1-steady-ci.Abc123-kafka',root/'out',root/'stop',root/'status',
                    interval_seconds=0)

    def test_c1_task_namespace_is_registered(self):
        self.assertTrue(sampler.TASK_ID.fullmatch('m2a2-c1-steady-ci.Abc123'))
        self.assertTrue(sampler.TASK_ID.fullmatch('m2a2-c1-burst-ci.Zyx987'))
        self.assertFalse(sampler.TASK_ID.fullmatch('m2a2-c1-other-ci.Abc123'))

    def test_outage_records_reject_ambiguous_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'m2-outage.txt'
            path.write_text('restarted_unix=123\ndatabase_ready=1\n')
            self.assertEqual(outage_record(path),
                             {'restarted_unix': '123', 'database_ready': '1'})
            for body in ('restarted_unix=123 database_ready=1\n',
                         'database_ready=1\ndatabase_ready=0\n',
                         'database_ready=1\nmalformed\n',
                         'database_ready=1 extra=2\n'):
                with self.subTest(body=body):
                    path.write_text(body)
                    with self.assertRaises(ValueError):
                        outage_record(path)

    def test_verified_group_disappearance_requires_monitor_and_terminal_leader(self):
        def stat(state, pgid, start):
            fields = [state] + ['0'] * 19
            fields[2], fields[19] = str(pgid), str(start)
            return fields
        with tempfile.TemporaryDirectory() as directory:
            status = Path(directory)/'processor-fault-status.json'
            status.write_text(json.dumps({'monitor_pid': 10, 'group_id': 20,
                                          'group_stopped': False}))
            with patch('m2_resource_sample.proc_group', return_value={'members': 0}), \
                 patch('m2_resource_sample.Path.read_bytes', return_value=(
                     b'python scripts/run_bounded.py --status-file ' + str(status).encode())):
                with patch('m2_resource_sample.proc_stat', side_effect=[stat('S', 10, 100), stat('Z', 20, 200)]):
                    self.assertTrue(sampler.group_disappeared(status, 10, 20, '100', '200'))
                with patch('m2_resource_sample.proc_stat', side_effect=[stat('S', 10, 101), stat('Z', 20, 200)]):
                    self.assertFalse(sampler.group_disappeared(status, 10, 20, '100', '200'))
                with patch('m2_resource_sample.proc_stat', side_effect=[stat('S', 10, 100), stat('S', 20, 200)]):
                    self.assertFalse(sampler.group_disappeared(status, 10, 20, '100', '200'))
                with patch('m2_resource_sample.proc_stat', side_effect=[stat('S', 10, 100), stat('Z', 20, 201)]):
                    self.assertFalse(sampler.group_disappeared(status, 10, 20, '100', '200'))
                status.write_text('{malformed')
                with patch('m2_resource_sample.proc_stat', return_value=stat('S', 10, 100)):
                    self.assertFalse(sampler.group_disappeared(status, 10, 20, '100', '200'))

    def test_disappeared_group_has_no_resource_or_metric_coverage(self):
        gone = observation()
        gone['groups'][0].update(members=0, rss_bytes=None, cpu_seconds=None,
                                 rss_unavailable_reason='group_disappeared', ownership_verified=True)
        self.assertEqual(process_and_cgroup(gone), [])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence(root, [observation(), gone])
            self.assertEqual(evaluate(root)['peak_sampled_group_rss_bytes'], 2048)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence(root, [gone])
            with self.assertRaisesRegex(ValueError, 'incomplete task'):
                evaluate(root)
        for key, value in [('ownership_verified', False), ('members', 1),
                           ('rss_bytes', 0), ('cpu_seconds', 0),
                           ('rss_unavailable_reason', 'unverified_group_disappearance')]:
            with self.subTest(key=key):
                changed = json.loads(json.dumps(gone))
                changed['groups'][0][key] = value
                with self.assertRaises(ValueError):
                    process_and_cgroup(changed)

    def test_zero_resident_exit_requires_same_pid_generation_and_terminal_state(self):
        def stat(state, start):
            return '1 (worker) ' + ' '.join([state] + ['0'] * 18 + [start])
        entry = MagicMock()
        with patch('m2_resource_sample.time.sleep'):
            (entry/'stat').read_text.side_effect = [stat('S', '42'), stat('Z', '42')]
            self.assertTrue(sampler.zero_resident_exit(entry, '42'))
            (entry/'stat').read_text.side_effect = [FileNotFoundError()]
            self.assertTrue(sampler.zero_resident_exit(entry, '42'))
            (entry/'stat').read_text.side_effect = [stat('Z', '99')]
            self.assertFalse(sampler.zero_resident_exit(entry, '42'))
            (entry/'stat').read_text.side_effect = [stat('S', '42')] * 3
            self.assertFalse(sampler.zero_resident_exit(entry, '42'))

    def test_exit_transition_never_becomes_zero_rss_or_metric_coverage(self):
        live = observation()
        exiting = observation()
        exiting['groups'][0].update(members=1, rss_bytes=None,
                                    rss_unavailable_reason='process_exit_transition',
                                    cpu_seconds=0.06)
        self.assertEqual(process_and_cgroup(exiting), [])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence(root, [live, exiting])
            self.assertEqual(evaluate(root)['peak_sampled_group_rss_bytes'], 2048)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence(root, [exiting])
            with self.assertRaisesRegex(ValueError, 'incomplete task'):
                evaluate(root)

    def test_malformed_process_and_cgroup_evidence_fails_closed(self):
        baseline = observation()
        for field, value in [('rss_bytes', 0), ('rss_bytes', -1),
                             ('rss_bytes', 'bad'), ('cpu_seconds', float('nan')),
                             ('cpu_seconds', -1), ('cpu_seconds', 'bad'),
                             ('cgroup', None)]:
            with self.subTest(field=field, value=value):
                row = json.loads(json.dumps(baseline))
                row['groups'][0][field] = value
                with self.assertRaises(ValueError):
                    process_and_cgroup(row)
        row = observation()
        row['groups'][0].update(members=1, rss_bytes=None,
                                rss_unavailable_reason='unverified_zero_resident')
        with self.assertRaisesRegex(ValueError, 'unverified'):
            process_and_cgroup(row)
        self.assertTrue(process_and_cgroup(baseline)[0][-1])

    def test_only_fixed_resource_series_are_retained(self):
        body = (b'# HELP ignored\nprocessor_native_queue_bytes{role="consumer"} 12\n'
                b'processor_owned_estimate_bytes{category="batch"} 42\n'
                b'processor_detector_series_tracked 8\n'
                b'processor_detector_series_capacity 100000\n'
                b'processor_detector_evictions_total 0\n'
                b'processor_messages_consumed_total{partition="7"} 9\n')
        with patch('m2_resource_sample.urlopen', return_value=Response(body)):
            self.assertEqual(sampler.metrics('http://127.0.0.1:19194/metrics'), [
                'processor_native_queue_bytes{role="consumer"} 12',
                'processor_owned_estimate_bytes{category="batch"} 42',
                'processor_detector_series_tracked 8',
                'processor_detector_series_capacity 100000',
                'processor_detector_evictions_total 0'])

    def test_sampler_filter_output_passes_evidence_evaluator_end_to_end(self):
        metric_lines = []
        for role in ('consumer', 'alerts', 'dlq'):
            metric_lines += native(role, queue_bytes=256 if role == 'consumer' else 0)
        for category in ('batch', 'detector', 'flush_clones'):
            metric_lines += owned(category)
        metric_lines += ['processor_logical_buffered_payload_peak_bytes 4242',
                         'processor_clickhouse_peak_inflight_requests 1',
                         'processor_clickhouse_inflight_requests 0',
                         'processor_clickhouse_requests_started_total 3',
                         'processor_clickhouse_request_failures_total 0']
        prom = ('# HELP ignored\n' + '\n'.join(metric_lines) + '\n'
                + 'processor_messages_consumed_total{partition="7"} 99\n').encode()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch('m2_resource_sample.urlopen', return_value=Response(prom)):
                filtered = sampler.metrics('http://127.0.0.1:19194/metrics')
            row = observation()
            row['metrics'] = filtered
            evidence(root, [row])
            result = evaluate(root)
            self.assertEqual(result['logical_payload_peak_bytes'], 4242)
            (root/'samples.jsonl').write_text(json.dumps({**row, 'metrics': [
                line for line in filtered if not line.startswith(
                    'processor_logical_buffered_payload_peak_bytes')]} )+'\n')
            with self.assertRaises(ValueError):
                evaluate(root)

    def test_outage_recovery_evidence_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = observation()
            row['metrics'] = [line.replace('processor_clickhouse_request_failures_total 0',
                                           'processor_clickhouse_request_failures_total 1')
                              for line in row['metrics']]
            fixture = evidence(root, [row])
            task = 'm1c-c5-ci.ABC123'
            topic, group, generation = task+'.raw', task+'.group', 'test-generation'
            (fixture/'task-id.txt').write_text(task+'\n')
            (fixture/'topic-generation.txt').write_text(generation+'\n')
            frontier = dict(group=group, topic=topic, partition=0, status='committed', offset=1)
            for name in ('before', 'during', 'before-replay', 'recovered'):
                value = {**frontier, 'offset': 2 if name == 'recovered' else 1}
                (fixture/f'm2-outage-frontier-{name}.json').write_text(json.dumps(value))
            status_path = fixture/'m2-outage-processor-stopped.json'
            status = dict(monitor_pid=100, group_id=101, group_stopped=True)
            status_path.write_text(json.dumps(status))
            outage = dict(failure_baseline=0, failure_after=1, stopped_unix=1,
                          restarted_unix=int(time.time()), task_id=task,
                          topic=topic, group=group, generation=generation, partition=0,
                          processor_label='baseline', baseline_monitor_pid=100,
                          processor_stopped=1, source_offset_1_attempts_after_outage=0,
                          database_ready=1, recovery_commit=2)
            def write_outage(values):
                (fixture/'m2-outage.txt').write_text(
                    ''.join(f'{key}={value}\n' for key, value in values.items()))
            # Execute the fixture's actual writer line, not a reconstructed
            # Python version of the restart/readiness record.
            write_outage({key: value for key, value in outage.items()
                          if key not in ('restarted_unix', 'database_ready')})
            writer = next(line for line in (Path(__file__).parent/'m1c_ci_broker_rollup.sh')
                          .read_text().splitlines() if "printf 'restarted_unix=" in line)
            before = int(time.time())
            subprocess.run(['bash', '-c', writer], check=True,
                           env={**os.environ, 'evidence_dir': str(fixture), 'ready': '1'})
            after = int(time.time())
            records = (fixture/'m2-outage.txt').read_text().splitlines()
            self.assertEqual(records[-1], 'database_ready=1')
            self.assertRegex(records[-2], r'^restarted_unix=[0-9]+$')
            self.assertLessEqual(before, int(records[-2].split('=', 1)[1]))
            self.assertLessEqual(int(records[-2].split('=', 1)[1]), after)
            shapes = {'a-one': (0, 0), 'a-retry': (0, 0), 'a-late-retry': (0, 0),
                      'a-two': (8, 128), 'a-conflict': (8, 128),
                      'a-four': (20, 256), 'b-one': (1, 64)}
            (fixture/'inputs').mkdir()
            for label, (count, width) in shapes.items():
                tags = {str(index): 'x'*width for index in range(count)}
                (fixture/'inputs'/f'{label}.json').write_text(json.dumps({'tags': tags}))
            self.assertEqual(evaluate(root, require_outage=True)['status'], 'PASS')
            for key, value in (('failure_after', 0), ('source_offset_1_attempts_after_outage', 1),
                               ('recovery_commit', None), ('generation', 'wrong'),
                               ('database_ready', 0), ('database_ready', None),
                               ('restarted_unix', None), ('restarted_unix', 0),
                               ('restarted_unix', -1), ('stopped_unix', None),
                               ('stopped_unix', int(time.time()) + 3600)):
                with self.subTest(key=key):
                    changed = dict(outage)
                    if value is None:
                        changed.pop(key)
                    else:
                        changed[key] = value
                    write_outage(changed)
                    with self.assertRaises(ValueError):
                        evaluate(root, require_outage=True)
            write_outage(outage)
            outage_path = fixture/'m2-outage.txt'
            for suffix in ('database_ready=1\n', 'database_ready=0\n',
                           'database_ready=1 extra=2\n', 'malformed\n'):
                with self.subTest(suffix=suffix):
                    write_outage(outage)
                    with outage_path.open('a') as output:
                        output.write(suffix)
                    with self.assertRaises(ValueError):
                        evaluate(root, require_outage=True)
            write_outage({key: value for key, value in outage.items()
                          if key != 'database_ready'})
            with outage_path.open('a') as output:
                output.write('restarted_unix=123 database_ready=1\n')
            with self.assertRaises(ValueError):
                evaluate(root, require_outage=True)
            write_outage(outage)
            for name, wrong_offset in (('during', 2), ('before-replay', 2), ('recovered', 1)):
                with self.subTest(frontier=name):
                    path = fixture/f'm2-outage-frontier-{name}.json'
                    original = path.read_text()
                    path.write_text(json.dumps({**frontier, 'offset': wrong_offset}))
                    with self.assertRaises(ValueError):
                        evaluate(root, require_outage=True)
                    path.write_text(original)
            status_path.write_text(json.dumps({**status, 'group_stopped': False}))
            with self.assertRaises(ValueError):
                evaluate(root, require_outage=True)

    def test_nonloopback_and_oversized_response_are_rejected(self):
        with self.assertRaises(ValueError):
            sampler.metrics('http://example.test/metrics')
        with patch('m2_resource_sample.urlopen', return_value=Response(b'x' * 524289)):
            with self.assertRaises(ValueError):
                sampler.metrics('http://localhost:19194/metrics')

    def test_absent_task_and_malformed_id_are_explicit(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'task-id.txt'
            self.assertEqual(sampler.sample(path, 'http://127.0.0.1:19194/metrics')['status'], 'waiting_for_task')
            path.write_text('../other-task')
            with self.assertRaises(ValueError):
                sampler.sample(path, 'http://127.0.0.1:19194/metrics')

    def test_sanitized_measurement_requires_verified_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = evidence(root)
            self.assertEqual(evaluate(root)['peak_sampled_group_rss_bytes'], 2048)
            (fixture/'exits.txt').write_text('fixture_exit=0 host_cleanup_exit=1 docker_cleanup_exit=0\n')
            with self.assertRaises(ValueError):
                evaluate(root)

    def test_stale_native_statistics_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = observation()
            row['metrics'] = native('consumer', queue_bytes=999999, generated=1,
                                    received=2) + [line for line in row['metrics']
                                                   if '{role="consumer"}' not in line]
            evidence(root, [row])
            with self.assertRaises(ValueError):
                evaluate(root)

    def test_split_availability_and_values_cannot_be_combined(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = observation()
            first['metrics'] = [line for line in first['metrics'] if not (
                line.startswith('processor_native_queue_bytes{role="consumer"}') or
                line.startswith('processor_owned_estimate_bytes{category="batch"}'))]
            second = observation()
            second['observed_unix_ns'] += 1_000_000_000
            second['metrics_scrape_unix_ns'] += 1_000_000_000
            second['metrics'] = [line.replace('sample_available{role="consumer"} 1',
                                              'sample_available{role="consumer"} 0')
                                 .replace('queue_bytes{role="consumer"} 256',
                                          'queue_bytes{role="consumer"} 999999')
                                 .replace('estimate_available{category="batch"} 1',
                                          'estimate_available{category="batch"} 0')
                                 .replace('estimate_bytes{category="batch"} 100',
                                          'estimate_bytes{category="batch"} 0')
                                 for line in second['metrics']]
            evidence(root, [first, second])
            with self.assertRaises(ValueError):
                evaluate(root)

    def test_stale_unavailable_value_does_not_inflate_valid_peak(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            valid = observation()
            stale = observation()
            stale['observed_unix_ns'] += 1_000_000_000
            stale['metrics_scrape_unix_ns'] += 1_000_000_000
            stale['metrics'] = native('consumer', queue_bytes=999999, generated=1,
                                      received=2) + [line for line in stale['metrics']
                                                     if '{role="consumer"}' not in line]
            evidence(root, [valid, stale])
            self.assertEqual(evaluate(root)['native_queue_peak_bytes']['consumer'], 256)

    def test_missing_and_duplicate_required_series_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = observation()
            row['metrics'] = [line for line in row['metrics'] if not line.startswith(
                'processor_native_queue_records{role="consumer"}')]
            evidence(root, [row])
            with self.assertRaises(ValueError):
                evaluate(root)
            row = observation()
            row['metrics'].append('processor_native_queue_bytes{role="consumer"} 999')
            (root/'samples.jsonl').write_text(json.dumps(row)+'\n')
            with self.assertRaises(ValueError):
                evaluate(root)

    def test_invalid_numeric_values_are_rejected(self):
        for bad in ('NaN', 'inf', '-1', 'not-a-number'):
            with self.subTest(bad=bad), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                row = observation()
                row['metrics'] = [line.replace('queue_bytes{role="consumer"} 256',
                                               f'queue_bytes{{role="consumer"}} {bad}')
                                  for line in row['metrics']]
                evidence(root, [row])
                with self.assertRaises(ValueError):
                    evaluate(root)

    def test_metrics_without_verified_task_group_do_not_establish_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = observation()
            row['status'] = 'waiting_for_processor'
            row['groups'] = []
            evidence(root, [row])
            with self.assertRaises(ValueError):
                evaluate(root)

    def test_clean_sampler_stop_records_completion(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stop = root/'stop'
            args = ['--task-id-file', str(root/'task'), '--output', str(root/'samples'),
                    '--stop-file', str(stop), '--status-file', str(root/'status'),
                    '--interval-seconds', '0.5', '--max-seconds', '1']
            def one_sample(*_):
                stop.touch()
                return {'status': 'waiting_for_task'}
            with patch('m2_resource_sample.sample', side_effect=one_sample), patch('m2_resource_sample.time.sleep'):
                self.assertEqual(sampler.main(args), 0)
            self.assertEqual(json.loads((root/'status').read_text())['reason'], 'stop_file')

    def test_sampler_deadline_exits_nonzero(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = ['--task-id-file', str(root/'task'), '--output', str(root/'samples'),
                    '--stop-file', str(root/'stop'), '--status-file', str(root/'status'),
                    '--interval-seconds', '0.5', '--max-seconds', '1']
            with patch('m2_resource_sample.sample', return_value={'status': 'waiting_for_task'}), \
                 patch('m2_resource_sample.time.sleep'), \
                 patch('m2_resource_sample.time.monotonic', side_effect=[0, 0, 2]):
                self.assertEqual(sampler.main(args), 124)
            self.assertEqual(json.loads((root/'status').read_text())['reason'], 'deadline')

    def test_incomplete_sampler_lifecycle_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence(root)
            status = json.loads((root/'sampler-status.json').read_text())
            status['reason'] = 'deadline'
            (root/'sampler-status.json').write_text(json.dumps(status))
            with self.assertRaises(ValueError):
                evaluate(root)
            status['reason'] = 'stop_file'
            status['ended_unix_ns'] = 100000000000
            (root/'sampler-status.json').write_text(json.dumps(status))
            with self.assertRaises(ValueError):
                evaluate(root)


if __name__ == '__main__':
    unittest.main()
