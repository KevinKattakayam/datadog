"""Host-only C5 boundary parser and package tests; real broker proof is hosted."""

from contextlib import contextmanager
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).parent))
from m1c_broker_capture import TASK, parse_log_end, parse_offset, stopped_status
from m1c_snapshot_export import CaptureError, capture, verify
from test_m1c_snapshot_export import Scanner
from test_m1c_reference import attempt


class Guard:
    def __init__(self, before, after=None, *, stopped=True):
        self.observations = [before, before if after is None else after]
        self.calls = 0
        self.stopped = stopped

    def verify(self):
        if not self.stopped:
            raise CaptureError('processor quiet point unverified')
        return {'kind':'broker-quiet-v1','processor_group_stopped':True}

    @contextmanager
    def hold(self):
        yield self.verify()

    def frontiers(self):
        self.verify()
        index=min(self.calls,1); self.calls+=1
        return copy.deepcopy(self.observations[index])


def frontier(generation='g1', commit=0, end=2):
    return {'source_topic':'raw','source_generation':generation,'generation_known':1,
            'source_partition':0,'committed_next_offset':commit,'log_end_next_offset':end}


class BrokerCaptureTests(unittest.TestCase):
    def test_task_namespace_allows_only_registered_capture_modes(self):
        for task in ("m1c-c5-ci.Abc123", "m2a2-s0-ci.Abc123", "m2a2-s1-ci.Abc123",
                     "m2a2-c1-steady-ci.Abc123", "m2a2-c1-burst-ci.XyZ789",
                     "m2a2-core-c2a-ci.Abc123", "m2a2-core-c2b-ci.XyZ789",
                     "m2a2-core-c3-ci.Ab12Cd", "m2a2-core-c4-ci.Z9x7Qw"):
            self.assertIsNotNone(TASK.fullmatch(task), task)
        for task in ("m2a2-c1-other-ci.Abc123", "m2a2-c1-steady-ci.Abc12/",
                     "m2a2-c1-steady-ci.Abc123-extra", "m2a2-core-c5-ci.Abc123",
                     "m2a2-core-c2d-ci.Abc123", "m2a2-core-c2a-ci.Abc12",
                     "m2a2-core-c2a-ci.Abc1234", "m2a2-core-c2a-prod.Abc123",
                     "m2a2-core-c2a-ci.Abc12/"):
            self.assertIsNone(TASK.fullmatch(task), task)

    def test_authenticated_offset_and_log_end_require_exact_evidence(self):
        row={'group':'g','topic':'raw','partition':0,'status':'absent','offset':-1}
        self.assertEqual(parse_offset(json.dumps(row).encode(),'g','raw',0),-1)
        row.update(status='committed',offset=1)
        self.assertEqual(parse_offset(json.dumps(row).encode(),'g','raw',0),1)
        for changed in ({**row,'topic':'other'},{**row,'status':'absent'},
                        {**row,'offset':-1},{**row,'partition':1}):
            with self.assertRaises(CaptureError):
                parse_offset(json.dumps(changed).encode(),'g','raw',0)
        self.assertEqual(parse_log_end(b'raw:1:4\nraw:0:2\n','raw'),[(0,2),(1,4)])
        for raw in (b'',b'raw:0:2\nraw:0:2\n',b'other:0:2\n',b'raw:0:x\n'):
            with self.assertRaises(CaptureError): parse_log_end(raw,'raw')

    def test_stopped_status_rejects_boolean_and_active_group(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'status.json'
            path.write_text(json.dumps({'monitor_pid':99999999,'group_id':99999999,'group_stopped':True}))
            self.assertTrue(stopped_status(path)['group_stopped'])
            for state in ({'monitor_pid':1,'group_id':1,'group_stopped':False},
                          {'monitor_pid':'1','group_id':1,'group_stopped':True},{}):
                path.write_text(json.dumps(state))
                with self.assertRaises(CaptureError): stopped_status(path)

    def test_broker_manifest_seals_exact_membership_not_commit_frontier(self):
        row=attempt(1,offset=0)
        # C1 synthetic rows use generation g1; C5 requires a real UUID.
        generation='kafka-id:'+'a'*32
        row['source_generation']=generation
        row['source_topic']='raw'
        rows=[row]
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)/'exports'
            result=capture(Scanner(rows),Guard([frontier(generation,0,2)]),root,
                           ['tenant-a'],(0,3_600_000))
            manifest=verify(result)
            self.assertEqual(manifest['semantic']['physical_attempt_count'],1)
            self.assertEqual(manifest['semantic']['sources']['count'],1)
            self.assertEqual(manifest['semantic']['broker_frontiers'][0]['committed_next_offset'],0)
            self.assertEqual(manifest['semantic']['broker_frontiers'][0]['log_end_next_offset'],2)
            self.assertEqual(manifest['execution']['kind'],'broker-quiet-v1')

    def test_changed_generation_and_missing_frontier_fail_closed(self):
        row=attempt(1,offset=0)
        generation='kafka-id:'+'a'*32
        row['source_generation']=generation
        row['source_topic']='raw'
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)/'exports'
            for guard in (Guard([frontier(generation)], [frontier('kafka-id:'+'b'*32)]),
                          Guard([frontier(generation,0,0)]),Guard([]),Guard([frontier(generation)],stopped=False)):
                with self.assertRaises(CaptureError):
                    capture(Scanner([row]),guard,root,['tenant-a'],(0,3_600_000))
            self.assertFalse(list(root.glob('snapshot-*')))


if __name__=='__main__': unittest.main()
