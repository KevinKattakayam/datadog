import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from m2a2_c1_fixture import FixtureFailure, run_fixture


class Clock:
    def __init__(self): self.value=1.0
    def __call__(self): return self.value
    def sleep(self, delay): self.value += delay


class C1FixtureTests(unittest.TestCase):
    def ops(self, *, admitted=True, ready=True, drained=True):
        clock=Clock(); events=[]
        o=SimpleNamespace(
            admit=Mock(return_value={"admitted":admitted,"profile":"m2a2-c1-calibration"}),
            write_manifest=Mock(side_effect=lambda root,m:(events.append(("manifest",m["population"])),"manifest.json")[1]),
            create_task=Mock(side_effect=lambda task,root:(events.append(("task",task)),SimpleNamespace(task_id=task))[1]),
            start_services=Mock(side_effect=lambda task:events.append(("services",task.task_id))),
            wait_ready=Mock(return_value=ready),
            start_clients=Mock(side_effect=lambda task:events.append(("clients",task.task_id))),
            send=Mock(return_value={"status":202,"body":"{\"accepted\":1}"}),
            write_receipts=Mock(side_effect=lambda root,r:(events.append(("receipts",len(r["receipts"]))),"receipts.json")[1]),
            drain=Mock(return_value={"drained":drained,"frontiers":{"committed":1600,"end":1600}}),
            capture=Mock(return_value={"broker":1600,"ledger":1600,"topic_generation":"uuid:test",
                                      "partition_count":1,"coordinates":[{"partition":0,"offset":0}]}),
            cleanup=Mock(side_effect=lambda task,timeout:events.append(("cleanup",task.task_id))),
            write_outcome=Mock(side_effect=lambda root,x:(root/"outcome.json").write_text(json.dumps(x))),
            enforce_evidence_cap=Mock(return_value=True))
        return o,clock,events

    def invoke(self,arm='steady',**kwargs):
        o,c,e=self.ops(**kwargs)
        with tempfile.TemporaryDirectory() as d:
            result=run_fixture(arm,'Ab12Cd',int(__import__("time").time()),Path(d),o,clock=c,sleep=c.sleep)
        return result,o,e

    def test_mode_binding_manifest_and_namespace_are_task_isolated(self):
        for arm in ('steady','burst'):
            result,o,_=self.invoke(arm)
            self.assertEqual(result['arm'],arm)
            self.assertEqual(result['status'],'FIXTURE_COMPLETE_UNRECONCILED')
            task=o.create_task.call_args.args[0]
            self.assertEqual(task,f'm2a2-c1-{arm}-ci.Ab12Cd')
            o.admit.assert_called_once_with(arm)
            self.assertEqual(o.send.call_count,1600)

    def test_admission_denial_prevents_any_startup(self):
        o,c,_=self.ops(admitted=False)
        with tempfile.TemporaryDirectory() as d, self.assertRaises(FixtureFailure):
            run_fixture('steady','Ab12Cd',int(__import__("time").time()),Path(d),o,clock=c,sleep=c.sleep)
        o.create_task.assert_not_called();o.start_services.assert_not_called()

    def test_readiness_timeout_cleans_up_task(self):
        o,c,_=self.ops(ready=False)
        with tempfile.TemporaryDirectory() as d, self.assertRaises(FixtureFailure):
            run_fixture('burst','Ab12Cd',int(__import__("time").time()),Path(d),o,clock=c,sleep=c.sleep)
        o.cleanup.assert_called_once()

    def test_drain_timeout_and_capture_failure_fail_closed(self):
        o,c,_=self.ops(drained=False)
        with tempfile.TemporaryDirectory() as d, self.assertRaises(FixtureFailure):
            run_fixture('steady','Ab12Cd',int(__import__("time").time()),Path(d),o,clock=c,sleep=c.sleep)
        self.assertEqual(o.cleanup.call_count,1)
        o,c,_=self.ops();o.capture.side_effect=OSError('capture failed')
        with tempfile.TemporaryDirectory() as d, self.assertRaises(FixtureFailure):
            run_fixture('steady','Ab12Cd',int(__import__("time").time()),Path(d),o,clock=c,sleep=c.sleep)
        o.cleanup.assert_called_once()

    def test_partial_ambiguous_acknowledgements_retained(self):
        o,c,_=self.ops()
        o.send.side_effect=[{"status":202,"body":"{\"accepted\":1}"},
                            {"status":None,"body":None}]+[
            {"status":202,"body":"{\"accepted\":1}"}]*1598
        with tempfile.TemporaryDirectory() as d:
            result=run_fixture('steady','Ab12Cd',int(__import__("time").time()),Path(d),o,clock=c,sleep=c.sleep)
            receipt=Path(d)/'outcome.json'
            saved=json.loads(receipt.read_text())
        self.assertEqual(result['status'],'FIXTURE_COMPLETE_UNRECONCILED')
        self.assertEqual(saved['receipts'],'receipts.json')
        # Actual detailed receipt payload is delegated to the retained receipt writer.
        self.assertEqual(o.write_receipts.call_args.args[1]['receipts'][1]['acknowledgement'],'ambiguous')

    def test_cleanup_failure_overrides_completion(self):
        o,c,_=self.ops();o.cleanup.side_effect=RuntimeError('cleanup')
        with tempfile.TemporaryDirectory() as d, self.assertRaises(FixtureFailure):
            run_fixture('burst','Ab12Cd',int(__import__("time").time()),Path(d),o,clock=c,sleep=c.sleep)

    def test_sender_lateness_retains_incomplete_receipts_without_success_gate(self):
        o,c,_=self.ops()
        def slow(_task,_row):
            c.value+=.4
            return {"status":202,"body":"{\"accepted\":1}"}
        o.send.side_effect=slow
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            with self.assertRaises(FixtureFailure):
                run_fixture('steady','Ab12Cd',int(__import__('time').time()),root,o,clock=c,sleep=c.sleep)
            partial=json.loads((root/'partial-offer-receipts.json').read_text())
            outcome=json.loads((root/'outcome.json').read_text())
            self.assertEqual((partial['attempted_offers'],partial['completed_requests']),(1,1))
            self.assertEqual(partial['sender_error_category'],'deadline_late')
            self.assertEqual(outcome['partial_receipts'],'partial-offer-receipts.json')
            self.assertEqual(outcome['status'],'FAIL')
            self.assertFalse((root/'offer-receipts.json').exists())


if __name__=='__main__':unittest.main()
