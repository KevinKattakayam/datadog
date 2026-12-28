import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from m2a2_c1_workflow_gate import record_arm, pair_is_eligible


class C1WorkflowArmGateTests(unittest.TestCase):
    def package(self, root, arm, *, correctness='PASS', measurement='PASS', cleanup='PASS'):
        root.mkdir(parents=True,exist_ok=True)
        (root/'outcome.json').write_text(json.dumps({
            'version':1,'arm':arm,'status':'FIXTURE_COMPLETE_UNRECONCILED','cleanup':cleanup,
            'fixture_exit_code':0,'stages':[{'name':'task','status':'PASS'}]}))
        (root/'manifest.json').write_text(json.dumps({'arm':arm}))
        (root/'reconciliation.json').write_text(json.dumps({
            'evaluator':'m2a2-c1-independent-oracle-v1','correctness_outcome':correctness}))
        (root/'measurement-report.json').write_text(json.dumps({
            'evaluator':'m2a2-c1-independent-measurement-v1','measurement_outcome':measurement}))

    def test_completed_pair_is_eligible_and_reports_are_bound(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);steady=root/'steady';burst=root/'burst'
            self.package(steady,'steady');self.package(burst,'burst')
            for arm in (steady,burst):
                row=record_arm(arm,0,0,0,0)
                self.assertTrue(row['pair_eligible'])
                self.assertTrue(row['correctness_report_complete'])
                self.assertTrue(row['measurement_report_complete'])
            self.assertTrue(pair_is_eligible(steady,burst))

    def test_fixture_failure_preserves_exact_rc_stage_error_and_suppresses_pair(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);steady=root/'steady';burst=root/'burst'
            steady.mkdir();burst.mkdir()
            (steady/'outcome.json').write_text(json.dumps({
                'status':'FAIL','failed_stage':'services','error':'FixtureFailure',
                'fixture_exit_code':1,
                'message':'c1_initialize_services failed (1): topic authorization',
                'cleanup':'PASS'}))
            row=record_arm(steady,1,2,2,0)
            self.assertEqual(row['fixture_exit_code'],1)
            self.assertEqual(row['fixture_failed_stage'],'services')
            self.assertEqual(row['fixture_error'],'FixtureFailure')
            self.assertIn('topic authorization',row['fixture_message'])
            self.assertEqual(row['execution_outcome'],'FAIL')
            self.assertFalse(pair_is_eligible(steady,burst))

    def test_missing_or_malformed_outcome_is_explicit_failure_not_exception(self):
        for malformed in (False,True):
            with self.subTest(malformed=malformed), tempfile.TemporaryDirectory() as td:
                root=Path(td)
                if malformed: (root/'outcome.json').write_text('{broken')
                row=record_arm(root,1,2,2,1)
                self.assertEqual(row['fixture_status'],'MISSING_OR_INVALID')
                self.assertFalse(row['pair_eligible'])
                self.assertEqual(row['execution_outcome'],'FAIL')

    def test_failure_receipt_overrides_stale_success_outcome(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);self.package(root,'steady')
            (root/'outcome-failure.json').write_text(json.dumps({
                'status':'FAIL','failed_stage':'evidence_retention',
                'evidence_error':{'type':'FixtureFailure','message':'evidence cap exceeded'}}))
            row=record_arm(root,1,0,0,0)
            self.assertEqual(row['fixture_status'],'FAIL')
            self.assertEqual(row['fixture_failed_stage'],'evidence_retention')
            self.assertEqual(row['fixture_evidence_error']['message'],'evidence cap exceeded')
            self.assertFalse(row['pair_eligible'])

    def test_cleanup_failure_blocks_pair_and_is_retained(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);self.package(root,'steady')
            row=record_arm(root,0,0,0,1)
            self.assertEqual(row['fallback_cleanup_exit_code'],1)
            self.assertFalse(row['pair_eligible'])
            self.assertEqual(row['execution_outcome'],'FAIL')

    def test_incomplete_measurement_can_be_evaluated_but_not_marked_as_execution_failure(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)/'steady';self.package(root,'steady',correctness='INCOMPLETE',measurement='INCONCLUSIVE')
            row=record_arm(root,0,0,0,0)
            self.assertTrue(row['pair_eligible'])
            self.assertEqual(row['correctness_outcome'],'INCOMPLETE')
            self.assertEqual(row['measurement_outcome'],'INCONCLUSIVE')


if __name__=='__main__': unittest.main()
