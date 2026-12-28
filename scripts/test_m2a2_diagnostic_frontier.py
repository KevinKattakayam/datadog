import copy
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

import m2a2_diagnostic_frontier as diagnostic


class TestOps:
    def __init__(self, root):
        self.task_id = 'm2a2-core-c2a-ci.Ab12Cd'
        self.root = root / 'task'; self.root.mkdir()
        self.evidence = root / 'evidence'; self.evidence.mkdir()
        self.args = SimpleNamespace(topicid='/expected/topicid', groupoffset='/expected/groupoffset')
        self.calls = []
        self.front = {'version': 1, 'task_id': self.task_id, 'frontiers': [
            {'topic': self.task_id + suffix, 'generation': 'kafka-id:' + 'a' * 32,
             'partition': 0, 'log_end_next_offset': 0, **({'committed_next_offset': -1} if suffix == '.raw' else {})}
            for suffix in ('.raw', '.alerts', '.dlq')]}
        self.ledger = {'task_id': self.task_id, 'physical_attempts': 0, 'distinct_sources': 0}

    def call(self, name, *args):
        self.calls.append((name, args))
        if name == 'core_frontiers':
            (self.evidence / 'frontier-current.json').write_text(json.dumps(self.front))
        elif name == 'core_ledger_counts':
            (self.root / 'core-ledger-count-current.json').write_text(json.dumps(self.ledger))
        else:
            raise AssertionError('unexpected operation')


class DiagnosticFrontierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.ops = TestOps(Path(self.temp.name))

    def test_calls_real_adapter_operations_and_preserves_absent_commit(self):
        result = diagnostic.observe_initial(self.ops)
        self.assertEqual([name for name, _ in self.ops.calls], ['core_frontiers', 'core_ledger_counts'])
        self.assertEqual(result['committed_next_offset'], -1)
        self.assertEqual(result['committed_status'], 'absent')
        self.assertEqual(result['existing_broker_records'], 0)

    def test_unproven_nonzero_or_unexpected_durable_and_dlq_fail(self):
        originals = (copy.deepcopy(self.ops.front), copy.deepcopy(self.ops.ledger))
        mutations = [lambda: self.ops.front['frontiers'][0].update(log_end_next_offset=7),
                     lambda: self.ops.front['frontiers'][2].update(log_end_next_offset=1),
                     lambda: self.ops.ledger.update(physical_attempts=1),
                     lambda: self.ops.front['frontiers'][0].update(committed_next_offset=1),
                     lambda: self.ops.front['frontiers'][0].update(generation='bad')]
        for mutation in mutations:
            self.ops.front, self.ops.ledger = copy.deepcopy(originals)
            mutation()
            with self.subTest(mutation=mutation), self.assertRaises(diagnostic.DiagnosticFrontierError):
                diagnostic.observe_initial(self.ops)


if __name__ == '__main__':
    unittest.main()
