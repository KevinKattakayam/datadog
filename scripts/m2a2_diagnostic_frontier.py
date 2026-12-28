#!/usr/bin/env python3
"""Read independently observed initial frontiers from the core adapter."""
from __future__ import annotations

import re

from m2a2_core_fixture import _json


class DiagnosticFrontierError(ValueError):
    pass


def observe_initial(ops):
    """Collect fresh broker frontiers and ledger counts using task-owned tools.

    The existing broker observer does not expose log-start offsets. A nonzero
    log end therefore cannot establish empty broker membership and is rejected
    rather than inferred empty. An absent group commit remains absent (-1).
    """
    ops.call('core_frontiers', ops.task_id, ops.root, ops.evidence,
             ops.args.topicid, ops.args.groupoffset)
    ledger_path = ops.root / 'core-ledger-count-current.json'
    ops.call('core_ledger_counts', ops.task_id, ops.root, ledger_path)
    front = _json(ops.evidence / 'frontier-current.json')
    ledger = _json(ledger_path)
    if (not isinstance(front, dict) or front.get('version') != 1 or front.get('task_id') != ops.task_id or
            not isinstance(ledger, dict) or ledger.get('task_id') != ops.task_id or
            type(ledger.get('physical_attempts')) is not int or ledger['physical_attempts'] != 0 or
            type(ledger.get('distinct_sources')) is not int or ledger['distinct_sources'] != 0):
        raise DiagnosticFrontierError('initial_ledger_or_frontier_invalid')
    rows = front.get('frontiers')
    if not isinstance(rows, list) or len(rows) != 3 or any(not isinstance(row, dict) for row in rows):
        raise DiagnosticFrontierError('initial_frontier_set_invalid')
    topics = {row.get('topic'): row for row in rows}
    if set(topics) != {ops.task_id + suffix for suffix in ('.raw', '.alerts', '.dlq')}:
        raise DiagnosticFrontierError('initial_topic_membership_invalid')
    for row in rows:
        if (type(row.get('partition')) is not int or row['partition'] != 0 or
                type(row.get('log_end_next_offset')) is not int or
                row['log_end_next_offset'] != 0 or not isinstance(row.get('generation'), str) or
                not re.fullmatch(r'kafka-id:[0-9a-f]{32}', row['generation'])):
            raise DiagnosticFrontierError('initial_topic_not_proven_empty')
    raw = topics[ops.task_id + '.raw']
    commit = raw.get('committed_next_offset')
    if type(commit) is not int or commit not in (-1, 0):
        raise DiagnosticFrontierError('initial_committed_frontier_invalid')
    return {'source_topic': raw['topic'], 'source_generation': raw['generation'], 'source_partition': 0,
            'log_end_next_offset': raw['log_end_next_offset'], 'committed_next_offset': commit,
            'committed_status': 'absent' if commit == -1 else 'committed',
            'existing_broker_records': 0, 'existing_durable_records': 0,
            'dlq_log_end_next_offset': topics[ops.task_id + '.dlq']['log_end_next_offset']}
