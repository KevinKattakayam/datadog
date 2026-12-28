#!/usr/bin/env python3
"""Run the separately approved one-record diagnostic in an isolated core task."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time

import m2a2_core_fixture as core
import m2a2_core_oracle as core_oracle
import m2a2_core_sender as core_sender
import m2a2_diagnostic_frontier as initial_frontier
import m2a2_diagnostic_process_evidence as process_evidence
import m2a2_diagnostic_transport as transport
import m2a2_startup_diagnostic as diagnostic


class RunnerError(ValueError):
    pass


LIMIT_FIELDS = ('resource_caps', 'resource_preflight_profile', 'task_deadline_seconds',
                'readiness_timeout_seconds', 'sampler_seconds', 'evidence_cap_bytes',
                'request_timeout_ms', 'drain_timeout_seconds')


def limits_digest(registration):
    limits = {name: registration[name] for name in LIMIT_FIELDS}
    raw = (json.dumps(limits, sort_keys=True, separators=(',', ':')) + '\n').encode()
    return hashlib.sha256(raw).hexdigest()


def private_json(path, cap):
    if path.is_symlink() or not path.is_file():
        raise RunnerError('private_diagnostic_input_missing_or_linked')
    info = path.stat(follow_symlinks=False)
    if info.st_uid != os.getuid() or info.st_mode & 0o077 or not 0 < info.st_size <= cap:
        raise RunnerError('private_diagnostic_input_unsafe_or_oversized')
    return core._json(path)


def source_tree_clean():
    """Require tracked executable/configuration inputs to match HEAD."""
    result = subprocess.run(['git', 'diff', '--quiet', 'HEAD', '--', '.',
                             ':(exclude)docs/**', ':(exclude)bench/results/**'],
                            cwd=core.ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            timeout=10)
    return result.returncode == 0


def _current(ops):
    ops.call('core_frontiers', ops.task_id, ops.root, ops.evidence, ops.args.topicid, ops.args.groupoffset)
    ops.call('core_ledger_counts', ops.task_id, ops.root, ops.root / 'core-ledger-count-current.json')
    front = core._json(ops.evidence / 'frontier-current.json')
    ledger = core._json(ops.root / 'core-ledger-count-current.json')
    rows = front.get('frontiers', [])
    if front.get('task_id') != ops.task_id or ledger.get('task_id') != ops.task_id or not isinstance(rows, list):
        raise RunnerError('observed_task_frontier_invalid')
    raw = [r for r in rows if isinstance(r, dict) and r.get('topic') == ops.task_id + '.raw']
    dlq = [r for r in rows if isinstance(r, dict) and r.get('topic') == ops.task_id + '.dlq']
    if len(raw) != 1 or len(dlq) != 1:
        raise RunnerError('observed_topic_frontier_invalid')
    return raw[0], dlq[0], ledger


def _bounded_jsonl(path, cap):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > cap:
        raise RunnerError('diagnostic_capture_missing_or_oversized')
    return core_oracle._jsonl(path)


def run_diagnostic(registration, approval, source_revision, ops, evidence, *,
                   transport_factory=transport.SingleRequestTransport,
                   verify_trace=diagnostic.verify_trace, trace_log=process_evidence.verify_log,
                   cleanup_verify=core.verify_cleanup_evidence, clock=time.monotonic, sleep=time.sleep):
    """Run one task; injectable callables are for deterministic host-only tests."""
    outcome = {'version': 1, 'classification': 'diagnostic_only', 'status': 'FAIL',
               'task_id': registration.get('task_id'), 'stage': 'validate',
               'primary_error': None, 'cleanup_error': None, 'cleanup': 'not_started'}
    created = False
    services_started = False
    evidence_owned = False
    try:
        digest = diagnostic.validate_registration(registration, approval, source_revision, execution=True)
        outcome['registration_sha256'] = digest
        if registration['runtime_provenance']['resource_profile_sha256'] != limits_digest(registration):
            raise RunnerError('diagnostic_resource_profile_digest_mismatch')
        if process_evidence._revision() != source_revision or not source_tree_clean():
            raise RunnerError('source_revision_mismatch')
        if ops.task_id != registration['task_id'] or ops.evidence != evidence:
            raise RunnerError('task_or_evidence_identity_mismatch')
        if evidence.parent.resolve() != evidence.parent.absolute():
            raise RunnerError('unsafe_diagnostic_evidence_directory')
        evidence.mkdir(parents=True, exist_ok=False, mode=0o700)
        if (evidence.is_symlink() or evidence.resolve() != evidence.absolute() or
                evidence.stat().st_uid != os.getuid() or evidence.stat().st_mode & 0o077):
            raise RunnerError('unsafe_diagnostic_evidence_directory')
        evidence_owned = True
        ops.limits = {key: registration[key] for key in ('resource_caps', 'resource_preflight_profile',
            'task_deadline_seconds', 'readiness_timeout_seconds', 'sampler_seconds', 'evidence_cap_bytes')}
        ops.scenario, ops.parameters = 'c2a', {}
        core_sender.retain(registration, evidence / 'diagnostic-registration.json', registration['evidence_cap_bytes'])
        core_sender.retain(approval, evidence / 'diagnostic-approval.json', registration['evidence_cap_bytes'])
        outcome['stage'] = 'admission'; ops.admit()
        manifest = {'runtime_provenance': registration['runtime_provenance'], 'scenario': 'c2a', 'parameters': {}}
        outcome['stage'] = 'runtime_provenance'; ops.verify_runtime(manifest)
        outcome['stage'] = 'task_create'
        try:
            ops.create(); created = True
        except BaseException:
            created = bool(getattr(ops, 'created', False)); raise
        outcome['stage'] = 'infrastructure_start'; ops.start_services(); services_started = True
        outcome['stage'] = 'clients_ready'; ops.start_clients(); ops.verify_started_config(manifest)
        outcome['stage'] = 'sampler_start'; ops.start_sampler()
        outcome['stage'] = 'process_launch_evidence'; ops.capture_diagnostic_ingestor(registration)
        for name in ('diagnostic-ingestor-launch.json', 'ingestor-identity.json', 'ingestor-launch.json',
                     'ingestor-runner-status.json'):
            core_sender.retain(core._json(ops.root / name), evidence / name, registration['evidence_cap_bytes'])
        outcome['stage'] = 'initial_frontier'; initial = initial_frontier.observe_initial(ops)
        core_sender.retain(initial, evidence / 'diagnostic-initial-frontier.json', registration['evidence_cap_bytes'])
        outcome['stage'] = 'request'
        sender = transport_factory(ops.root / 'api.header', registration['request_timeout_ms'] / 1000,
                                   deadline_monotonic=ops.deadline)
        receipt = sender.send(registration['records'][0])
        core_sender.retain(receipt, evidence / 'diagnostic-receipt.json', registration['evidence_cap_bytes'])
        if receipt.get('acknowledgement') != 'acknowledged' or receipt.get('http_status') != 202:
            raise RunnerError('diagnostic_http_not_acknowledged')
        outcome['stage'] = 'trace'
        provenance = registration['runtime_provenance']
        args = (ops.task_id, source_revision, provenance['ingestor_binary_sha256'], provenance['ingestor_config_sha256'])
        trace = verify_trace(*args)
        lines = trace_log(*args)
        if diagnostic._check_trace_shape(lines) != trace:
            raise RunnerError('diagnostic_trace_changed')
        core_sender.retain({'timings': trace, 'trace': lines}, evidence / 'diagnostic-trace.json',
                           registration['evidence_cap_bytes'])
        outcome['stage'] = 'drain'
        deadline = min(clock() + registration['drain_timeout_seconds'], ops.deadline)
        while True:
            raw, dlq, ledger = _current(ops)
            if (raw.get('generation') != initial['source_generation'] or raw.get('partition') != 0 or
                    dlq.get('log_end_next_offset') != 0 or raw.get('log_end_next_offset') != 1):
                raise RunnerError('unexpected_broker_or_dlq_frontier')
            if (raw.get('committed_next_offset') == 1 and ledger.get('distinct_sources') == 1 and
                    type(ledger.get('physical_attempts')) is int and ledger['physical_attempts'] >= 1):
                break
            if clock() >= deadline:
                raise RunnerError('diagnostic_drain_deadline_exceeded')
            if core._tree_bytes(evidence) > registration['evidence_cap_bytes']:
                raise RunnerError('diagnostic_evidence_cap_exceeded')
            sleep(min(0.25, max(0, deadline - clock())))
        outcome['stage'] = 'stop_clients'; ops.call('core_diagnostic_stop_clients', ops.task_id, ops.root)
        outcome['stage'] = 'collect'
        ops.call('core_diagnostic_capture_broker', ops.task_id, ops.root, evidence, ops.args.rawobserver)
        ops.call('core_diagnostic_capture_ledger', ops.task_id, ops.root, evidence)
        raw, dlq, _ = _current(ops)
        frontier = {'source_topic': raw.get('topic'), 'source_generation': raw.get('generation'),
                    'source_partition': raw.get('partition'), 'committed_next_offset': raw.get('committed_next_offset'),
                    'log_end_next_offset': raw.get('log_end_next_offset')}
        rows = {kind: _bounded_jsonl(evidence / ('diagnostic-' + kind + '.jsonl'), 2 << 20)
                for kind in ('broker', 'attempts', 'sources', 'canonical', 'conflicts')}
        outcome['stage'] = 'reconciliation'
        result = diagnostic.reconcile(registration['records'][0], receipt, rows['broker'], rows['attempts'],
            rows['sources'], rows['canonical'], rows['conflicts'], frontier, dlq.get('log_end_next_offset'),
            initial['source_topic'], initial['source_generation'], starting_frontier=initial)
        if core._tree_bytes(evidence) > registration['evidence_cap_bytes']:
            raise RunnerError('diagnostic_evidence_cap_exceeded')
        outcome.update(status='PASS', result=result, stage='complete')
    except BaseException as exc:
        outcome['primary_error'] = {'stage': outcome['stage'], 'type': type(exc).__name__}
        outcome['status'] = 'FAIL'
    finally:
        if created or getattr(ops, 'created', False):
            outcome['cleanup'] = 'FAIL'
            try:
                ops.cleanup()
                cleanup_verify(evidence, ops.task_id, ops.limits, require_resources=services_started)
                outcome['cleanup'] = 'PASS'
            except BaseException as exc:
                outcome['cleanup_error'] = {'type': type(exc).__name__}
                outcome['status'] = 'FAIL'
        if evidence_owned and evidence.is_dir() and not evidence.is_symlink():
            try:
                cap = registration['evidence_cap_bytes']
                if core._tree_bytes(evidence) > cap:
                    raise RunnerError('diagnostic_evidence_cap_exceeded')
                core_sender.retain(outcome, evidence / 'diagnostic-outcome.json', cap)
                if core._tree_bytes(evidence) > cap:
                    (evidence / 'diagnostic-outcome.json').unlink()
                    raise RunnerError('diagnostic_evidence_cap_exceeded')
            except BaseException as exc:
                outcome['status'] = 'FAIL'
                outcome['evidence_error'] = type(exc).__name__
    return outcome


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--registration', type=Path, required=True)
    parser.add_argument('--approval', type=Path, required=True)
    parser.add_argument('--source-revision', required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    for name in ('ingestor', 'processor', 'kafkaready', 'topicid', 'groupoffset', 'rawobserver', 'reducer'):
        parser.add_argument('--' + name, type=Path, required=True)
    args = parser.parse_args(argv)
    for name in ('ingestor', 'processor', 'kafkaready', 'topicid', 'groupoffset', 'rawobserver', 'reducer'):
        path = getattr(args, name)
        if not path.is_absolute() or path.is_symlink() or not path.is_file() or not os.access(path, os.X_OK):
            parser.error('unsafe production binary: ' + name)
    try:
        registration = private_json(args.registration, 32 << 20)
        approval = private_json(args.approval, 64 << 10)
    except (RunnerError, core.CoreFixtureError) as exc:
        parser.error(str(exc))
    diagnostic.validate_registration(registration, approval, args.source_revision, execution=True)
    def terminate(signum, _frame):
        raise RunnerError('termination_requested:' + signal.Signals(signum).name)
    signal.signal(signal.SIGTERM, terminate)
    ops = core.CoreProductionAdapter(args, registration['task_id'], args.evidence, {})
    result = run_diagnostic(registration, approval, args.source_revision, ops, args.evidence)
    print(json.dumps(result, sort_keys=True))
    return 0 if result['status'] == 'PASS' and result['cleanup'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
