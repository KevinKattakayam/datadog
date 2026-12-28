#!/usr/bin/env python3
"""One bounded, non-retrying HTTP offer for a startup diagnostic."""
from __future__ import annotations

import base64
import hashlib
import http.client
import json
import multiprocessing
import time

from m2a2_c1_schedule import classify_response
from m2a2_core_sender import HttpTransport, MAX_RESPONSE_BYTES


class DiagnosticTransportError(ValueError):
    pass


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate_json_key')
        result[key] = value
    return result


def _request_worker(pipe, endpoint_header, body, timeout):
    """One request, no redirects or retry; credentials never enter evidence."""
    connection = None
    try:
        connection = http.client.HTTPConnection('127.0.0.1', 18080, timeout=timeout)
        connection.request('POST', '/ingest', body=body,
                           headers={'Authorization': endpoint_header, 'Content-Type': 'application/json'})
        response = connection.getresponse()
        data = response.read(MAX_RESPONSE_BYTES + 1)
        pipe.send({'status': response.status, 'body': data[:MAX_RESPONSE_BYTES],
                   'response_complete': len(data) <= MAX_RESPONSE_BYTES, 'error_type': None,
                   'completed_monotonic': time.monotonic()})
    except Exception as exc:
        try:
            pipe.send({'status': None, 'body': None, 'response_complete': False,
                       'error_type': type(exc).__name__, 'completed_monotonic': time.monotonic()})
        except (BrokenPipeError, OSError):
            pass
    finally:
        if connection is not None:
            connection.close()
        pipe.close()


class SingleRequestTransport:
    """At most one request; a hard parent deadline terminates a stuck client."""

    def __init__(self, authorization_file, timeout_seconds, *, deadline_monotonic=None):
        if type(timeout_seconds) not in (float, int) or not 0 < timeout_seconds <= 2:
            raise DiagnosticTransportError('invalid_request_timeout')
        # Reuse the accepted task-owned authorization-file checks.
        auth = HttpTransport('http://127.0.0.1:18080/ingest', authorization_file, timeout_seconds)
        self._header = auth.header
        self._timeout = float(timeout_seconds)
        self._deadline = deadline_monotonic
        self._attempted = False

    def send(self, record):
        if self._attempted:
            raise DiagnosticTransportError('request_already_attempted')
        self._attempted = True
        if (not isinstance(record, dict) or not isinstance(record.get('body'), str) or
                len(record['body']) > 5 * 1024 * 1024):
            raise DiagnosticTransportError('registered_payload_mismatch')
        payload = record['body'].encode()
        if (len(payload) > 5 * 1024 * 1024 or
                hashlib.sha256(payload).hexdigest() != record.get('payload_sha256')):
            raise DiagnosticTransportError('registered_payload_mismatch')
        start = time.monotonic()
        budget = self._timeout
        if self._deadline is not None:
            budget = min(budget, self._deadline - start)
        response = {'status': None, 'body': None, 'response_complete': False,
                    'error_type': 'TaskDeadlineExceeded'}
        if budget > 0:
            ctx = multiprocessing.get_context('fork')
            read_end, write_end = ctx.Pipe(duplex=False)
            worker = ctx.Process(target=_request_worker,
                                 args=(write_end, self._header, payload, budget), daemon=True)
            started = False
            try:
                worker.start(); started = True; write_end.close()
                if read_end.poll(max(0.0, budget - (time.monotonic() - start))):
                    try:
                        response = read_end.recv()
                    except EOFError:
                        response['error_type'] = 'WorkerExitedWithoutReceipt'
                else:
                    response['error_type'] = 'RequestDeadlineExceeded'
            finally:
                write_end.close(); read_end.close()
                if started:
                    worker.join(timeout=0)
                    if worker.is_alive():
                        worker.terminate(); worker.join(timeout=1)
                    if worker.is_alive():
                        worker.kill(); worker.join(timeout=1)
                    if worker.is_alive():
                        raise DiagnosticTransportError('request_worker_cleanup_failed')
        observed_completion = time.monotonic()
        completed = response.get('completed_monotonic')
        if (type(completed) not in (int, float) or
                not start <= completed <= observed_completion):
            completed = observed_completion
        body = response.get('body')
        complete = response.get('response_complete') is True
        disposition = classify_response({'status': response.get('status'), 'body': body}) if complete else 'ambiguous'
        body_hash = hashlib.sha256(body).hexdigest() if isinstance(body, bytes) else None
        body_size = len(body) if isinstance(body, bytes) else None
        # The success schema is fixed and contains no free-form strings. Do not
        # base64-encode arbitrary error bodies: cleanup's byte redactor cannot
        # detect credentials hidden inside base64.
        safe_body = False
        if complete and response.get('status') == 202 and disposition == 'acknowledged':
            try:
                parsed = json.loads(body, object_pairs_hook=_unique_pairs)
                safe_body = (isinstance(parsed, dict) and set(parsed) <= {'status', 'accepted', 'errors'} and
                             parsed.get('status', 'accepted') == 'accepted' and parsed.get('accepted') == 1 and
                             parsed.get('errors', []) == [])
            except (TypeError, ValueError):
                safe_body = False
            if not safe_body:
                disposition = 'ambiguous'
        return {'event_id': record['event_id'], 'tenant': record['tenant'],
                'payload_sha256': record['payload_sha256'], 'request_started_monotonic': start,
                'completed_monotonic': completed, 'request_duration_seconds': completed - start,
                'timing_boundary': 'parent_dispatch_to_response_read_or_failure',
                'http_status': response.get('status'), 'acknowledgement': disposition,
                'response_complete': complete,
                'response_body_base64': base64.b64encode(body).decode() if safe_body else None,
                'response_sha256': body_hash, 'response_bytes_observed': body_size,
                'response_body_redacted': isinstance(body, bytes) and not safe_body,
                'transport_error_type': response.get('error_type')}
