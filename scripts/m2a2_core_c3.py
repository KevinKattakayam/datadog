#!/usr/bin/env python3
"""Reconcile sender acknowledgements with the real ClickHouse response proxy."""
from __future__ import annotations

import re


class C3EvidenceError(ValueError):
    pass


def verify_proxy_run(proxy_rows, sender_report, task_id, *, hold_ms, hold_after,
                     request_timeout_ms):
    """Validate one storage-path hold independently of ingress HTTP receipts.

    Ingestor acknowledgements and ClickHouse write responses are different
    protocol boundaries. The proxy rows therefore prove the storage request,
    while sender receipts independently prove the registered workload.
    """
    if (not isinstance(task_id, str) or
            not re.fullmatch(r"m2a2-core-c3-ci\.[A-Za-z0-9]{6}", task_id) or
            type(hold_ms) is not int or hold_ms < 0 or
            type(request_timeout_ms) is not int or request_timeout_ms <= 0 or
            type(hold_after) is not int or hold_after < 1 or
            (hold_ms and hold_ms >= request_timeout_ms)):
        raise C3EvidenceError("registered_hold_or_storage_timeout_invalid")
    if (not isinstance(sender_report, dict) or sender_report.get("task_id") != task_id or
            sender_report.get("status") != "SCHEDULE_COMPLETE" or
            type(sender_report.get("registered_count")) is not int or
            sender_report.get("attempted_offers") != sender_report["registered_count"] or
            sender_report.get("acknowledged_offers") != sender_report["registered_count"] or
            sender_report.get("completed_requests") != sender_report["registered_count"]):
        raise C3EvidenceError("sender_report_incomplete_or_wrong_task")
    if not isinstance(proxy_rows, list):
        raise C3EvidenceError("proxy_receipts_malformed")
    if not hold_ms:
        if proxy_rows:
            raise C3EvidenceError("control_condition_must_use_direct_clickhouse_path")
        return {"status": "C3_CONTROL_STORAGE_PATH_PASS", "task_id": task_id,
                "sender_acknowledged": sender_report["acknowledged_offers"],
                "proxy_requests": 0, "held_requests": 0}
    eligible = 0
    held = []
    previous_start = 0
    durations = []
    for sequence, proxy in enumerate(proxy_rows, 1):
        if not isinstance(proxy, dict):
            raise C3EvidenceError("proxy_receipt_row_malformed")
        start = proxy.get("request_started_monotonic_ns")
        upstream = proxy.get("upstream_completed_monotonic_ns")
        completed = proxy.get("response_completed_monotonic_ns")
        request_bytes, response_bytes = proxy.get("request_bytes"), proxy.get("response_bytes")
        for field in ("request_sha256", "response_sha256"):
            if not isinstance(proxy.get(field), str) or not re.fullmatch(r"[0-9a-f]{64}", proxy[field]):
                raise C3EvidenceError("proxy_payload_digest_invalid")
        if (proxy.get("version") != 1 or proxy.get("task_id") != task_id or
                proxy.get("sequence") != sequence or proxy.get("result") != "forwarded" or
                proxy.get("upstream_status") != 200 or type(start) is not int or
                type(upstream) is not int or type(completed) is not int or
                start < previous_start or upstream < start or completed < upstream or
                type(request_bytes) is not int or request_bytes <= 0 or
                type(response_bytes) is not int or response_bytes < 0):
            raise C3EvidenceError("real_clickhouse_response_or_proxy_order_invalid")
        previous_start = start
        if proxy.get("hold_eligible") is True:
            eligible += 1
            if proxy.get("hold_eligible_sequence") != eligible:
                raise C3EvidenceError("eligible_storage_request_sequence_invalid")
            hold_start, hold_end = proxy.get("hold_started_monotonic_ns"), proxy.get("hold_completed_monotonic_ns")
            if eligible == hold_after:
                if (type(hold_start) is not int or type(hold_end) is not int or
                        hold_start < upstream or hold_end < hold_start or
                        hold_end - hold_start < hold_ms * 1_000_000 or
                        proxy.get("configured_hold_ms") != hold_ms):
                    raise C3EvidenceError("registered_real_storage_response_hold_not_observed")
                held.append(hold_end - hold_start)
            elif (hold_start is not None or hold_end is not None or proxy.get("configured_hold_ms") != 0):
                raise C3EvidenceError("unregistered_storage_response_hold_observed")
        elif (proxy.get("hold_eligible_sequence") is not None or
              proxy.get("hold_started_monotonic_ns") is not None or
              proxy.get("hold_completed_monotonic_ns") is not None or
              proxy.get("configured_hold_ms") != 0):
            raise C3EvidenceError("nonledger_or_readiness_request_was_held")
        durations.append(completed - start)
    if eligible < hold_after or len(held) != 1:
        raise C3EvidenceError("registered_storage_hold_request_missing_or_duplicated")
    return {"status": "C3_RESPONSE_HOLD_PASS", "task_id": task_id,
            "sender_acknowledged": sender_report["acknowledged_offers"],
            "proxy_requests": len(proxy_rows), "eligible_ledger_requests": eligible,
            "held_requests": len(held), "hold_ns": held[0],
            "proxy_request_durations_ns": durations,
            "max_proxy_request_duration_ns": max(durations, default=0)}
