#!/usr/bin/env python3
"""Strict evidence checks for a single C2 startup diagnostic.

This module contains no workload entry point. Hosted execution requires a
separately reviewed registration, lifecycle adapter and execution approval.
"""
from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import uuid

from m2a2_core_oracle import _broker, _durable_source_ids
from m2a2_c1_schedule import classify_response
from m2a2_core_fixture import RESOURCE_CAPS
from m2a2_core_manifest import RUNTIME_DIGESTS, semantic_hash
from m2a2_diagnostic_process_evidence import ProcessEvidenceError, verify_log

PROTOCOL = "m2a2-startup-diagnostic-v1"
TRACE_FIELDS = ("auth_accepted_ns", "handler_entered_ns", "validation_complete_ns",
                "topic_check_started_ns", "topic_check_complete_ns", "produce_started_ns",
                "produce_returned_ns", "broker_acknowledged_ns", "response_written_ns")


class DiagnosticError(ValueError):
    pass


def validate_registration(registration, approval, expected_revision, *, execution=False):
    """Validate a one-record registration without minting an execution approval."""
    fields = {"protocol", "classification", "status", "source_revision", "task_id",
              "records", "runtime_provenance", "resource_caps", "resource_preflight_profile",
              "request_timeout_ms", "drain_timeout_seconds", "evidence_cap_bytes",
              "readiness_timeout_seconds", "task_deadline_seconds", "sampler_seconds",
              "requirements"}
    if not isinstance(registration, dict) or set(registration) != fields:
        raise DiagnosticError("registration_fields_invalid")
    if (registration["protocol"] != PROTOCOL or registration["classification"] != "diagnostic_only"
            or registration["status"] != "prepared" or registration["source_revision"] != expected_revision
            or not re.fullmatch(r"[0-9a-f]{40}", str(expected_revision))
            or not re.fullmatch(r"m2a2-core-c2a-ci\.[A-Za-z0-9]{6}", str(registration["task_id"]))):
        raise DiagnosticError("registration_identity_invalid")
    if (registration["resource_caps"] != RESOURCE_CAPS or registration["resource_preflight_profile"] != "m2a2-c1"
            or registration["request_timeout_ms"] != 2000 or registration["drain_timeout_seconds"] != 120
            or registration["readiness_timeout_seconds"] != 90 or registration["task_deadline_seconds"] != 600
            or registration["sampler_seconds"] != 360 or registration["evidence_cap_bytes"] != 32 << 20
            or registration["requirements"] != ["single_request", "trace", "broker", "ledger", "canonical", "frontier", "dlq", "cleanup"]):
        raise DiagnosticError("registration_limits_or_requirements_invalid")
    provenance = registration["runtime_provenance"]
    if (not isinstance(provenance, dict) or set(provenance) != RUNTIME_DIGESTS or
            any(not isinstance(v, str) or not re.fullmatch(r"[0-9a-f]{64}", v) for v in provenance.values())):
        raise DiagnosticError("registration_provenance_invalid")
    records = registration["records"]
    if not isinstance(records, list) or len(records) != 1 or not isinstance(records[0], dict):
        raise DiagnosticError("registration_population_invalid")
    record = records[0]
    if set(record) != {"event_id", "body", "tenant", "payload_sha256", "semantic_hash"}:
        raise DiagnosticError("registration_record_invalid")
    try:
        event = json.loads(record["body"])
        digest = hashlib.sha256(record["body"].encode()).hexdigest()
        semantic = semantic_hash(event, record["tenant"])
    except (TypeError, ValueError, KeyError, AttributeError) as exc:
        raise DiagnosticError("registration_record_invalid") from exc
    if (record["tenant"] != "tenant-a" or
            not re.fullmatch(r"m2a2:diagnostic:[A-Za-z0-9]{6}:0000", str(record["event_id"])) or
            event.get("event_id") != record["event_id"] or digest != record["payload_sha256"] or
            semantic != record["semantic_hash"]):
        raise DiagnosticError("registration_record_identity_invalid")
    raw = (json.dumps(registration, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode()
    digest = hashlib.sha256(raw).hexdigest()
    if execution and approval != {"protocol": PROTOCOL, "source_revision": expected_revision,
                                   "registration_sha256": digest, "status": "approved"}:
        raise DiagnosticError("explicit_execution_approval_missing_or_mismatched")
    if not execution and approval is not None:
        raise DiagnosticError("prepared_registration_must_not_include_approval")
    return digest


def verify_trace(task_id, revision=None, binary_sha256=None, config_sha256=None):
    """Authenticate the live task process and extract its first-request trace."""
    if not all(isinstance(v, str) for v in (task_id, revision, binary_sha256, config_sha256)):
        raise DiagnosticError("ingestor_process_identity_unverified")
    try:
        lines = verify_log(task_id, revision, binary_sha256, config_sha256)
    except ProcessEvidenceError as exc:
        raise DiagnosticError("ingestor_process_identity_unverified") from exc
    return _check_trace_shape(lines)


def _check_trace_shape(lines):
    """Check trace shape only; this is not process or request verification."""
    if not isinstance(lines, list) or len(lines) != 1 or not isinstance(lines[0], dict):
        raise DiagnosticError("first_ingest_trace_count_invalid")
    trace = lines[0]
    permitted = {"time", "level", "msg", "status", *TRACE_FIELDS}
    if set(trace) != permitted or trace.get("msg") != "first single ingest timing" or trace.get("status") != 202:
        raise DiagnosticError("first_ingest_trace_invalid_or_sensitive")
    phases = [trace[name] for name in TRACE_FIELDS]
    if any(type(value) is not int or value < 0 for value in phases) or phases != sorted(phases):
        raise DiagnosticError("first_ingest_phase_order_invalid")
    return {"topic_verification_ns": phases[4] - phases[3],
            "produce_return_ns": phases[6] - phases[5],
            "response_written_ns": phases[8]}


def reconcile(record, receipt, broker, attempts, sources, canonical, conflicts, frontier, dlq, topic, generation,
              *, starting_frontier, allow_physical_retries=False):
    """Reconcile the one submitted identity with observed Kafka and ledger evidence."""
    if not isinstance(record, dict) or not isinstance(receipt, dict):
        raise DiagnosticError("diagnostic_record_or_receipt_invalid")
    ident = record.get("event_id")
    if not isinstance(ident, str) or not re.fullmatch(r"m2a2:diagnostic:[A-Za-z0-9]{6}:0000", ident):
        raise DiagnosticError("diagnostic_identity_invalid")
    body = record.get("body")
    if not isinstance(body, str) or hashlib.sha256(body.encode()).hexdigest() != record.get("payload_sha256"):
        raise DiagnosticError("diagnostic_payload_hash_invalid")
    try:
        submitted = json.loads(body)
        response = base64.b64decode(receipt["response_body_base64"], validate=True)
    except (ValueError, KeyError, TypeError) as exc:
        raise DiagnosticError("diagnostic_payload_or_response_malformed") from exc
    if (submitted.get("event_id") != ident or receipt.get("event_id") != ident or
            receipt.get("payload_sha256") != record["payload_sha256"] or
            receipt.get("acknowledgement") != "acknowledged" or receipt.get("response_complete") is not True or
            classify_response({"status": receipt.get("http_status"), "body": response}) != "acknowledged"):
        raise DiagnosticError("diagnostic_acknowledgement_invalid")
    duration = receipt.get("request_duration_seconds")
    start, end = receipt.get("request_started_monotonic"), receipt.get("completed_monotonic")
    if (any(type(x) not in (int, float) or not math.isfinite(x) for x in (duration, start, end)) or
            duration < 0 or end < start or abs(end - start - duration) > 1e-6):
        raise DiagnosticError("diagnostic_receipt_timing_invalid")
    if any(not isinstance(rows, list) or len(rows) != 1 for rows in (broker, sources, canonical)):
        raise DiagnosticError("diagnostic_membership_count_invalid")
    if (type(allow_physical_retries) is not bool or not isinstance(attempts, list) or
            not attempts or len(attempts) > 10000 or (len(attempts) != 1 and not allow_physical_retries)):
        raise DiagnosticError("diagnostic_physical_attempt_policy_invalid")
    try:
        kafka, offsets = _broker({}, {ident: record}, broker, topic, generation)
        if _durable_source_ids(sources, {ident: record}, offsets, topic, generation) != {ident}:
            raise DiagnosticError("diagnostic_source_membership_invalid")
    except (ValueError, KeyError, TypeError) as exc:
        raise DiagnosticError("diagnostic_broker_or_source_invalid") from exc
    observed, payload = kafka[ident]
    attempt_ids = set()
    for row in attempts:
        if (not isinstance(row, dict) or row.get("event_id") != ident or
                row.get("tenant_id") != record.get("tenant") or row.get("source_topic") != topic or
                row.get("source_generation") != generation or row.get("source_partition") != 0 or
                row.get("source_offset") != observed["offset"] or
                row.get("payload_hash") != record.get("semantic_hash") or
                not isinstance(row.get("payload_json"), str) or row["payload_json"].encode() != payload):
            raise DiagnosticError("diagnostic_attempt_mismatch")
        attempt_id = row.get("attempt_row_id")
        try:
            valid_uuid = isinstance(attempt_id, str) and str(uuid.UUID(attempt_id)) == attempt_id
        except (ValueError, AttributeError):
            valid_uuid = False
        if not valid_uuid or attempt_id in attempt_ids:
            raise DiagnosticError("diagnostic_attempt_identity_invalid")
        attempt_ids.add(attempt_id)
    if canonical[0].get("tenant_id") != record.get("tenant") or canonical[0].get("logical_key") != "client:" + ident or conflicts:
        raise DiagnosticError("diagnostic_canonical_membership_invalid")
    if (not isinstance(starting_frontier, dict) or starting_frontier.get("source_topic") != topic or
            starting_frontier.get("source_generation") != generation or starting_frontier.get("source_partition") != 0 or
            type(starting_frontier.get("log_end_next_offset")) is not int or
            starting_frontier["log_end_next_offset"] < 0 or
            not (starting_frontier.get("committed_next_offset") == starting_frontier["log_end_next_offset"] or
                 (starting_frontier.get("committed_status") == "absent" and
                  starting_frontier.get("committed_next_offset") == -1 and
                  starting_frontier["log_end_next_offset"] == 0)) or
            starting_frontier.get("existing_broker_records") != 0 or
            starting_frontier.get("existing_durable_records") != 0 or
            starting_frontier.get("dlq_log_end_next_offset") != 0):
        raise DiagnosticError("diagnostic_starting_frontier_invalid")
    start = starting_frontier["log_end_next_offset"]
    if (not isinstance(frontier, dict) or frontier.get("source_topic") != topic or
            frontier.get("source_generation") != generation or frontier.get("source_partition") != 0 or
            observed["offset"] != start or frontier.get("committed_next_offset") != start + 1 or
            frontier.get("log_end_next_offset") != start + 1 or dlq != 0):
        raise DiagnosticError("diagnostic_frontier_or_dlq_invalid")
    return {"status": "DIAGNOSTIC_MEMBERSHIP_PASS", "classification": "diagnostic_only",
            "acknowledged": 1, "broker_sources": 1, "physical_attempts": len(attempts),
            "canonical_identities": 1, "committed_next_offset": start + 1}
