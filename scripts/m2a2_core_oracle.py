#!/usr/bin/env python3
"""Independent source-membership and M1C snapshot oracle for C2a–C4.

The evaluator joins sender acknowledgements to authenticated Kafka payloads and
coordinates, then to ClickHouse durable source/canonical sets and the sealed
M1C reducer package. It never infers source membership from offered ordinals or
aggregate counts. Resource, fault, and cleanup acceptance are separate gates.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
from pathlib import Path
import re
import struct
import sys

from m1c_publication import reference_from_c2, validate_package
from m1c_snapshot_export import verify as verify_snapshot
from m2a2_c1_schedule import classify_response
from m2a2_core_manifest import broker_scalar_matches, validate, validate_matched

MAX_EVIDENCE = 64 << 20
GENERATION = re.compile(r"kafka-id:[0-9a-f]{32}\Z")


class CoreOracleError(ValueError):
    pass


def _json(path):
    try:
        return json.loads(path.read_bytes(), object_pairs_hook=_pairs,
                          parse_constant=lambda _value: (_ for _ in ()).throw(
                              CoreOracleError("nonfinite_json_value")))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise CoreOracleError("required_json_missing_or_malformed") from exc


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise CoreOracleError("duplicate_json_key")
        result[key] = value
    return result


def _jsonl(path):
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise CoreOracleError("required_jsonl_missing") from exc
    if raw and not raw.endswith(b"\n"):
        raise CoreOracleError("unterminated_jsonl")
    return [_pairs_checked(line) for line in raw.splitlines()]


def _pairs_checked(line):
    try:
        return json.loads(line, object_pairs_hook=_pairs)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise CoreOracleError("malformed_jsonl") from exc


def _tree_bytes(root):
    total = 0
    for path in root.rglob("*"):
        if path.is_symlink():
            raise CoreOracleError("linked_evidence_path")
        if path.is_file():
            total += path.stat().st_size
            if total > MAX_EVIDENCE:
                raise CoreOracleError("retained_evidence_cap_exceeded")
    return total


def _acknowledgements(manifest, report):
    rows = report.get("receipts")
    expected = {row["event_id"]: row for row in manifest["records"]}
    if (not isinstance(rows, list) or len(rows) != len(expected) or
            report.get("status") != "SCHEDULE_COMPLETE" or
            report.get("attempted_offers") != len(expected) or
            report.get("registered_count") != len(expected) or
            report.get("completed_requests") != len(expected) or
            report.get("acknowledged_offers") != len(expected) or
            report.get("manifest_sha256") != manifest.get("_retained_sha256") or
            report.get("registration_sha256") != manifest.get("registration_sha256")):
        raise CoreOracleError("sender_schedule_incomplete")
    by_id = {}
    start = rows[0].get("scheduled_monotonic") if rows and isinstance(rows[0], dict) else None
    previous_completion = None
    tolerance = manifest["schedule_lateness_ms"] / 1000
    request_timeout = manifest["request_timeout_ms"] / 1000
    for index, row in enumerate(rows):
        if not isinstance(row, dict) or row.get("event_id") not in expected or row["event_id"] in by_id:
            raise CoreOracleError("sender_identity_missing_or_duplicate")
        source = expected[row["event_id"]]
        timing = (row.get("scheduled_monotonic"), row.get("offered_monotonic"),
                  row.get("request_started_monotonic"), row.get("completed_monotonic"),
                  row.get("lateness_seconds"), row.get("request_duration_seconds"))
        if (any(type(value) not in (int, float) or not math.isfinite(value) for value in timing) or
                row.get("index") != index or row["event_id"] != manifest["records"][index]["event_id"]):
            raise CoreOracleError("sender_timing_or_schedule_row_invalid")
        expected_schedule = start + source["scheduled_offset_ns"] / 1e9
        if (abs(row["scheduled_monotonic"] - expected_schedule) > 1e-6 or
                abs((row["offered_monotonic"] - row["scheduled_monotonic"]) - row["lateness_seconds"]) > 1e-6 or
                row["lateness_seconds"] > tolerance or
                row["request_started_monotonic"] < row["offered_monotonic"] or
                row["completed_monotonic"] < row["request_started_monotonic"] or
                abs((row["completed_monotonic"] - row["request_started_monotonic"]) -
                    row["request_duration_seconds"]) > 1e-6 or
                row["request_duration_seconds"] > request_timeout or
                (previous_completion is not None and row["request_started_monotonic"] < previous_completion)):
            raise CoreOracleError("sender_schedule_deadline_or_sequential_timing_invalid")
        previous_completion = row["completed_monotonic"]
        body = row.get("response_body_base64")
        try:
            decoded = base64.b64decode(body, validate=True) if isinstance(body, str) else None
        except ValueError as exc:
            raise CoreOracleError("sender_response_malformed") from exc
        if (row.get("payload_sha256") != source["payload_sha256"] or
                row.get("tenant") != source["tenant"] or
                row.get("acknowledgement") != "acknowledged" or
                row.get("http_status") not in (202, 207) or
                row.get("response_complete") is not True or decoded is None or
                classify_response({"status": row.get("http_status"), "body": decoded}) != "acknowledged"):
            raise CoreOracleError("sender_disposition_not_authenticated_ack")
        by_id[row["event_id"]] = row
    if set(by_id) != set(expected):
        raise CoreOracleError("sender_membership_incomplete")
    return expected, by_id


def _broker(manifest, expected, rows, topic, generation):
    if not isinstance(topic, str) or not topic or not isinstance(generation, str) or not GENERATION.fullmatch(generation):
        raise CoreOracleError("topic_generation_unverified")
    by_offset, by_id = {}, {}
    for row in rows:
        if (not isinstance(row, dict) or row.get("topic") != topic or
                type(row.get("partition")) is not int or row["partition"] != 0 or
                type(row.get("offset")) is not int or row["offset"] < 0 or row["offset"] in by_offset):
            raise CoreOracleError("broker_coordinate_invalid_or_duplicate")
        try:
            raw = base64.b64decode(row["payload_base64"], validate=True)
            event = json.loads(raw, object_pairs_hook=_pairs)
            headers = {key: base64.b64decode(value, validate=True).decode()
                       for key, value in row["headers_base64"].items()}
        except (ValueError, TypeError, KeyError, UnicodeError, AttributeError) as exc:
            raise CoreOracleError("broker_payload_or_headers_malformed") from exc
        ident = event.get("event_id") if isinstance(event, dict) else None
        source = expected.get(ident)
        if source is None or ident in by_id:
            raise CoreOracleError("broker_identity_missing_or_duplicate")
        submitted = json.loads(source["body"])
        if (headers != {"tenant_id": source["tenant"], "schema_version": "2",
                        "source_topic_generation": generation} or
                event.get("tenant_id") != source["tenant"] or event.get("identity_kind") != "client" or
                event.get("payload_hash") != source["semantic_hash"] or
                not broker_scalar_matches(event, submitted)):
            raise CoreOracleError("broker_payload_or_tenant_differs_from_manifest")
        if row["offset"] in by_offset:
            raise CoreOracleError("broker_offset_duplicate")
        by_offset[row["offset"]] = ident
        by_id[ident] = (row, raw)
    if set(by_id) != set(expected):
        raise CoreOracleError("broker_membership_differs_from_manifest")
    return by_id, by_offset


def _durable_source_ids(rows, expected, by_offset, topic, generation):
    # The snapshot source set carries broker coordinates. The caller checks
    # exact payload and identity equality against the physical attempts.
    source_ids = set()
    for row in rows:
        offset = row.get("source_offset")
        ident = by_offset.get(offset) if type(offset) is int else None
        if ident not in expected or ident in source_ids:
            raise CoreOracleError("durable_source_identity_missing_or_duplicate")
        if (row.get("tenant_id") != expected[ident]["tenant"] or
                row.get("source_topic") != topic or row.get("source_generation") != generation or
                row.get("generation_known") != 1 or row.get("source_partition") != 0):
            raise CoreOracleError("durable_source_coordinate_or_tenant_mismatch")
        source_ids.add(ident)
    return source_ids


def reconcile(manifest_path: Path, registration_path: Path, offer_path: Path,
              broker_path: Path, snapshot: Path, rebuild: Path, dlq_path: Path, topic: str,
              generation: str, task_id: str, evidence_root: Path) -> dict:
    try:
        manifest = _json(manifest_path)
        validate(manifest, registration_path)
        if (not re.fullmatch(r"m2a2-core-(?:c2a|c2b|c3|c4)-ci\.[A-Za-z0-9]{6}", task_id) or
                task_id.split("-core-")[1].split("-")[0] != manifest["scenario"]):
            raise CoreOracleError("task_identity_scenario_mismatch")
        if evidence_root.is_symlink() or not evidence_root.is_dir():
            raise CoreOracleError("evidence_root_missing_or_linked")
        retained_bytes = _tree_bytes(evidence_root)
        if retained_bytes > manifest["evidence_cap_bytes"]:
            raise CoreOracleError("registered_evidence_cap_exceeded")
        manifest["_retained_sha256"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        expected, offers = _acknowledgements(manifest, _json(offer_path))
        kafka, by_offset = _broker(manifest, expected, _jsonl(broker_path), topic, generation)
        c2 = verify_snapshot(snapshot)
        semantic = c2["semantic"]
        if (semantic["tenant_scope"] != manifest["tenant_scope"] or
                semantic["source_revision"] != manifest["source_revision"]):
            raise CoreOracleError("snapshot_scope_or_source_revision_mismatch")
        physical = []
        for chunk in semantic["chunks"]:
            physical.extend(_pairs_checked(line) for line in (snapshot / chunk["path"]).read_bytes().splitlines())
        sources = _json(snapshot / semantic["sources"]["path"])
        canonical = _json(snapshot / semantic["canonical"]["path"])
        conflicts = _json(snapshot / semantic["conflicts"]["path"])
        source_ids = _durable_source_ids(sources, expected, by_offset, topic, generation)
        if source_ids != set(expected) or conflicts:
            raise CoreOracleError("durable_membership_incomplete_or_conflicted")
        physical_ids = set()
        for row in physical:
            ident = row.get("event_id")
            if ident not in expected:
                raise CoreOracleError("physical_ledger_has_unregistered_identity")
            broker_row, original = kafka[ident]
            if (row.get("source_topic") != topic or row.get("source_generation") != generation or
                    row.get("source_partition") != 0 or row.get("source_offset") != broker_row["offset"] or
                    row.get("tenant_id") != expected[ident]["tenant"] or
                    row.get("payload_hash") != expected[ident]["semantic_hash"] or
                    row.get("payload_json", "").encode() != original):
                raise CoreOracleError("physical_ledger_attempt_differs_from_kafka")
            physical_ids.add(ident)
        if physical_ids != set(expected):
            raise CoreOracleError("physical_ledger_membership_incomplete")
        canonical_ids = [row.get("logical_key") for row in canonical]
        if (len(canonical_ids) != len(set(canonical_ids)) or
                set(canonical_ids) != {"client:" + ident for ident in expected} or
                any(row.get("tenant_id") != "tenant-a" for row in canonical)):
            raise CoreOracleError("canonical_membership_mismatch")
        frontiers = semantic.get("broker_frontiers")
        if (not isinstance(frontiers, list) or len(frontiers) != 1 or
                frontiers[0].get("source_topic") != topic or frontiers[0].get("source_generation") != generation or
                frontiers[0].get("source_partition") != 0 or
                frontiers[0].get("committed_next_offset") != frontiers[0].get("log_end_next_offset") or
                frontiers[0].get("log_end_next_offset") <= max(by_offset)):
            raise CoreOracleError("durable_frontier_not_fully_reconciled")
        inventory = []
        for path in sorted(evidence_root.rglob("*")):
            if path.is_file():
                inventory.append((path.relative_to(evidence_root).as_posix(),
                                  hashlib.sha256(path.read_bytes()).hexdigest()))
        evidence_sha = hashlib.sha256(json.dumps(inventory, separators=(",", ":")).encode()).hexdigest()
        runtime_sha = hashlib.sha256(json.dumps(manifest["runtime_provenance"],
            sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        dlq = _json(dlq_path)
        if dlq.get("offset") != 0:
            raise CoreOracleError("unexpected_durable_dlq_rejection")
        package = validate_package(snapshot, rebuild)
        reference = reference_from_c2(snapshot, c2, [])
        reducer = _json(rebuild / "rows.json")
        if reducer.get("semantic_sha256") != reference.get("semantic_sha256"):
            raise CoreOracleError("reducer_reference_checksum_mismatch")
        if manifest["scenario"] == "c2b":
            names = {json.loads(row["body"])["name"] for row in manifest["records"]}
            if len(names) != manifest["parameters"]["distinct_detector_keys"]:
                raise CoreOracleError("registered_detector_key_coverage_mismatch")
        total_payload_bytes = sum(row["bytes"] for row in manifest["records"])
        return {"version": 1, "status": "SOURCE_CORRECTNESS_PASS",
                "scenario": manifest["scenario"], "condition": manifest["condition"],
                "task_id": task_id, "run_id": manifest["run"],
                "protocol_revision": manifest["protocol_revision"],
                "registration_sha256": manifest["registration_sha256"],
                "pair_registration_sha256": manifest["pair_registration_sha256"],
                "runtime_provenance_sha256": runtime_sha,
                "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
                "source_membership_sha256": hashlib.sha256(json.dumps(
                    sorted(source_ids), separators=(",", ":")).encode()).hexdigest(),
                "schedule_sha256": hashlib.sha256(json.dumps(
                    [row["scheduled_offset_ns"] for row in manifest["records"]],
                    separators=(",", ":")).encode()).hexdigest(),
                "evidence_sha256": evidence_sha,
                "acknowledged_sources": len(offers), "broker_sources": len(kafka),
                "durable_sources": len(source_ids), "physical_ledger_rows": len(physical),
                "canonical_sources": len(canonical), "serialized_payload_bytes": total_payload_bytes,
                "broker_serialized_payload_bytes": sum(len(raw) for _, raw in kafka.values()),
                "broker_payload_sizes": [{"event_id": ident, "bytes": len(raw)}
                                         for ident, (_row, raw) in sorted(kafka.items())],
                "detector_key_count": len({json.loads(row["body"])["name"] for row in manifest["records"]}),
                "frontier": frontiers[0], "snapshot_id": c2["snapshot_id"],
                "reducer_semantic_sha256": reducer["semantic_sha256"],
                "reducer_package": package["envelope"]["rebuild_id"], "retained_evidence_bytes": retained_bytes}
    except (CoreOracleError, ValueError, OSError, KeyError, TypeError) as exc:
        return {"version": 1, "status": "FAIL", "reason": str(exc)[:256]}


def compare_c2a_pair(left_manifest, right_manifest, left_registration, right_registration,
                     left_report, right_report):
    """Compare measured Kafka payload bytes for registered C2a size strata."""
    validate_matched(left_manifest, right_manifest, left_registration, right_registration)
    order = {"size-0": 0, "size-8x128": 1, "size-20x256": 2}
    left_condition, right_condition = left_manifest["condition"], right_manifest["condition"]
    if (left_manifest["scenario"] != "c2a" or left_condition not in order or
            right_condition not in order or order[left_condition] >= order[right_condition]):
        raise CoreOracleError("C2a_pair_levels_invalid")
    def manifest_sha(value):
        raw = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
        return hashlib.sha256(raw).hexdigest()
    for report, manifest in ((left_report, left_manifest), (right_report, right_manifest)):
        if (not isinstance(report, dict) or report.get("status") != "SOURCE_CORRECTNESS_PASS" or
                report.get("scenario") != "c2a" or
                report.get("condition") != manifest["condition"] or
                report.get("manifest_sha256") != manifest_sha(manifest) or
                report.get("source_membership_sha256") != left_report.get("source_membership_sha256") or
                report.get("schedule_sha256") != left_report.get("schedule_sha256")):
            raise CoreOracleError("C2a_pair_correctness_or_identity_mismatch")
    left_bytes, right_bytes = (left_report.get("broker_serialized_payload_bytes"),
                               right_report.get("broker_serialized_payload_bytes"))
    if type(left_bytes) is not int or type(right_bytes) is not int or left_bytes >= right_bytes:
        raise CoreOracleError("C2a_actual_broker_byte_amplification_not_observed")
    return {"status": "C2A_SIZE_CONTRAST_PASS", "left_condition": left_condition,
            "right_condition": right_condition, "left_broker_bytes": left_bytes,
            "right_broker_bytes": right_bytes, "byte_delta": right_bytes - left_bytes,
            "threshold": "descriptive_only; no post-hoc amplification threshold"}


def compare_c2b_pair(left_manifest, right_manifest, left_registration, right_registration,
                     left_report, right_report, left_detector, right_detector):
    """Compare key cardinality with byte-identical non-key stimulus semantics."""
    validate_matched(left_manifest, right_manifest, left_registration, right_registration)
    if (left_manifest["scenario"] != "c2b" or
            (left_manifest["condition"], right_manifest["condition"]) != ("keys-256", "keys-1024")):
        raise CoreOracleError("C2b_pair_levels_invalid")
    def manifest_sha(value):
        raw = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
        return hashlib.sha256(raw).hexdigest()
    for report, manifest, detector in ((left_report, left_manifest, left_detector),
                                       (right_report, right_manifest, right_detector)):
        expected = manifest["parameters"]["distinct_detector_keys"]
        if (not isinstance(report, dict) or not isinstance(detector, dict) or
                report.get("status") != "SOURCE_CORRECTNESS_PASS" or report.get("scenario") != "c2b" or
                report.get("condition") != manifest["condition"] or
                report.get("manifest_sha256") != manifest_sha(manifest) or
                report.get("source_membership_sha256") != left_report.get("source_membership_sha256") or
                report.get("schedule_sha256") != left_report.get("schedule_sha256") or
                detector.get("status") != "C2B_DETECTOR_STATE_PASS" or
                detector.get("expected_keys") != expected or detector.get("tracked_keys") != expected or
                detector.get("evictions") != 0):
            raise CoreOracleError("C2b_source_or_processor_key_coverage_invalid")
    left_bytes, right_bytes = left_report.get("broker_serialized_payload_bytes"), right_report.get("broker_serialized_payload_bytes")
    if type(left_bytes) is not int or left_bytes != right_bytes:
        raise CoreOracleError("C2b_actual_broker_payload_shape_changed")
    left_capacity, right_capacity = (left_detector.get("configured_capacity"),
                                     right_detector.get("configured_capacity"))
    if type(left_capacity) is not int or left_capacity != right_capacity:
        raise CoreOracleError("C2b_processor_capacity_configuration_mismatch")
    return {"status": "C2B_CARDINALITY_CONTRAST_PASS", "keys_256": left_detector["tracked_keys"],
            "keys_1024": right_detector["tracked_keys"], "matched_broker_payload_bytes": left_bytes,
            "processor_capacity": left_capacity, "evictions": 0,
            "interpretation": "measured cardinality contrast; no extrapolation beyond registered key counts"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("manifest", "registration", "offers", "broker", "snapshot", "rebuild", "dlq", "evidence-root"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--task-id", required=True)
    args = parser.parse_args(argv)
    result = reconcile(args.manifest, args.registration, args.offers, args.broker,
                       args.snapshot, args.rebuild, args.dlq, args.topic, args.generation, args.task_id,
                       args.evidence_root)
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "SOURCE_CORRECTNESS_PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
