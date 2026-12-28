#!/usr/bin/env python3
"""C4 evidence checks for actual membership, Kafka frontiers and replay.

This module does not stop or restart ClickHouse. It evaluates receipts emitted
by the task-owned outage controller and the independent ledger/frontier
observers. Durable membership is joined by event identity and actual broker
coordinate; source ordinal and aggregate counts are never used as a proxy.
"""
from __future__ import annotations

import base64
import hashlib
import json
import re

from m2a2_core_manifest import broker_scalar_matches

TASK = re.compile(r"m2a2-core-c4-ci\.[A-Za-z0-9]{6}\Z")
GENERATION = re.compile(r"kafka-id:[0-9a-f]{32}\Z")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}\Z")


class C4EvidenceError(ValueError):
    pass


def _ids(rows, label):
    if not isinstance(rows, list):
        raise C4EvidenceError(f"{label}_not_a_list")
    result = {}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("event_id"), str):
            raise C4EvidenceError(f"{label}_row_invalid")
        ident = row["event_id"]
        if ident in result:
            raise C4EvidenceError(f"{label}_duplicate_identity")
        result[ident] = row
    return result


def _broker_members(manifest, broker_rows, task_id, *, require_complete=True):
    expected = {row["event_id"]: row for row in manifest["records"]}
    by_id = {}
    coordinates = set()
    topic = task_id + ".raw"
    for row in broker_rows:
        if (not isinstance(row, dict) or set(row) !=
                {"topic", "partition", "offset", "payload_base64", "headers_base64"} or
                row.get("topic") != topic or type(row.get("partition")) is not int or
                row["partition"] != 0 or type(row.get("offset")) is not int or row["offset"] < 0):
            raise C4EvidenceError("broker_coordinate_invalid")
        coord = (row["topic"], row["partition"], row["offset"])
        if coord in coordinates:
            raise C4EvidenceError("broker_coordinate_duplicated")
        coordinates.add(coord)
        try:
            raw = base64.b64decode(row["payload_base64"], validate=True)
            event = json.loads(raw)
            if not isinstance(row["headers_base64"], dict):
                raise ValueError("headers are not an object")
            headers = {key: base64.b64decode(value, validate=True).decode()
                       for key, value in row["headers_base64"].items()}
        except (ValueError, TypeError, KeyError, UnicodeError) as exc:
            raise C4EvidenceError("broker_payload_malformed") from exc
        ident = event.get("event_id") if isinstance(event, dict) else None
        if ident not in expected or ident in by_id:
            raise C4EvidenceError("broker_identity_missing_or_duplicate")
        source = expected[ident]
        source_event = json.loads(source["body"])
        if (headers != {"tenant_id": source.get("tenant"), "schema_version": "2",
                        "source_topic_generation": headers.get("source_topic_generation")} or
                event.get("tenant_id") != source.get("tenant") or
                event.get("identity_kind") != "client" or
                event.get("payload_hash") != source.get("semantic_hash") or
                not broker_scalar_matches(event, source_event)):
            raise C4EvidenceError("broker_payload_or_tenant_differs_from_manifest")
        generation = headers["source_topic_generation"]
        if not GENERATION.fullmatch(generation):
            raise C4EvidenceError("broker_generation_invalid")
        by_id[ident] = {"event_id": ident, "topic": topic, "generation": generation,
                        "partition": 0, "offset": row["offset"],
                        "payload_sha256": hashlib.sha256(raw).hexdigest()}
    if (require_complete and set(by_id) != set(expected)) or not by_id:
        raise C4EvidenceError("broker_membership_incomplete_or_empty")
    offsets = sorted(row["offset"] for row in by_id.values())
    if offsets != list(range(len(by_id))):
        raise C4EvidenceError("task_topic_offset_prefix_not_exactly_reconciled")
    return by_id


def _frontier(frontier, task_id, generation):
    if (not isinstance(frontier, dict) or frontier.get("task_id") != task_id or
            not isinstance(frontier.get("frontiers"), list)):
        raise C4EvidenceError("frontier_receipt_invalid")
    rows = [row for row in frontier["frontiers"] if isinstance(row, dict) and row.get("topic") == task_id + ".raw"]
    if len(rows) != 1:
        raise C4EvidenceError("raw_frontier_missing_or_duplicated")
    row = rows[0]
    if (row.get("generation") != generation or row.get("partition") != 0 or
            type(row.get("log_end_next_offset")) is not int or
            type(row.get("committed_next_offset")) is not int or
            row["committed_next_offset"] < 0 or row["log_end_next_offset"] < row["committed_next_offset"]):
        raise C4EvidenceError("raw_frontier_generation_or_offset_invalid")
    return row


def prepare_trigger(manifest, offer_receipts, broker_rows, durable_sources, frontier, task_id,
                    *, expected_durable_count=512):
    """Return the exact acknowledged-minus-durable set for the rehearsed trigger."""
    if not TASK.fullmatch(task_id) or manifest.get("scenario") != "c4":
        raise C4EvidenceError("task_or_scenario_invalid")
    if manifest.get("parameters", {}).get("durable_source_count") != expected_durable_count:
        raise C4EvidenceError("durable_trigger_count_differs_from_registration")
    expected_ids = {row["event_id"] for row in manifest["records"]}
    receipts = _ids(offer_receipts, "offer_receipts")
    if not set(receipts).issubset(expected_ids) or not receipts:
        raise C4EvidenceError("trigger_offer_membership_invalid")
    acked = {ident for ident, row in receipts.items() if row.get("acknowledgement") == "acknowledged"}
    if acked != set(receipts):
        raise C4EvidenceError("trigger_contains_nonacknowledged_offer_disposition")
    broker = _broker_members(manifest, broker_rows, task_id, require_complete=False)
    if set(broker) != acked:
        raise C4EvidenceError("trigger_broker_and_acknowledged_membership_differ")
    durable = _ids(durable_sources, "durable_sources")
    if not set(durable).issubset(set(broker)) or len(durable) < expected_durable_count:
        raise C4EvidenceError("durable_trigger_membership_count_or_identity_invalid")
    generations = {row["generation"] for row in broker.values()}
    if len(generations) != 1:
        raise C4EvidenceError("broker_topic_generation_not_constant")
    generation = next(iter(generations))
    raw_frontier = _frontier(frontier, task_id, generation)
    committed = raw_frontier["committed_next_offset"]
    if raw_frontier["log_end_next_offset"] != len(broker):
        raise C4EvidenceError("trigger_broker_prefix_differs_from_observed_log_end")
    for ident, row in broker.items():
        observed_durable = ident in durable
        offset_is_committed = row["offset"] < committed
        if offset_is_committed and not observed_durable:
            raise C4EvidenceError("ledger_membership_contradicts_committed_offset_frontier")
    for ident, source in durable.items():
        coord = broker[ident]
        if (source.get("source_topic") != coord["topic"] or
                source.get("source_generation") != coord["generation"] or
                source.get("source_partition") != coord["partition"] or
                source.get("source_offset") != coord["offset"]):
            raise C4EvidenceError("durable_source_coordinate_differs_from_broker")
    outstanding = sorted(acked - set(durable))
    if (not durable or committed < expected_durable_count or
            committed > raw_frontier["log_end_next_offset"] or
            len(outstanding) != len(broker) - len(durable)):
        raise C4EvidenceError("trigger_frontier_or_outstanding_membership_invalid")
    return {"version": 1, "task_id": task_id, "status": "REHEARSAL_TRIGGER_READY",
            "trigger_kind": "durable_source_count", "durable_source_count": len(durable),
            "committed_next_offset": committed,
            "log_end_next_offset": raw_frontier["log_end_next_offset"],
            "topic_generation": generation,
            "manifest_event_ids": sorted(expected_ids),
            "acknowledged_event_ids": sorted(acked),
            "broker_coordinates": {ident: broker[ident] for ident in sorted(broker)},
            "durable_event_ids": sorted(durable), "outstanding_event_ids": outstanding,
            "durable_uncommitted_event_ids": sorted(
                ident for ident in durable if broker[ident]["offset"] >= committed),
            "outstanding_membership_rule": "acknowledged-minus-durable-at-trigger-v1"}


def verify_outage_and_recovery(trigger, outage_receipt, during_frontiers, final_durable_sources,
                               final_frontier, broker_rows, physical_attempts, task_id, manifest):
    if trigger.get("task_id") != task_id or trigger.get("status") != "REHEARSAL_TRIGGER_READY":
        raise C4EvidenceError("trigger_receipt_invalid")
    if (not isinstance(outage_receipt, dict) or outage_receipt.get("task_id") != task_id or
            outage_receipt.get("status") != "OUTAGE_CAPTURED" or
            not CONTAINER_ID.fullmatch(str(outage_receipt.get("container_id", ""))) or
            outage_receipt.get("frontier_sample_interval_ms") !=
                manifest["parameters"]["frontier_sample_interval_ms"] or
            outage_receipt.get("removed") is not False or
            outage_receipt.get("same_container_restarted") is not True or
            type(outage_receipt.get("outage_started_monotonic_ns")) is not int or
            type(outage_receipt.get("outage_ended_monotonic_ns")) is not int or
            type(outage_receipt.get("restart_started_unix_ns")) is not int or
            type(outage_receipt.get("restart_ready_unix_ns")) is not int or
            outage_receipt["restart_ready_unix_ns"] < outage_receipt["restart_started_unix_ns"] or
            outage_receipt["outage_ended_monotonic_ns"] - outage_receipt["outage_started_monotonic_ns"] < 10_000_000_000):
        raise C4EvidenceError("outage_container_identity_or_duration_invalid")
    if not isinstance(during_frontiers, list) or len(during_frontiers) < 2:
        raise C4EvidenceError("outage_frontier_coverage_missing")
    observed = sorted(during_frontiers, key=lambda row: row.get("observed_monotonic_ns", -1))
    outage_start = outage_receipt["outage_started_monotonic_ns"]
    outage_end = outage_receipt["outage_ended_monotonic_ns"]
    previous_log_end = trigger["log_end_next_offset"]
    for row in observed:
        point = _frontier(row, task_id, trigger["topic_generation"])
        if (type(row.get("observed_monotonic_ns")) is not int or
                not outage_start <= row["observed_monotonic_ns"] <= outage_end or
                point["committed_next_offset"] != trigger["committed_next_offset"] or
                point["log_end_next_offset"] < previous_log_end):
            raise C4EvidenceError("frontier_advanced_or_observation_outside_outage")
        previous_log_end = point["log_end_next_offset"]
    if (observed[0]["observed_monotonic_ns"] > outage_start + 1_000_000_000 or
            observed[-1]["observed_monotonic_ns"] < outage_end - 1_000_000_000):
        raise C4EvidenceError("outage_frontiers_do_not_cover_interval_boundaries")
    expected_durable = set(trigger["durable_event_ids"])
    expected_all = set(trigger["manifest_event_ids"])
    if expected_all != {row["event_id"] for row in manifest.get("records", [])}:
        raise C4EvidenceError("trigger_manifest_membership_changed")
    final_broker = _broker_members(manifest, broker_rows, task_id, require_complete=True)
    coordinates = {ident: (row["topic"], row["partition"], row["offset"])
                   for ident, row in final_broker.items()}
    broker_by_coordinate = {coordinate: ident for ident, coordinate in coordinates.items()}
    final_ids = set()
    if not isinstance(final_durable_sources, list):
        raise C4EvidenceError("recovered_durable_source_projection_invalid")
    for source in final_durable_sources:
        if (not isinstance(source, dict) or source.get("tenant_id") != "tenant-a" or
                source.get("generation_known") != 1 or source.get("source_generation") != trigger["topic_generation"]
                or type(source.get("source_offset")) is not int or type(source.get("source_partition")) is not int):
            raise C4EvidenceError("recovered_ledger_provenance_invalid")
        coordinate = (source.get("source_topic"), source["source_partition"], source["source_offset"])
        ident = broker_by_coordinate.get(coordinate)
        if ident is None or ident in final_ids:
            raise C4EvidenceError("recovered_ledger_coordinate_differs_from_broker")
        final_ids.add(ident)
    if final_ids != expected_all:
        raise C4EvidenceError("recovered_durable_membership_lost_or_added_identity")
    for ident, coordinate in trigger["broker_coordinates"].items():
        recovered = final_broker.get(ident)
        if (recovered is None or coordinates[ident] !=
                (coordinate["topic"], coordinate["partition"], coordinate["offset"]) or
                recovered["payload_sha256"] != coordinate["payload_sha256"]):
            raise C4EvidenceError("trigger_broker_identity_changed_during_recovery")
    if set(coordinates) != expected_all:
        raise C4EvidenceError("final_broker_membership_incomplete")
    attempts_by_id = {}
    # ClickHouse and the controller share the host clock. Allow only the
    # truncation inherent in the ledger's DateTime64(3) precision.
    restart_floor_ms = outage_receipt["restart_started_unix_ns"] // 1_000_000
    for row in physical_attempts:
        ident = row.get("event_id") if isinstance(row, dict) else None
        if ident not in expected_all:
            raise C4EvidenceError("physical_replay_attempt_has_unregistered_identity")
        coord = coordinates[ident]
        if ((row.get("source_topic"), row.get("source_generation"),
             row.get("source_partition"), row.get("source_offset")) !=
                (coord[0], trigger["topic_generation"], coord[1], coord[2]) or
                type(row.get("written_at_ms")) is not int):
            raise C4EvidenceError("physical_recovery_attempt_does_not_match_task_source")
        if row["written_at_ms"] >= restart_floor_ms:
            attempts_by_id.setdefault(ident, 0)
            attempts_by_id[ident] += 1
    replay_required = {ident for ident, coord in coordinates.items()
                       if coord[2] >= trigger["committed_next_offset"]}
    if not replay_required.issubset(attempts_by_id):
        raise C4EvidenceError("uncommitted_kafka_membership_not_reprocessed_after_restart")
    final = _frontier(final_frontier, task_id, trigger["topic_generation"])
    if (final["committed_next_offset"] != final["log_end_next_offset"] or
            final["log_end_next_offset"] != len(expected_all)):
        raise C4EvidenceError("recovery_frontier_not_fully_drained")
    return {"version": 1, "task_id": task_id, "status": "REPLAY_MEMBERSHIP_PASS",
            "outage_duration_ns": outage_end - outage_start,
            "restart_readiness_ns": (outage_receipt["restart_ready_unix_ns"] -
                                     outage_receipt["restart_started_unix_ns"]),
            "backlog_sources_at_last_stopped_sample": previous_log_end - trigger["committed_next_offset"],
            "outage_observations": len(observed), "durable_sources_before": len(expected_durable),
            "replayed_outstanding_sources": len(replay_required),
            "durable_sources_after": len(final_ids),
            "physical_attempt_count_after_restart": sum(attempts_by_id.values()),
            "physical_attempt_count_total": len(physical_attempts),
            "physical_attempts_per_source": attempts_by_id,
            "final_frontier": final}
