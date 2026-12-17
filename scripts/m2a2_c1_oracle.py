#!/usr/bin/env python3
"""Independent C1-3 correctness and retained-evidence reconciliation.

This evaluator distinguishes incomplete execution evidence from contradictory
evidence. It never infers Kafka membership from HTTP responses or event order.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
from pathlib import Path
import re
import struct
import sys

from m1c_publication import PublicationError, reference_from_c2, validate_package
from m1c_snapshot_export import CaptureError, verify as verify_snapshot
from m2a2_c1_schedule import POPULATION, generate, schedule, classify_response
from m2a2_smoke_fixture import semantic_hash

VERSION = 1
MAX_EVIDENCE = 32 << 20
TASK = re.compile(r"m2a2-c1-(steady|burst)-ci\.([A-Za-z0-9]{6})\Z")
GENERATION = re.compile(r"kafka-id:[0-9a-f]{32}\Z")
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
REVISION = re.compile(r"[0-9a-f]{40}\Z")
TENANT = "tenant-a"
CONFIG = Path(__file__).with_name("m2a2_c1_manifest_config.json")


class IncompleteEvidence(Exception):
    """Evidence is absent or execution did not establish complete coverage."""


class ContradictoryEvidence(Exception):
    """Evidence is malformed, untrusted, or disagrees across independent sources."""


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ContradictoryEvidence("duplicate JSON object key")
        out[key] = value
    return out


def _json(path: Path):
    try:
        return json.loads(path.read_bytes(), object_pairs_hook=_pairs,
                          parse_constant=lambda value: (_ for _ in ()).throw(
                              ContradictoryEvidence("non-finite JSON value")))
    except FileNotFoundError as exc:
        raise IncompleteEvidence(f"missing required evidence: {path.name}") from exc
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ContradictoryEvidence(f"malformed JSON evidence: {path.name}") from exc


def _required(root: Path, name: str) -> Path:
    path = root / name
    if path.is_symlink() or not path.is_file():
        raise IncompleteEvidence(f"missing required evidence: {name}")
    return path


def _jsonl(path: Path):
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise IncompleteEvidence(f"unreadable required evidence: {path.name}") from exc
    if data and not data.endswith(b"\n"):
        raise ContradictoryEvidence(f"unterminated JSONL evidence: {path.name}")
    rows = []
    for number, line in enumerate(data.splitlines(), 1):
        if not line:
            raise ContradictoryEvidence(f"blank JSONL row in {path.name}:{number}")
        try:
            rows.append(json.loads(line, object_pairs_hook=_pairs))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise ContradictoryEvidence(f"malformed JSONL row in {path.name}:{number}") from exc
    return rows


def _clock_anchor(outcome: dict) -> tuple[int, int, int]:
    anchor = outcome.get("schedule_clock_anchor")
    if not isinstance(anchor, dict) or set(anchor) != {"unix_ns", "monotonic_ns", "uncertainty_ns"}:
        raise IncompleteEvidence("offer-to-ingestion clock bridge is missing")
    unix_ns, monotonic_ns, uncertainty_ns = (anchor.get("unix_ns"), anchor.get("monotonic_ns"),
                                              anchor.get("uncertainty_ns"))
    if (type(unix_ns) is not int or unix_ns <= 0 or type(monotonic_ns) is not int or
            monotonic_ns <= 0 or type(uncertainty_ns) is not int or
            not 0 <= uncertainty_ns <= 10_000_000):
        raise ContradictoryEvidence("offer-to-ingestion clock bridge is invalid or too uncertain")
    return unix_ns, monotonic_ns, uncertainty_ns


def _validate_ingestion_time(value, offer, anchor):
    if type(value) is not int or not 0 < value <= 253_402_300_799_999:
        raise ContradictoryEvidence("broker ingested_at_ms is not a supported integer timestamp")
    unix_ns, monotonic_ns, uncertainty_ns = anchor
    offered, completed = offer.get("offered_monotonic"), offer.get("completed_monotonic")
    if (type(offered) not in (int, float) or type(completed) not in (int, float) or
            not math.isfinite(offered) or not math.isfinite(completed) or completed < offered):
        raise ContradictoryEvidence("ingestion timestamp has no valid bounded offer timing")

    def wall_ns(monotonic_seconds):
        return unix_ns + round(monotonic_seconds * 1_000_000_000 - monotonic_ns)

    # PrepareEnvelope runs after the authenticated HTTP request reaches the
    # ingestor and before Kafka acknowledgement returns. UnixMilli truncates
    # sub-millisecond precision; allow that quantization plus the measured
    # clock-pairing uncertainty on both boundaries.
    margin = uncertainty_ns + 2_000_000
    lower = wall_ns(offered) - margin
    upper = wall_ns(completed) + margin
    observed = value * 1_000_000
    if not lower <= observed <= upper:
        raise ContradictoryEvidence("broker ingested_at_ms falls outside its authenticated offer/ack interval")


def _tree_size(root: Path, exclude: Path | None = None) -> int:
    size = 0
    for path in root.rglob("*"):
        if exclude is not None and path.absolute()==exclude.absolute():
            continue
        if path.is_symlink():
            raise ContradictoryEvidence("linked retained evidence path")
        if path.is_file():
            size += path.stat().st_size
            if size > MAX_EVIDENCE:
                raise ContradictoryEvidence("retained evidence exceeds 32 MiB")
    return size


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _row_result(name: str, status: str, detail=None):
    item = {"invariant": name, "status": status}
    if detail is not None:
        item["detail"] = detail
    return item


def _snapshot_rows(snapshot: Path, verified: dict):
    semantic = verified["semantic"]
    physical = []
    for chunk in semantic["chunks"]:
        path = snapshot / chunk["path"]
        for row in _jsonl(path):
            physical.append(row)
    sources = _json(snapshot / semantic["sources"]["path"])
    canonical = _json(snapshot / semantic["canonical"]["path"])
    conflicts = _json(snapshot / semantic["conflicts"]["path"])
    return physical, sources, canonical, conflicts


def _read_reducer(rebuild_root: Path, recorded_path: Path):
    directories = sorted(p for p in rebuild_root.glob("rebuild-*") if p.is_dir() and not p.is_symlink())
    if len(directories) != 1:
        raise IncompleteEvidence("expected exactly one sealed reducer package")
    directory = directories[0]
    try:
        recorded = recorded_path.read_text().strip()
    except OSError as exc:
        raise IncompleteEvidence("missing reducer output path receipt") from exc
    # The task directory is removed after cleanup; bind the retained package by
    # its immutable rebuild basename, not by trusting the stale absolute path.
    if Path(recorded).name != directory.name:
        raise ContradictoryEvidence("reducer output path receipt names a different package")
    return directory


def reconcile(evidence_dir: Path, *, report_path: Path | None = None) -> dict:
    """Reconcile one retained steady or burst fixture into a versioned report."""
    root = evidence_dir
    report = {"version": VERSION, "evaluator": "m2a2-c1-independent-oracle-v1",
              "fixture": {}, "provenance": {}, "invariants": [],
              "membership": {"duplicate_coordinates":0,"duplicate_offer_identities":[],
                             "duplicate_canonical_effects":0,"conflicts":0,
                             "unexpected_broker_identities":[],"missing_broker_identities":[]},
              "frontier": {}, "aggregates": {},
              "snapshot": {}, "reducer": {}, "correctness_outcome": "FAIL",
              "reasons": []}
    try:
        if root.is_symlink() or not root.is_dir():
            raise IncompleteEvidence("evidence directory is missing or linked")
        retained_bytes = _tree_size(root, report_path)
        report["provenance"]["retained_bytes"] = retained_bytes

        # The complete registered seed/configuration and exact per-arm manifest
        # are recomputed locally. Production values are never oracle inputs.
        config_path = _required(root, "registered-manifest-config.json")
        config_bytes = config_path.read_bytes()
        expected_config = CONFIG.read_bytes()
        if config_bytes != expected_config:
            raise ContradictoryEvidence("registered C1 configuration differs from the frozen configuration")
        config = json.loads(config_bytes)
        manifest_path = _required(root, "manifest.json")
        manifest = _json(manifest_path)
        manifest_fields={"version","seed","run","population","tenant","partitions","timestamp",
          "window_seconds","max_record_bytes","max_source_bytes","records","task_id","arm",
          "schedule_seconds","source_revision","manifest_config_sha256"}
        if not isinstance(manifest,dict) or set(manifest)!=manifest_fields:
            raise ContradictoryEvidence("manifest schema has missing or unexpected fields")
        task = manifest.get("task_id")
        match = TASK.fullmatch(task) if isinstance(task, str) else None
        arm = match.group(1) if match else None
        if not match or manifest.get("arm") != arm:
            raise ContradictoryEvidence("manifest task namespace and condition disagree")
        run_id = match.group(2)
        revision = manifest.get("source_revision")
        if not isinstance(revision, str) or not REVISION.fullmatch(revision):
            raise ContradictoryEvidence("manifest source revision is missing or invalid")
        if manifest.get("manifest_config_sha256") != _sha(config_bytes):
            raise ContradictoryEvidence("manifest configuration digest mismatch")
        try:
            expected_manifest = generate(run_id, manifest.get("timestamp"),
                                         now=manifest.get("timestamp"))
        except (ValueError, TypeError) as exc:
            raise ContradictoryEvidence("manifest timestamp or registered population is invalid") from exc
        if (manifest.get("version") != expected_manifest["version"] or
                manifest.get("seed") != expected_manifest["seed"] or
                manifest.get("population") != POPULATION or
                manifest.get("tenant") != TENANT or manifest.get("partitions") != 1 or
                manifest.get("window_seconds") != 80 or
                manifest.get("records") != expected_manifest["records"] or
                manifest.get("schedule_seconds") != schedule(arm)):
            raise ContradictoryEvidence("registered manifest differs from independently regenerated population")
        event_by_id = {row["event_id"]: row for row in expected_manifest["records"]}
        expected_ids = set(event_by_id)
        report["membership"]["expected_identity_count"]=len(expected_ids)
        report["fixture"] = {"task_id": task, "arm": arm, "run_id": run_id,
                              "manifest_sha256": _sha(manifest_path.read_bytes()),
                              "manifest_config_sha256": _sha(config_bytes),
                              "source_revision": revision, "expected_population": POPULATION,
                              "tenant": TENANT, "partition_count": 1,
                              "observation_window_seconds": 80}
        report["invariants"].append(_row_result("registered_manifest", "PASS",
                                                {"identity_count": POPULATION, "arm": arm}))

        outcome = _json(_required(root, "outcome.json"))
        if (outcome.get("version") != 1 or outcome.get("task_id") != task or
                outcome.get("arm") != arm or outcome.get("status") != "FIXTURE_COMPLETE_UNRECONCILED" or
                outcome.get("cleanup") != "PASS" or outcome.get("manifest")!="manifest.json"):
            raise IncompleteEvidence("fixture outcome is incomplete, failed, or bound to another task")
        stage_names={row.get("name") for row in outcome.get("stages",[]) if isinstance(row,dict) and row.get("status")=="PASS"}
        required_stages={"admission","manifest","task","services","readiness","clients","sampler",
                         "offer","drain","capture","sampler_shutdown"}
        if not required_stages<=stage_names:
            raise IncompleteEvidence("fixture outcome is missing required lifecycle stage receipts")
        if outcome.get("receipts") != "offer-receipts.json":
            raise ContradictoryEvidence("fixture outcome does not bind retained offer receipts")
        clock_anchor = _clock_anchor(outcome)
        report["invariants"].append(_row_result("fixture_completion_and_cleanup", "PASS"))

        receipts_doc = _json(_required(root, "offer-receipts.json"))
        offers = receipts_doc.get("receipts")
        report["membership"]["offer_receipt_count"]=len(offers) if isinstance(offers,list) else 0
        offered_ids=[row.get("event_id") for row in offers if isinstance(row,dict)] if isinstance(offers,list) else []
        valid_offered={ident for ident in offered_ids if isinstance(ident,str)}
        report["membership"]["missing_offer_identities"]=sorted(expected_ids-valid_offered)
        report["membership"]["unexpected_offer_identities"]=sorted(valid_offered-expected_ids)
        report["membership"]["duplicate_offer_identities"]=sorted(
            ident for ident in valid_offered if offered_ids.count(ident)>1)
        if (set(receipts_doc)!={"version","task_id","arm","window_seconds","start_monotonic","receipts"} or
                receipts_doc.get("version") != 1 or receipts_doc.get("task_id") != task or
                receipts_doc.get("arm") != arm or receipts_doc.get("window_seconds") != 80 or
                type(receipts_doc.get("start_monotonic")) not in (int, float) or
                not isinstance(offers, list) or len(offers) != POPULATION):
            raise IncompleteEvidence("offer receipt population is incomplete or mismatched")
        if type(outcome.get("schedule_elapsed_seconds")) not in (int,float) or not 0<=outcome["schedule_elapsed_seconds"]<=90:
            raise IncompleteEvidence("registered offer schedule exceeded its 90-second active bound")
        offsets = schedule(arm)
        seen_offer_ids = set()
        acked, nonack = set(), []
        receipts_by_id = {}
        for index, row in enumerate(offers):
            if not isinstance(row, dict):
                raise ContradictoryEvidence("offer receipt row is not an object")
            if set(row)!={"event_id","scheduled_offset_seconds","scheduled_monotonic","offered_monotonic",
                          "completed_monotonic","acknowledgement","http_status","response_bytes_observed",
                          "response_sha256","response_complete","response_body_base64","sender_error"}:
                raise ContradictoryEvidence("offer receipt row has missing or unexpected fields")
            ident = row.get("event_id")
            if ident not in expected_ids:
                report["membership"]["unexpected_offer_identities"]=sorted(
                    set(report["membership"]["unexpected_offer_identities"])|{str(ident)})
                raise ContradictoryEvidence("unexpected offered identity")
            if ident in seen_offer_ids:
                report["membership"]["duplicate_offer_identities"]=sorted(
                    set(report["membership"]["duplicate_offer_identities"])|{ident})
                raise ContradictoryEvidence("unexpected or duplicate offered identity")
            seen_offer_ids.add(ident)
            scheduled = row.get("scheduled_monotonic")
            offered = row.get("offered_monotonic")
            completed = row.get("completed_monotonic")
            expected_deadline = float(receipts_doc["start_monotonic"]) + offsets[index]
            if (row.get("scheduled_offset_seconds") != offsets[index] or
                    type(scheduled) not in (int, float) or abs(scheduled-expected_deadline)>1e-6 or
                    type(offered) not in (int, float) or offered-scheduled > .250 or
                    offered-scheduled < -.010 or type(completed) not in (int, float) or completed < offered):
                raise ContradictoryEvidence("actual offer timing violates registered schedule or 250 ms bound")
            encoded = row.get("response_body_base64")
            if encoded is None:
                response = None
                if row.get("response_bytes_observed") is not None or row.get("response_sha256") is not None:
                    raise ContradictoryEvidence("inconsistent absent HTTP response receipt")
            else:
                try: response = base64.b64decode(encoded, validate=True)
                except (ValueError, TypeError) as exc: raise ContradictoryEvidence("invalid HTTP response base64") from exc
                if (len(response)>4096 or row.get("response_bytes_observed") != len(response) or
                        row.get("response_sha256") != _sha(response)):
                    raise ContradictoryEvidence("HTTP response body digest or length mismatch")
            status = row.get("http_status")
            if status is not None and type(status) is not int:
                raise ContradictoryEvidence("invalid HTTP disposition status")
            observed_disposition = classify_response({"status":status,"body":response})
            if row.get("response_complete") is not True:
                observed_disposition = "ambiguous"
            if row.get("acknowledgement") != observed_disposition:
                raise ContradictoryEvidence("recorded HTTP acknowledgement contradicts retained response")
            if observed_disposition == "acknowledged": acked.add(ident)
            else: nonack.append({"event_id":ident,"disposition":observed_disposition,"http_status":status})
            receipts_by_id[ident]=row
        if seen_offer_ids != expected_ids:
            raise IncompleteEvidence("registered identities are missing from offer receipts")
        report["membership"]["offered_count"] = len(seen_offer_ids)
        report["membership"]["definitively_acknowledged_count"] = len(acked)
        report["membership"]["missing_acknowledged_identities"] = sorted(expected_ids-acked)
        report["membership"]["partial_or_ambiguous_acknowledgements"] = nonack
        report["invariants"].append(_row_result("offer_receipts_and_dispositions", "PASS",
                                                {"offered":len(seen_offer_ids),"acknowledged":len(acked),
                                                 "non_acknowledged":len(nonack)}))

        broker_path = _required(root, "broker-records.jsonl")
        broker_summary=_json(_required(root,"broker-records-summary.json"))
        broker = _jsonl(broker_path)
        topic = task + ".raw"
        generation_path = _required(root, "topic-generation.txt")
        generation = generation_path.read_text().strip()
        if not GENERATION.fullmatch(generation):
            raise ContradictoryEvidence("invalid retained raw topic generation")
        coords, broker_by_id, payload_bytes = set(), {}, 0
        unexpected_ids = []
        for row in broker:
            if (not isinstance(row,dict) or set(row)!={"topic","partition","offset","payload_base64","headers_base64"} or
                    row.get("topic")!=topic or type(row.get("partition")) is not int or row["partition"]!=0 or
                    type(row.get("offset")) is not int or row["offset"]<0):
                raise ContradictoryEvidence("raw broker row has invalid topic or coordinate")
            coordinate=(row["topic"],row["partition"],row["offset"])
            if coordinate in coords:
                report["membership"]["duplicate_coordinates"]+=1
                raise ContradictoryEvidence("duplicate broker source coordinate")
            coords.add(coordinate)
            try:
                raw=base64.b64decode(row["payload_base64"],validate=True)
                header_raw=row["headers_base64"]
                headers={key:base64.b64decode(value,validate=True).decode("utf-8")
                         for key,value in header_raw.items()}
                event=json.loads(raw,object_pairs_hook=_pairs)
            except (ValueError,TypeError,UnicodeError,AttributeError,json.JSONDecodeError) as exc:
                raise ContradictoryEvidence("malformed raw broker payload or trusted headers") from exc
            payload_bytes+=len(raw)
            if payload_bytes>8<<20: raise ContradictoryEvidence("decoded broker payload exceeds 8 MiB")
            ident=event.get("event_id") if isinstance(event,dict) else None
            if ident not in expected_ids:
                unexpected_ids.append(ident);continue
            expected_wire_fields={"schema_version","event_id","identity_kind","ingested_at_ms",
                                  "name","host","unit","value","timestamp","tags",
                                  "tenant_id","payload_hash"}
            if set(event)!=expected_wire_fields:
                raise ContradictoryEvidence("broker event schema has missing or unexpected fields")
            if (type(event.get("schema_version")) is not int or event["schema_version"] != 2 or
                    not isinstance(event.get("event_id"), str) or
                    event.get("identity_kind") != "client" or
                    not isinstance(event.get("name"), str) or not isinstance(event.get("host"), str) or
                    not isinstance(event.get("unit"), str) or
                    type(event.get("value")) not in (int, float) or
                    not math.isfinite(event["value"]) or type(event.get("timestamp")) is not int or
                    not isinstance(event.get("tags"), dict) or
                    any(not isinstance(k, str) or not isinstance(v, str)
                        for k, v in event["tags"].items()) or
                    not isinstance(event.get("tenant_id"), str) or
                    not isinstance(event.get("payload_hash"), str)):
                raise ContradictoryEvidence("broker scalar-v2 envelope has invalid field types or identity metadata")
            if ident in broker_by_id: raise ContradictoryEvidence("duplicate broker logical identity")
            expected=json.loads(event_by_id[ident]["body"])
            for field in ("schema_version","event_id","name","host","unit","timestamp","tags"):
                if event.get(field)!=expected[field]:
                    raise ContradictoryEvidence(f"broker semantic payload differs from manifest: {field}")
            if float(event["value"]) != float(expected["value"]):
                raise ContradictoryEvidence("broker semantic payload differs from manifest: value")
            _validate_ingestion_time(event["ingested_at_ms"], receipts_by_id[ident], clock_anchor)
            digest=semantic_hash(expected,TENANT)
            if event.get("tenant_id")!=TENANT or event.get("payload_hash")!=digest or event_by_id[ident]["semantic_hash"]!=digest:
                raise ContradictoryEvidence("trusted tenant or semantic identity hash mismatch")
            if headers!={"tenant_id":TENANT,"schema_version":"2","source_topic_generation":generation}:
                raise ContradictoryEvidence("broker trusted headers or topic generation mismatch")
            broker_by_id[ident]={"coordinate":coordinate,"payload":raw,"event":event,
                                 "semantic_hash":digest}
        if unexpected_ids:
            report["membership"]["unexpected_broker_identities"]=unexpected_ids
            raise ContradictoryEvidence("unexpected broker identities: "+repr(unexpected_ids[:8]))
        if (set(broker_summary)!={"version","records","source_bytes","evidence_bytes","coordinates_unique","topic","partition"} or
                broker_summary.get("version")!=1 or broker_summary.get("topic")!=topic or
                broker_summary.get("partition")!=0 or broker_summary.get("records")!=len(broker) or
                broker_summary.get("source_bytes")!=payload_bytes or
                broker_summary.get("evidence_bytes")!=broker_path.stat().st_size or
                broker_summary.get("coordinates_unique") is not True):
            raise ContradictoryEvidence("broker capture summary disagrees with retained raw records")
        missing_broker=sorted(expected_ids-set(broker_by_id))
        report["membership"]["missing_broker_identities"]=missing_broker
        report["membership"].update({"broker_count":len(broker_by_id),"broker_missing":missing_broker,
                                     "broker_unexpected":unexpected_ids,
                                     "broker_source_payload_bytes":payload_bytes,
                                     "broker_coordinates_unique":len(coords)==len(broker)})
        report["invariants"].append(_row_result("broker_membership_and_trusted_metadata",
            "PASS" if not missing_broker else "INCOMPLETE", {"broker_count":len(broker_by_id),"missing":len(missing_broker)}))
        if missing_broker:
            raise IncompleteEvidence("broker membership is missing registered identities")
        if not acked.issubset(set(broker_by_id)):
            raise ContradictoryEvidence("definitive HTTP acknowledgement absent from observed broker membership")
        captured_coords=outcome.get("capture",{}).get("coordinates")
        actual_coords=sorted((row["coordinate"][1],row["coordinate"][2]) for row in broker_by_id.values())
        if (not isinstance(captured_coords,list) or len(captured_coords)!=len(actual_coords) or
                sorted((row.get("partition"),row.get("offset")) for row in captured_coords)!=actual_coords):
            raise ContradictoryEvidence("fixture capture coordinates differ from independently observed broker records")

        # Verify the current broker observation and the drain receipt independently.
        frontier_doc=_json(_required(root,"frontier-current.json"))
        drain=_json(_required(root,"drain-result.json"))
        if (set(frontier_doc)!={"version","task_id","observed_unix_ns","frontiers"} or
                frontier_doc.get("version")!=1 or frontier_doc.get("task_id")!=task or
                set(drain)!={"version","task_id","drained","drain_started_unix_ns","completed_unix_ns","final_frontiers","ledger"} or
                drain.get("task_id")!=task or drain.get("drained") is not True):
            raise IncompleteEvidence("drain or broker frontier receipt is incomplete")
        ledger_drain=drain.get("ledger")
        if (type(frontier_doc.get("observed_unix_ns")) is not int or
                type(drain.get("drain_started_unix_ns")) is not int or
                type(drain.get("completed_unix_ns")) is not int or
                not drain["drain_started_unix_ns"]<drain["completed_unix_ns"]<=frontier_doc["observed_unix_ns"] or
                not isinstance(ledger_drain,dict) or set(ledger_drain)!={"version","task_id","observed_unix_ns","physical_attempts","distinct_sources"} or
                ledger_drain.get("version")!=1 or ledger_drain.get("task_id")!=task or
                type(ledger_drain.get("observed_unix_ns")) is not int or
                not drain["drain_started_unix_ns"]<ledger_drain["observed_unix_ns"]<=drain["completed_unix_ns"] or
                type(ledger_drain.get("physical_attempts")) is not int or ledger_drain["physical_attempts"]<POPULATION or
                ledger_drain.get("distinct_sources")!=POPULATION):
            raise ContradictoryEvidence("drain completion or ledger receipt is malformed or stale")
        frontier_rows=frontier_doc.get("frontiers")
        drain_rows=drain.get("final_frontiers")
        expected_topics={topic,task+".alerts",task+".dlq"}
        if not isinstance(frontier_rows,list) or not isinstance(drain_rows,list) or len(frontier_rows)!=3 or len(drain_rows)!=3:
            raise ContradictoryEvidence("frontier evidence must contain exactly three C1 topics")
        normalized={}
        for row in frontier_rows:
            expected_front_fields={"topic","generation","partition","log_end_next_offset"}
            if isinstance(row,dict) and row.get("topic")==topic:
                expected_front_fields.add("committed_next_offset")
            if (not isinstance(row,dict) or row.get("topic") not in expected_topics or
                    set(row)!=expected_front_fields or
                    row.get("topic") in normalized or row.get("partition")!=0 or
                    not GENERATION.fullmatch(row.get("generation","")) or
                    type(row.get("log_end_next_offset")) is not int or row["log_end_next_offset"]<0):
                raise ContradictoryEvidence("invalid or duplicate current topic frontier")
            if row["topic"]==topic and type(row.get("committed_next_offset")) is not int:
                raise ContradictoryEvidence("raw committed frontier is missing")
            normalized[row["topic"]]=row
        if set(normalized)!=expected_topics or normalized[topic]["generation"]!=generation:
            raise ContradictoryEvidence("frontier topics or raw generation mismatch")
        drain_by_topic={r.get("topic"):r for r in drain_rows if isinstance(r,dict)}
        if set(drain_by_topic)!=expected_topics:
            raise ContradictoryEvidence("drain frontier topic set mismatch")
        for name,current in normalized.items():
            prior=drain_by_topic[name]
            for field in ("generation","partition","log_end_next_offset"):
                if prior.get(field)!=current.get(field):
                    raise ContradictoryEvidence("drain and final frontier observations disagree")
            if name==topic and prior.get("committed_next_offset")!=current.get("committed_next_offset"):
                raise ContradictoryEvidence("drain and final committed offsets disagree")
        raw_front=normalized[topic]
        if raw_front["committed_next_offset"]!=raw_front["log_end_next_offset"]:
            raise IncompleteEvidence("consumer committed frontier has not reached observed log end")
        broker_offsets={row["coordinate"][2] for row in broker_by_id.values()}
        end=raw_front["log_end_next_offset"]
        if (len(broker_offsets)!=POPULATION or end!=POPULATION or broker_offsets!=set(range(end))):
            raise ContradictoryEvidence("fresh one-partition raw topic contains gaps or unexpected offsets")
        if any(normalized[name]["log_end_next_offset"]!=0 for name in (task+".alerts",task+".dlq")):
            raise ContradictoryEvidence("unexpected alert or DLQ records observed")
        report["frontier"]={"topic":topic,"generation":generation,"partition":0,
                             "committed_next_offset":raw_front["committed_next_offset"],
                             "log_end_next_offset":end,"alerts_log_end":normalized[task+".alerts"]["log_end_next_offset"],
                             "dlq_log_end":normalized[task+".dlq"]["log_end_next_offset"]}
        report["invariants"].append(_row_result("broker_frontier_reconciliation","PASS",report["frontier"]))

        # Sealed snapshot is verified from bytes, not from the exporter receipt.
        snapshots=root/"snapshots"
        if snapshots.is_symlink() or not snapshots.is_dir():
            raise IncompleteEvidence("missing sealed snapshot directory")
        snapshot_dirs=sorted(p for p in snapshots.glob("snapshot-*") if p.is_dir() and not p.is_symlink())
        if len(snapshot_dirs)!=1: raise IncompleteEvidence("exactly one sealed snapshot is required")
        snapshot=snapshot_dirs[0]
        verified=verify_snapshot(snapshot)
        snapshot_receipt=_json(_required(root,"snapshot-verified.json"))
        capture_receipt=_json(_required(root,"snapshot-capture.json"))
        semantic=verified["semantic"]
        expected_window={"start_ms":manifest["timestamp"]*1000,"end_ms":manifest["timestamp"]*1000+80000}
        execution=verified.get("execution",{})
        boundary=execution.get("boundary",{})
        stopped=boundary.get("stopped_processors",[]) if isinstance(boundary,dict) else []
        capture_path=Path(capture_receipt.get("snapshot_dir",""))
        if (set(snapshot_receipt)!={"snapshot_id","verified"} or snapshot_receipt.get("verified") is not True or
                set(capture_receipt)!={"snapshot_id","snapshot_dir"} or
                snapshot_receipt.get("snapshot_id")!=verified["snapshot_id"] or
                capture_receipt.get("snapshot_id")!=verified["snapshot_id"] or
                capture_path.name!=snapshot.name or capture_path.parent.name!="snapshots" or
                semantic.get("source_revision")!=revision or semantic.get("tenant_scope")!=[TENANT] or
                semantic.get("window")!=expected_window or
                not isinstance(semantic.get("broker_frontiers"),list) or
                execution.get("kind")!="broker-quiet-v1" or
                boundary.get("task_id")!=task or boundary.get("active_ledger_inserts")!=0 or
                not isinstance(stopped,list) or not stopped or any(not isinstance(item,dict) for item in stopped) or
                any(item.get("group_stopped") is not True for item in stopped) or
                execution.get("broker_frontiers_observed") is not True):
            raise ContradictoryEvidence("snapshot task, revision, tenant, time window or capture provenance mismatch")
        snap_front=semantic["broker_frontiers"]
        if len(snap_front)!=1:
            raise ContradictoryEvidence("snapshot must bind exactly one raw source partition frontier")
        expected_snap_front={"source_topic":topic,"source_generation":generation,"generation_known":1,
                             "source_partition":0,"committed_next_offset":end,"log_end_next_offset":end}
        if snap_front[0]!=expected_snap_front:
            raise ContradictoryEvidence("snapshot broker frontier differs from final observed frontier")
        processor_status=_json(_required(root,"processor-runner-status.json"))
        processor_identity=_json(_required(root,"processor-identity.json"))
        if (set(processor_status)!={"monitor_pid","group_id","group_stopped"} or
                type(processor_status.get("monitor_pid")) is not int or processor_status["monitor_pid"]<=1 or
                type(processor_status.get("group_id")) is not int or processor_status["group_id"]<=1 or
                processor_status.get("group_stopped") is not True or
                set(processor_identity)!={"task_id","role","monitor_pid","monitor_start_ticks","status_file"} or
                processor_identity.get("task_id")!=task or processor_identity.get("role")!="processor" or
                processor_identity.get("monitor_pid")!=processor_status.get("monitor_pid") or
                not isinstance(processor_identity.get("monitor_start_ticks"),str) or
                not processor_identity["monitor_start_ticks"].isdigit() or
                not isinstance(processor_identity.get("status_file"),str) or
                Path(processor_identity["status_file"]).name!="processor-runner-status.json" or
                len(stopped)!=1 or stopped[0].get("monitor_pid")!=processor_status["monitor_pid"] or
                stopped[0].get("group_id")!=processor_status["group_id"]):
            raise ContradictoryEvidence("stopped processor identity does not match sealed snapshot quiet point")
        physical,sources,canonical,conflicts=_snapshot_rows(snapshot,verified)
        ledger_count=_json(_required(root,"ledger-count-final.json"))
        if (set(ledger_count)!={"version","task_id","observed_unix_ns","physical_attempts","distinct_sources"} or
                ledger_count.get("version")!=1 or ledger_count.get("task_id")!=task or
                type(ledger_count.get("observed_unix_ns")) is not int or
                ledger_count.get("observed_unix_ns")!=ledger_drain["observed_unix_ns"] or
                ledger_count.get("distinct_sources")!=POPULATION or
                ledger_count.get("physical_attempts")!=len(physical) or len(physical)<POPULATION):
            raise ContradictoryEvidence("durable ledger count receipt disagrees with sealed physical rows")
        expected_source_coords={(TENANT,topic,generation,1,0,row["coordinate"][2])
                                for row in broker_by_id.values()}
        source_coords={(r.get("tenant_id"),r.get("source_topic"),r.get("source_generation"),
                        r.get("generation_known"),r.get("source_partition"),r.get("source_offset")) for r in sources}
        if source_coords!=expected_source_coords or len(sources)!=POPULATION:
            raise ContradictoryEvidence("durable distinct source membership differs from broker membership")
        attempts_by_coord={}
        expected_by_coord={item["coordinate"]:(ident,item) for ident,item in broker_by_id.items()}
        for row in physical:
            coord=(row["source_topic"],row["source_partition"],row["source_offset"])
            if coord not in expected_by_coord:
                raise ContradictoryEvidence("physical ledger attempt has no broker coordinate")
            ident,broker_item=expected_by_coord[coord]
            if (row["tenant_id"]!=TENANT or row["source_generation"]!=generation or
                    row["generation_known"]!=1 or row["event_id"]!=ident or
                    row["payload_hash"]!=broker_item["semantic_hash"] or
                    row["semantic_fingerprint"]!=broker_item["semantic_hash"] or
                    row["payload_json"].encode("utf-8")!=broker_item["payload"]):
                raise ContradictoryEvidence("physical ledger attempt differs from original broker source")
            attempts_by_coord.setdefault(coord,0);attempts_by_coord[coord]+=1
        if set(attempts_by_coord)!=set(broker_by_id[item]["coordinate"] for item in broker_by_id):
            raise ContradictoryEvidence("durable ledger is missing one or more source coordinates")
        expected_canonical={"client:"+ident for ident in expected_ids}
        canonical_keys={r.get("logical_key") for r in canonical}
        report["membership"]["duplicate_canonical_effects"]=len(canonical)-len(canonical_keys)
        if len(canonical)!=POPULATION or canonical_keys!=expected_canonical or conflicts:
            report["membership"]["conflicts"]=len(conflicts)
            raise ContradictoryEvidence("canonical logical membership is incomplete, duplicated or conflicted")
        if any(r.get("tenant_id")!=TENANT or r.get("semantic_fingerprint")!=event_by_id[r["logical_key"][7:]]["semantic_hash"]
               for r in canonical):
            raise ContradictoryEvidence("canonical tenant or semantic identity mismatch")
        report["membership"].update({"durable_source_count":len(sources),"physical_attempt_count":len(physical),
                                     "physical_retry_attempts":len(physical)-len(sources),
                                     "canonical_count":len(canonical),"conflict_count":len(conflicts),
                                     "dlq_records":normalized[task+".dlq"]["log_end_next_offset"]})
        report["snapshot"]={"snapshot_id":verified["snapshot_id"],"source_revision":revision,
                            "tenant_scope":semantic["tenant_scope"],"window":semantic["window"],
                            "physical_attempt_count":len(physical),
                            "physical_scan_sha256":semantic["physical_scan_sha256"],
                            "sources_sha256":semantic["sources"]["sha256"],
                            "canonical_sha256":semantic["canonical"]["sha256"],
                            "conflicts_sha256":semantic["conflicts"]["sha256"]}
        report["invariants"].append(_row_result("durable_ledger_and_canonical_membership","PASS",
            {"sources":len(sources),"physical_attempts":len(physical),"physical_retries":len(physical)-len(sources),
             "canonical":len(canonical),"conflicts":len(conflicts)}))
        report["invariants"].append(_row_result("sealed_snapshot_integrity_and_provenance","PASS",
                                                  {"snapshot_id":verified["snapshot_id"]}))

        # M1C's independent exact-rational reference computes expected values
        # from the sealed physical attempts. The production reducer is only the
        # observed result under comparison.
        rebuild_root=root/"rebuilds-c1"
        if rebuild_root.is_symlink() or not rebuild_root.is_dir():
            raise IncompleteEvidence("missing retained reducer package directory")
        rebuild=_read_reducer(rebuild_root,_required(root,"reducer-result-path.txt"))
        package=validate_package(snapshot,rebuild)
        c3=json.loads((rebuild/"manifest.json").read_bytes(),object_pairs_hook=_pairs)
        if (c3["semantic"]["snapshot_id"]!=verified["snapshot_id"] or
                c3["semantic"]["code_revision"]!=revision or c3["semantic"]["dimension_tags"]!=[]):
            raise ContradictoryEvidence("reducer package provenance differs from fixture snapshot")
        expected_aggregates=reference_from_c2(snapshot,verified,[])
        observed_rows=package["rows"]
        expected_rows=expected_aggregates["rows"]
        actual_normalized=[]
        for row in observed_rows:
            converted={key:row[key] for key in ("tenant_id","name","unit","host","tag_dimensions","window","start_ms","count")}
            for field in ("sum","min","max","average"):
                converted[field+"_hex"]=struct.unpack(">d",bytes.fromhex(row[field+"_bits"]))[0].hex()
            actual_normalized.append(converted)
        if actual_normalized!=expected_rows or package["envelope"]["semantic_sha256"]!=expected_aggregates["semantic_sha256"]:
            raise ContradictoryEvidence("reducer hour/day aggregates differ from independent exact-rational reference")
        report["aggregates"]={"scope":{"tenant":TENANT,"window":expected_window,
                                  "source_revision":revision,"topic":topic,
                                  "topic_generation":generation,"partition":0,
                                  "committed_next_offset":raw_front["committed_next_offset"],
                                  "log_end_next_offset":raw_front["log_end_next_offset"]},
                              "expected_rows":expected_rows,"observed_row_count":len(observed_rows),
                              "semantic_sha256":expected_aggregates["semantic_sha256"],
                              "windows":sorted({row["window"] for row in expected_rows}),
                              "population_value_count":POPULATION}
        report["reducer"]={"rebuild_id":c3["rebuild_id"],"snapshot_id":c3["semantic"]["snapshot_id"],
                           "code_revision":c3["semantic"]["code_revision"],
                           "output_sha256":c3["semantic"]["output_sha256"],
                           "semantic_sha256":c3["semantic"]["semantic_sha256"]}
        report["invariants"].append(_row_result("independent_hour_day_aggregates","PASS",
                                                  {"rows":len(expected_rows),"semantic_sha256":expected_aggregates["semantic_sha256"]}))
        report["invariants"].append(_row_result("reducer_package_integrity_and_provenance","PASS",
                                                  {"rebuild_id":c3["rebuild_id"]}))

        report["provenance"].update({"offer_receipts_sha256":_sha(_required(root,"offer-receipts.json").read_bytes()),
                                     "broker_records_sha256":_sha(broker_path.read_bytes()),
                                     "frontier_sha256":_sha(_required(root,"frontier-current.json").read_bytes()),
                                     "drain_sha256":_sha(_required(root,"drain-result.json").read_bytes()),
                                     "evidence_sha256":{
                                         name:_sha((root/name).read_bytes()) for name in (
                                             "registered-manifest-config.json","manifest.json","outcome.json",
                                             "offer-receipts.json","broker-records.jsonl",
                                             "broker-records-summary.json","topic-generation.txt",
                                             "frontier-current.json","drain-result.json",
                                             "ledger-count-final.json","snapshot-capture.json",
                                             "snapshot-verified.json","processor-runner-status.json",
                                             "processor-identity.json","reducer-result-path.txt",
                                             str(snapshot.relative_to(root)/"manifest.json"),
                                             str(rebuild.relative_to(root)/"manifest.json"),
                                             str(rebuild.relative_to(root)/"rows.json"))}})
        if nonack:
            raise IncompleteEvidence("partial or ambiguous HTTP acknowledgement prevents complete correctness PASS")
        if acked!=expected_ids or set(broker_by_id)!=expected_ids:
            raise IncompleteEvidence("registered population was not definitively acknowledged and broker-reconciled")
        report["membership"]["missing_acknowledged_identities"]=sorted(expected_ids-acked)
        report["correctness_outcome"]="PASS"
    except IncompleteEvidence as exc:
        report["correctness_outcome"]="INCOMPLETE"
        report["reasons"].append(str(exc))
        report["invariants"].append(_row_result("evidence_completeness","INCOMPLETE",str(exc)[:500]))
    except (ContradictoryEvidence, CaptureError, PublicationError, ValueError, KeyError,
            TypeError, AssertionError, OSError) as exc:
        report["correctness_outcome"]="FAIL"
        report["reasons"].append(f"{type(exc).__name__}: {str(exc)[:500]}")
        report["invariants"].append(_row_result("evidence_consistency","FAIL",report["reasons"][-1]))
    except Exception as exc:
        report["correctness_outcome"]="FAIL"
        report["reasons"].append(f"unexpected evaluator error {type(exc).__name__}: {str(exc)[:500]}")
        report["invariants"].append(_row_result("evaluator_execution","FAIL",report["reasons"][-1]))
    report["invariants"].append(_row_result("overall_correctness",report["correctness_outcome"],
                                            report["reasons"][0] if report["reasons"] else None))
    return report


def main() -> int:
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence_dir",type=Path)
    parser.add_argument("--output",type=Path,help="report path (default EVIDENCE_DIR/reconciliation.json)")
    args=parser.parse_args()
    output=args.output or args.evidence_dir/"reconciliation.json"
    if output.is_symlink():
        print("C1 oracle refused linked report path",file=sys.stderr);return 2
    report=reconcile(args.evidence_dir,report_path=output)
    output.parent.mkdir(parents=True,exist_ok=True)
    encoded=json.dumps(report,sort_keys=True,separators=(",",":"))+"\n"
    if report.get("provenance",{}).get("retained_bytes",0)+len(encoded.encode())>MAX_EVIDENCE:
        report["correctness_outcome"]="FAIL"
        report["reasons"].append("reconciliation report would exceed the 32 MiB retained evidence cap")
        report["invariants"][-1]=_row_result("overall_correctness","FAIL",report["reasons"][-1])
        encoded=json.dumps(report,sort_keys=True,separators=(",",":"))+"\n"
    output.write_text(encoded)
    print(json.dumps({"correctness_outcome":report["correctness_outcome"],
                      "report":str(output),"reasons":report["reasons"]},sort_keys=True))
    return 0 if report["correctness_outcome"]=="PASS" else 1


if __name__=="__main__":
    raise SystemExit(main())
