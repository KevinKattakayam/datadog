#!/usr/bin/env python3
"""Build immutable source manifests only from a frozen M2A-2 registration.

This module does not admit or execute an experiment. It refuses provisional
configuration, so measurements cannot begin from the conflicting draft
population/rate values in the current design record. C3/C4 fault parameters
must also carry the digest of their completed feasibility rehearsal.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from fractions import Fraction
from pathlib import Path

from m2a2_smoke_fixture import compact, semantic_hash

MANIFEST_FORMAT = "m2a2-core-manifest-v1"
SEED = "m2a2-core-v1"
RUN_ID = re.compile(r"[A-Za-z0-9]{6}\Z")
EVENT_ID = re.compile(r"m2a2:core:[A-Za-z0-9]{6}:[0-9]{4}\Z")
SHA256 = re.compile(r"[0-9a-f]{64}\Z")
# Core C2 payloads retain the source manifest, actual broker bytes, durable
# snapshot and sampler evidence. This is a hard implementation ceiling, not an
# approval of any particular per-task cap; each run still binds an approved cap.
MAX_EVIDENCE_CAP = 64 << 20
MAX_REQUEST_BYTES = 64 << 20
RUNTIME_DIGESTS = frozenset(("ingestor_binary_sha256", "processor_binary_sha256",
    "kafkaready_binary_sha256",
    "topicid_binary_sha256", "groupoffset_binary_sha256", "rawobserver_binary_sha256",
    "reducer_binary_sha256", "kafka_image_sha256", "clickhouse_image_sha256",
    "ingestor_config_sha256", "processor_config_sha256", "kafka_nonsecret_config_sha256",
    "clickhouse_nonsecret_config_sha256", "resource_profile_sha256"))


class RegistrationError(ValueError):
    """The workload or fault parameters are not preregistered and complete."""


def _finite_number(value) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


def broker_scalar_matches(event: dict, submitted: dict) -> bool:
    # The Go Kafka envelope omits an empty tag map. Explicit null and
    # missing nonempty tags still fail the registered wire comparison.
    fields = ("schema_version", "event_id", "name", "host", "unit", "value", "timestamp")
    return (all(event.get(field) == submitted[field] for field in fields)
            and event.get("tags", {}) == submitted["tags"])


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise RegistrationError("duplicate registration JSON field")
        result[key] = value
    return result


def _approval_subject_sha(registration: dict) -> str:
    subject = dict(registration)
    subject["approval_record_sha256"] = ""
    raw = (json.dumps(subject, sort_keys=True, separators=(",", ":")) + "\n").encode()
    return hashlib.sha256(raw).hexdigest()


def _read_registration(path: Path, scenario: str, condition: str) -> tuple[dict, str]:
    try:
        raw = path.read_bytes()
        registration = json.loads(raw, object_pairs_hook=_pairs)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RegistrationError("registration is unreadable or malformed") from exc
    digest = hashlib.sha256(raw).hexdigest()
    if (not isinstance(registration, dict) or registration.get("status") != "registered" or
            registration.get("approval_status") != "approved" or
            registration.get("manifest_format") != MANIFEST_FORMAT or
            not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", str(registration.get("protocol_revision", ""))) or
            registration.get("scenario") != scenario or
            registration.get("condition") != condition or registration.get("seed") != SEED or
            type(registration.get("partitions")) is not int or registration.get("partitions") != 1):
        raise RegistrationError("condition is not bound to a matching frozen registration")
    approval_path = path.with_suffix(path.suffix + ".approval.json")
    try:
        approval_raw = approval_path.read_bytes()
        approval = json.loads(approval_raw, object_pairs_hook=_pairs)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RegistrationError("separate registration approval record is missing or malformed") from exc
    if (not isinstance(approval, dict) or set(approval) != {
            "status", "protocol_revision", "scenario", "condition", "pair_registration_sha256",
            "registration_subject_sha256"} or
            approval.get("status") != "approved" or
            approval.get("protocol_revision") != registration.get("protocol_revision") or
            approval.get("scenario") != scenario or approval.get("condition") != condition or
            approval.get("pair_registration_sha256") != registration.get("pair_registration_sha256") or
            approval.get("registration_subject_sha256") != _approval_subject_sha(registration) or
            hashlib.sha256(approval_raw).hexdigest() != registration.get("approval_record_sha256")):
        raise RegistrationError("approval record does not authorize this exact condition and paired protocol")
    required = {"status", "approval_status", "approval_record_sha256", "manifest_format",
                "protocol_revision", "scenario", "condition", "seed", "population",
                "partitions", "offered_rate_per_second", "duration_seconds", "schedule_lateness_ms",
                "drain_timeout_seconds", "request_timeout_ms", "tenant_scope",
                "parameters", "runtime_provenance", "evidence_cap_bytes", "max_record_bytes", "max_source_bytes", "pair_id",
                "pair_registration_sha256"}
    if scenario in ("c3", "c4"):
        required.add("rehearsal_sha256")
    if set(registration) != required:
        raise RegistrationError("registration fields are incomplete or unexpected")
    n, rate, duration = (registration["population"], registration["offered_rate_per_second"],
                         registration["duration_seconds"])
    expected_drain = {"c2a": 120, "c2b": 120, "c3": 180, "c4": 240}[scenario]
    if (type(n) is not int or n != 1024 or type(rate) is not int or rate != 40 or
            type(duration) not in (int, float) or duration != 25.6 or Fraction(str(duration)) * rate != n or
            type(registration["schedule_lateness_ms"]) is not int or
            not 1 <= registration["schedule_lateness_ms"] <= 5000 or
            type(registration["drain_timeout_seconds"]) is not int or
            registration["drain_timeout_seconds"] != expected_drain or
            type(registration["request_timeout_ms"]) is not int or
            not 100 <= registration["request_timeout_ms"] <= 120_000 or
            type(registration["evidence_cap_bytes"]) is not int or
            not 0 < registration["evidence_cap_bytes"] <= MAX_EVIDENCE_CAP or
            type(registration["max_record_bytes"]) is not int or
            not 0 < registration["max_record_bytes"] <= MAX_REQUEST_BYTES or
            type(registration["max_source_bytes"]) is not int or
            not 0 < registration["max_source_bytes"] <= registration["evidence_cap_bytes"] or
            registration["tenant_scope"] != ["tenant-a"] or
            not isinstance(registration["runtime_provenance"], dict) or
            set(registration["runtime_provenance"]) != RUNTIME_DIGESTS or
            any(not SHA256.fullmatch(str(value)) for value in registration["runtime_provenance"].values()) or
            not isinstance(registration["parameters"], dict) or
            not isinstance(registration["pair_id"], str) or
            not re.fullmatch(r"[A-Za-z0-9._:-]{1,96}", registration["pair_id"]) or
            not SHA256.fullmatch(str(registration["pair_registration_sha256"])) or
            not SHA256.fullmatch(str(registration["approval_record_sha256"])) or
            (scenario in ("c3", "c4") and
             not SHA256.fullmatch(str(registration.get("rehearsal_sha256", ""))))):
        raise RegistrationError("invalid registered population, schedule, scope, cap, or rehearsal digest")
    if scenario == "c2a":
        p = registration["parameters"]
        expected = {"tag_count", "tag_value_bytes", "fixed_detector_keys", "metric_name", "host", "unit", "value"}
        expected_condition = {"size-0": (0, 0), "size-8x128": (8, 128), "size-20x256": (20, 256)}
        if (condition not in expected_condition or set(p) != expected or type(p["tag_count"]) is not int or
                type(p["tag_value_bytes"]) is not int or type(p["fixed_detector_keys"]) is not int or
                p["fixed_detector_keys"] != 1 or
                (p["tag_count"], p["tag_value_bytes"]) != expected_condition[condition] or
                any(not isinstance(p[k], str) or not p[k] for k in ("metric_name", "host", "unit")) or
                not _finite_number(p["value"])):
            raise RegistrationError("C2a must register an approved size stratum and one isolated tenant")
    elif scenario == "c2b":
        p = registration["parameters"]
        expected_condition = {"keys-256": 256, "keys-1024": 1024}
        expected = {"distinct_detector_keys", "fixed_payload_shape", "metric_name_prefix", "host", "unit", "value", "tags"}
        if (condition not in expected_condition or set(p) != expected or
                type(p["distinct_detector_keys"]) is not int or
                p["distinct_detector_keys"] != expected_condition[condition] or n < p["distinct_detector_keys"] or
                p["fixed_payload_shape"] is not True or registration["tenant_scope"] != ["tenant-a"] or
                any(not isinstance(p[k], str) or not p[k] for k in ("metric_name_prefix", "host", "unit")) or
                not _finite_number(p["value"]) or not isinstance(p["tags"], dict) or
                any(not isinstance(k, str) or not isinstance(v, str) for k, v in p["tags"].items())):
            raise RegistrationError("C2b must register 256/1024 keys and fixed single-tenant payload shape")
    elif scenario == "c3":
        p = registration["parameters"]
        expected = {"response_hold_ms", "clickhouse_timeout_ms", "hold_after_request_count", "apply_fault",
                    "payload_templates", "payload_template_indices"}
        if (set(p) != expected or
                type(p["response_hold_ms"]) is not int or p["response_hold_ms"] <= 0 or
                type(p["clickhouse_timeout_ms"]) is not int or
                p["clickhouse_timeout_ms"] != 30_000 or
                p["clickhouse_timeout_ms"] <= p["response_hold_ms"] or
                type(p["hold_after_request_count"]) is not int or
                not 1 <= p["hold_after_request_count"] <= 4096 or
                type(p["apply_fault"]) is not bool or
                not _valid_payload_templates(p["payload_templates"], p["payload_template_indices"], n)):
            raise RegistrationError("C3 requires a rehearsed response hold below the real client timeout")
    elif scenario == "c4":
        p = registration["parameters"]
        expected = {"outage_seconds", "durable_source_count", "outstanding_membership_rule",
                    "frontier_sample_interval_ms", "apply_fault", "payload_templates", "payload_template_indices"}
        if (set(p) != expected or
                p["outage_seconds"] != 10 or type(p["durable_source_count"]) is not int or
                p["durable_source_count"] != 512 or
                p["outstanding_membership_rule"] != "acknowledged-minus-durable-at-trigger-v1" or
                type(p["frontier_sample_interval_ms"]) is not int or
                not 250 <= p["frontier_sample_interval_ms"] <= 1000 or
                type(p["apply_fault"]) is not bool or
                not _valid_payload_templates(p["payload_templates"], p["payload_template_indices"], n)):
            raise RegistrationError("C4 requires the rehearsed outage, durable-count trigger, sampling interval and membership rule")
    return registration, digest


def _valid_payload_templates(templates, indices, population):
    if (not isinstance(templates, list) or not templates or not isinstance(indices, list) or
            len(indices) != population or any(type(i) is not int or not 0 <= i < len(templates) for i in indices)):
        return False
    for item in templates:
        if (not isinstance(item, dict) or set(item) != {"name", "host", "unit", "value", "tags"} or
                any(not isinstance(item[k], str) or not item[k] for k in ("name", "host", "unit")) or
                not _finite_number(item["value"]) or not isinstance(item["tags"], dict) or
                any(not isinstance(k, str) or not isinstance(v, str) for k, v in item["tags"].items())):
            return False
    return True


def _tag_value(seed: str, record: int, key: int, length: int) -> str:
    token = hashlib.sha256(f"{seed}:{record}:{key}".encode()).hexdigest()
    return (token * ((length + len(token) - 1) // len(token)))[:length]


def _event(scenario: str, parameters: dict, run: str, timestamp: int, index: int) -> tuple[dict, str]:
    tenant = "tenant-a"
    if scenario == "c2a":
        name, host, unit, value = (parameters[k] for k in ("metric_name", "host", "unit", "value"))
        count, length = parameters["tag_count"], parameters["tag_value_bytes"]
        # C2a isolates serialized payload size while holding detector-key
        # cardinality constant. Per-record tag values would accidentally turn
        # the size experiment into a cardinality experiment.
        tags = {f"dimension_{i:02d}": _tag_value(SEED, 0, i, length)
                for i in range(count)}
    elif scenario == "c2b":
        key = index % parameters["distinct_detector_keys"]
        name = f"{parameters['metric_name_prefix']}.{key:04d}"
        host, unit, value, tags = (parameters[k] for k in ("host", "unit", "value", "tags"))
    else:
        template = parameters["payload_templates"][parameters["payload_template_indices"][index]]
        name, host, unit, value, tags = (template[k] for k in ("name", "host", "unit", "value", "tags"))
    return ({"schema_version": 2, "event_id": f"m2a2:core:{run}:{index:04d}",
             "name": name, "host": host, "unit": unit, "value": value,
             "timestamp": timestamp, "tags": tags}, tenant)


def generate(scenario: str, condition: str, run: str, timestamp: int,
             registration_path: Path, source_revision: str) -> dict:
    if scenario not in ("c2a", "c2b", "c3", "c4"):
        raise ValueError("unsupported M2A-2 core scenario")
    if not isinstance(condition, str) or not re.fullmatch(r"[a-z0-9-]+", condition):
        raise ValueError("invalid condition label")
    if (not RUN_ID.fullmatch(run) or type(timestamp) is not int or timestamp <= 0 or
            not re.fullmatch(r"[0-9a-f]{40,64}", str(source_revision))):
        raise ValueError("invalid run identity or timestamp")
    registration, reg_sha = _read_registration(registration_path, scenario, condition)
    records, total = [], 0
    for index in range(registration["population"]):
        event, tenant = _event(scenario, registration["parameters"], run, timestamp, index)
        body = compact(event)
        if len(body) > registration["max_record_bytes"]:
            raise RegistrationError("serialized source record exceeds registered cap")
        row = {"index": index, "event_id": event["event_id"], "tenant": tenant,
               "partition": 0, "body": body.decode("utf-8"), "bytes": len(body),
               "payload_sha256": hashlib.sha256(body).hexdigest(),
               "semantic_hash": semantic_hash(event, tenant),
               "scheduled_offset_ns": index * 1_000_000_000 // registration["offered_rate_per_second"]}
        records.append(row)
        total += len(body)
        if total > registration["max_source_bytes"]:
            raise RegistrationError("source manifest exceeds registered cap")
    manifest = {"version": 1, "manifest_format": MANIFEST_FORMAT,
                "protocol_revision": registration["protocol_revision"], "status": "prepared_only",
                "registration_sha256": reg_sha, "seed": SEED, "scenario": scenario,
                "approval_record_sha256": registration["approval_record_sha256"],
                "pair_id": registration["pair_id"],
                "pair_registration_sha256": registration["pair_registration_sha256"],
                "source_revision": source_revision,
                "condition": condition, "run": run, "population": registration["population"],
                "partitions": registration["partitions"], "timestamp": timestamp,
                "offered_rate_per_second": registration["offered_rate_per_second"],
                "duration_seconds": registration["duration_seconds"],
                "schedule_lateness_ms": registration["schedule_lateness_ms"],
                "drain_timeout_seconds": registration["drain_timeout_seconds"],
                "request_timeout_ms": registration["request_timeout_ms"],
                "tenant_scope": registration["tenant_scope"],
                "runtime_provenance": registration["runtime_provenance"],
                "parameters": registration["parameters"],
                "fault_schedule": registration["parameters"] if scenario in ("c3", "c4") else None,
                "evidence_cap_bytes": registration["evidence_cap_bytes"],
                "max_record_bytes": registration["max_record_bytes"],
                "max_source_bytes": registration["max_source_bytes"],
                "records": records}
    validate(manifest, registration_path)
    return manifest


def validate(manifest: dict, registration_path: Path) -> tuple:
    expected_fields = {"version", "manifest_format", "protocol_revision", "status",
                       "registration_sha256", "seed", "scenario", "approval_record_sha256",
                       "pair_id", "pair_registration_sha256", "source_revision", "condition",
                       "run", "population", "partitions", "timestamp", "offered_rate_per_second",
                       "duration_seconds", "schedule_lateness_ms", "drain_timeout_seconds",
                       "request_timeout_ms", "tenant_scope", "parameters", "fault_schedule",
                       "runtime_provenance",
                       "evidence_cap_bytes", "max_record_bytes", "max_source_bytes", "records"}
    if (not isinstance(manifest, dict) or set(manifest) != expected_fields or
            manifest.get("version") != 1 or manifest.get("seed") != SEED or
            manifest.get("manifest_format") != MANIFEST_FORMAT or manifest.get("status") != "prepared_only" or
            not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", str(manifest.get("protocol_revision", ""))) or
            not SHA256.fullmatch(str(manifest.get("registration_sha256", ""))) or
            not SHA256.fullmatch(str(manifest.get("pair_registration_sha256", ""))) or
            not re.fullmatch(r"[0-9a-f]{40,64}", str(manifest.get("source_revision", ""))) or
            not isinstance(manifest.get("pair_id"), str) or
            type(manifest.get("population")) is not int or manifest["population"] != 1024 or
            type(manifest.get("partitions")) is not int or manifest.get("partitions") != 1 or
            not RUN_ID.fullmatch(str(manifest.get("run", ""))) or
            type(manifest.get("timestamp")) is not int or manifest["timestamp"] <= 0 or
            not isinstance(manifest.get("records"), list) or len(manifest["records"]) != manifest["population"] or
            type(manifest.get("max_record_bytes")) is not int or
            not 0 < manifest["max_record_bytes"] <= MAX_REQUEST_BYTES or
            type(manifest.get("max_source_bytes")) is not int or
            not 0 < manifest["max_source_bytes"] <= manifest.get("evidence_cap_bytes", 0) or
            type(manifest.get("evidence_cap_bytes")) is not int or
            not 0 < manifest["evidence_cap_bytes"] <= MAX_EVIDENCE_CAP or
            type(manifest.get("offered_rate_per_second")) is not int or manifest["offered_rate_per_second"] != 40 or
            type(manifest.get("duration_seconds")) not in (int, float) or manifest["duration_seconds"] != 25.6 or
            type(manifest.get("schedule_lateness_ms")) is not int or
            not 1 <= manifest["schedule_lateness_ms"] <= 5000 or
            type(manifest.get("drain_timeout_seconds")) is not int or
            type(manifest.get("request_timeout_ms")) is not int or
            not 100 <= manifest["request_timeout_ms"] <= 120_000 or
            Fraction(str(manifest["duration_seconds"])) * manifest["offered_rate_per_second"] != manifest["population"]):
        raise ValueError("invalid core manifest header, schedule, or registration binding")
    scenario, run = manifest.get("scenario"), manifest["run"]
    if scenario not in ("c2a", "c2b", "c3", "c4"):
        raise ValueError("invalid core scenario")
    registered, registration_sha = _read_registration(registration_path, scenario, manifest.get("condition"))
    if manifest.get("fault_schedule") != (registered["parameters"] if scenario in ("c3", "c4") else None):
        raise ValueError("manifest fault schedule differs from its approved registration")
    for manifest_key, registration_key in (
            ("registration_sha256", None), ("approval_record_sha256", "approval_record_sha256"),
            ("pair_registration_sha256", "pair_registration_sha256"), ("pair_id", "pair_id"),
            ("protocol_revision", "protocol_revision"), ("population", "population"),
            ("partitions", "partitions"), ("offered_rate_per_second", "offered_rate_per_second"),
            ("duration_seconds", "duration_seconds"), ("schedule_lateness_ms", "schedule_lateness_ms"),
            ("drain_timeout_seconds", "drain_timeout_seconds"), ("tenant_scope", "tenant_scope"),
            ("request_timeout_ms", "request_timeout_ms"),
            ("parameters", "parameters"), ("runtime_provenance", "runtime_provenance"),
            ("evidence_cap_bytes", "evidence_cap_bytes"),
            ("max_record_bytes", "max_record_bytes"), ("max_source_bytes", "max_source_bytes")):
        expected = registration_sha if registration_key is None else registered[registration_key]
        if manifest.get(manifest_key) != expected:
            raise ValueError("manifest is stale or disagrees with approved registration")
    seen, total, result = set(), 0, []
    for index, row in enumerate(manifest["records"]):
        expected_offset = index * 1_000_000_000 // manifest["offered_rate_per_second"]
        if (not isinstance(row, dict) or set(row) != {"index", "event_id", "tenant", "partition", "body",
                                                       "bytes", "payload_sha256", "semantic_hash", "scheduled_offset_ns"} or
                type(row.get("index")) is not int or row.get("index") != index or
                not isinstance(row.get("event_id"), str) or
                row.get("event_id") != f"m2a2:core:{run}:{index:04d}" or
                not EVENT_ID.fullmatch(row.get("event_id", "")) or
                type(row.get("partition")) is not int or row.get("partition") != 0 or
                type(row.get("scheduled_offset_ns")) is not int or
                row.get("scheduled_offset_ns") != expected_offset or row["event_id"] in seen):
            raise ValueError("invalid or duplicate core identity or schedule")
        seen.add(row["event_id"])
        if not isinstance(row.get("body"), str) or not isinstance(row.get("tenant"), str):
            raise ValueError("core event body or tenant has an invalid type")
        raw = row["body"].encode("utf-8")
        if (len(raw) != row.get("bytes") or len(raw) > manifest.get("max_record_bytes", 0) or
                hashlib.sha256(raw).hexdigest() != row.get("payload_sha256")):
            raise ValueError("core payload length or digest mismatch")
        expected_event, expected_tenant = _event(scenario, registered["parameters"], run,
                                                 manifest["timestamp"], index)
        try:
            event = json.loads(raw, object_pairs_hook=_pairs)
        except (UnicodeError, json.JSONDecodeError, RegistrationError) as exc:
            raise ValueError("malformed or duplicate-key core event") from exc
        if (raw != compact(expected_event) or row.get("tenant") != expected_tenant or
                not isinstance(event, dict) or set(event) != {"schema_version", "event_id", "name", "host", "unit", "value", "timestamp", "tags"} or
                type(event.get("schema_version")) is not int or event.get("schema_version") != 2 or
                event.get("event_id") != row["event_id"] or
                event.get("timestamp") != manifest.get("timestamp") or
                row.get("tenant") not in manifest.get("tenant_scope", []) or
                semantic_hash(event, row["tenant"]) != row.get("semantic_hash")):
            raise ValueError("core event, tenant, or semantic hash mismatch")
        total += len(raw)
        result.append((row["event_id"], row["tenant"], row["payload_sha256"], row["semantic_hash"]))
    if total > manifest.get("max_source_bytes", 0):
        raise ValueError("core source bytes exceed the registered evidence cap")
    return tuple(result)


def validate_matched(left: dict, right: dict, left_registration: Path,
                     right_registration: Path) -> bool:
    left_rows, right_rows = validate(left, left_registration), validate(right, right_registration)
    if (left.get("scenario") != right.get("scenario") or left.get("protocol_revision") != right.get("protocol_revision") or
            left.get("population") != right.get("population") or
            left.get("offered_rate_per_second") != right.get("offered_rate_per_second") or
            left.get("duration_seconds") != right.get("duration_seconds") or
            left.get("tenant_scope") != right.get("tenant_scope") or
            left.get("partitions") != right.get("partitions") or
            left.get("run") != right.get("run") or
            left.get("timestamp") != right.get("timestamp") or
            left.get("pair_id") != right.get("pair_id") or
            left.get("pair_registration_sha256") != right.get("pair_registration_sha256")):
        raise ValueError("matched manifests do not share source registration and identity schedule")
    if left.get("runtime_provenance") != right.get("runtime_provenance"):
        raise ValueError("matched manifests differ in production binary, image or configuration provenance")
    if tuple((x[0], x[1]) for x in left_rows) != tuple((x[0], x[1]) for x in right_rows):
        raise ValueError("matched manifests differ in source identity or tenant schedule")
    scenario = left["scenario"]
    if scenario in ("c2a", "c2b") and left.get("condition") == right.get("condition"):
        raise ValueError("size/cardinality comparison must use distinct registered levels")
    if scenario in ("c3", "c4"):
        if left_rows != right_rows:
            raise ValueError("fault comparison changed source membership or payloads")
        if left["parameters"].get("apply_fault") == right["parameters"].get("apply_fault"):
            raise ValueError("fault comparison must contain one control and one registered treatment")
    if scenario == "c2a":
        for a, b in zip(left["records"], right["records"]):
            ea, eb = json.loads(a["body"]), json.loads(b["body"])
            if any(ea[k] != eb[k] for k in ("event_id", "name", "host", "unit", "value", "timestamp")):
                raise ValueError("C2a comparison changed a non-size field")
    if scenario == "c2b":
        for a, b in zip(left["records"], right["records"]):
            ea, eb = json.loads(a["body"]), json.loads(b["body"])
            if any(ea[k] != eb[k] for k in ("event_id", "host", "unit", "value", "timestamp", "tags")):
                raise ValueError("C2b comparison changed a non-cardinality field")
    return True


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=("c2a", "c2b", "c3", "c4"))
    parser.add_argument("condition")
    parser.add_argument("--run", required=True)
    parser.add_argument("--timestamp", required=True, type=int)
    parser.add_argument("--registration", required=True, type=Path)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        manifest = generate(args.scenario, args.condition, args.run, args.timestamp,
                            args.registration, args.source_revision)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        raw = (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode()
        with args.output.open("xb") as out:
            out.write(raw)
        args.output.chmod(0o600)
        print(json.dumps({"status": "prepared_only", "manifest_sha256": hashlib.sha256(raw).hexdigest(),
                          "population": manifest["population"], "scenario": args.scenario}, sort_keys=True))
        return 0
    except FileExistsError:
        print(json.dumps({"status": "rejected", "reason": "refusing to overwrite an existing manifest"}), file=sys.stderr)
        return 2
    except (ValueError, OSError) as exc:
        print(json.dumps({"status": "rejected", "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
