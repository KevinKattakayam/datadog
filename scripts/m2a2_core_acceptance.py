#!/usr/bin/env python3
"""Fail-closed aggregation for the registered C2a–C4 formal repetitions.

This does not close M2A-2: C1 formal repetition requirements and the reviewed
resource-budget worksheet remain separate required gates.
"""
from __future__ import annotations

import re

class AcceptanceError(ValueError):
    pass


PASS_GATES = ("correctness", "measurement", "resources", "cleanup", "provenance")


def aggregate(registration, reports):
    if (not isinstance(registration, dict) or registration.get("status") != "frozen" or
            registration.get("approval_status") != "approved" or
            type(registration.get("repetitions_per_condition")) is not int or
            registration["repetitions_per_condition"] != 3 or
            not isinstance(registration.get("protocol_revision"), str) or
            not isinstance(registration.get("condition_matrix"), dict)):
        raise AcceptanceError("final_core_registration_missing_or_incomplete")
    matrix = registration["condition_matrix"]
    required = {"c2a": {"size-0", "size-8x128", "size-20x256"},
                "c2b": {"keys-256", "keys-1024"},
                "c3": {"control", "treatment"},
                "c4": {"control", "treatment"}}
    if set(matrix) != set(required) or any(set(matrix[s]) != required[s] for s in required):
        raise AcceptanceError("registered_core_condition_matrix_incomplete_or_unexpected")
    expected_keys = {(scenario, condition, repetition)
                     for scenario, conditions in matrix.items()
                     for condition in conditions for repetition in (1, 2, 3)}
    by_key = {}
    for report in reports:
        if not isinstance(report, dict):
            raise AcceptanceError("formal_repetition_report_malformed")
        key = (report.get("scenario"), report.get("condition"), report.get("repetition"))
        if key not in expected_keys or key in by_key:
            raise AcceptanceError("formal_repetition_identity_missing_unexpected_or_duplicated")
        if (report.get("status") != "PASS" or report.get("protocol_revision") != registration["protocol_revision"] or
                any(report.get(gate) != "PASS" for gate in PASS_GATES) or
                not re.fullmatch(rf"m2a2-core-{key[0]}-ci\.[A-Za-z0-9]{{6}}", str(report.get("task_id", ""))) or
                not re.fullmatch(r"[A-Za-z0-9]{6}", str(report.get("run_id", ""))) or
                any(not re.fullmatch(r"[0-9a-f]{64}", str(report.get(field, "")))
                    for field in ("registration_sha256", "pair_registration_sha256",
                                  "runtime_provenance_sha256", "source_membership_sha256",
                                  "schedule_sha256", "evidence_sha256"))):
            raise AcceptanceError("formal_repetition_gate_or_provenance_failed")
        by_key[key] = report
    if set(by_key) != expected_keys:
        raise AcceptanceError("formal_repetition_matrix_incomplete")
    for scenario, conditions in matrix.items():
        for condition in conditions:
            independent = [by_key[(scenario, condition, repetition)] for repetition in (1, 2, 3)]
            if (len({row["task_id"] for row in independent}) != 3 or
                    len({row["run_id"] for row in independent}) != 3 or
                    len({row["evidence_sha256"] for row in independent}) != 3):
                raise AcceptanceError("formal_repetitions_not_independent")
        for repetition in (1, 2, 3):
            paired = [by_key[(scenario, condition, repetition)] for condition in conditions]
            for field in ("run_id", "pair_registration_sha256", "runtime_provenance_sha256",
                          "source_membership_sha256", "schedule_sha256"):
                if len({row[field] for row in paired}) != 1:
                    raise AcceptanceError(f"matched_pair_{field}_mismatch")
            if len({row["task_id"] for row in paired}) != len(paired):
                raise AcceptanceError("matched_conditions_reused_task_identity")
    return {"status": "CORE_FORMAL_REPETITIONS_PASS_PENDING_C1_AND_BUDGET_REVIEW",
            "protocol_revision": registration["protocol_revision"],
            "formal_repetitions": len(by_key), "conditions": sum(map(len, matrix.values())),
            "independent_repetitions_per_condition": 3,
            "M2A2_status": "NOT_ACCEPTED"}
