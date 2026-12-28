#!/usr/bin/env python3
"""Fail-closed workflow decisions for retained C1 arm evidence."""
import argparse
import json
from pathlib import Path


def _read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def record_arm(evidence, fixture_rc, oracle_rc, measurement_rc, cleanup_rc):
    evidence = Path(evidence)
    fixture = _read_json(evidence / "outcome.json")
    failure_receipt = _read_json(evidence / "outcome-failure.json")
    if isinstance(failure_receipt, dict) and failure_receipt.get("status") == "FAIL":
        fixture = failure_receipt
    manifest = _read_json(evidence / "manifest.json")
    correctness = _read_json(evidence / "reconciliation.json")
    measurement = _read_json(evidence / "measurement-report.json")
    row = {
        "version": 1,
        "fixture_exit_code": fixture_rc,
        "outcome_fixture_exit_code": fixture.get("fixture_exit_code") if isinstance(fixture, dict) else None,
        "oracle_exit_code": oracle_rc,
        "measurement_exit_code": measurement_rc,
        "fallback_cleanup_exit_code": cleanup_rc,
        "fixture_status": fixture.get("status") if isinstance(fixture, dict) else "MISSING_OR_INVALID",
        "expected_arm": evidence.name,
        "fixture_arm": fixture.get("arm") if isinstance(fixture, dict) else None,
        "manifest_arm": manifest.get("arm") if isinstance(manifest, dict) else None,
        "fixture_failed_stage": fixture.get("failed_stage") if isinstance(fixture, dict) else None,
        "fixture_error": fixture.get("error") if isinstance(fixture, dict) else None,
        "fixture_message": fixture.get("message") if isinstance(fixture, dict) else None,
        "fixture_cleanup": fixture.get("cleanup") if isinstance(fixture, dict) else "UNKNOWN",
        "fixture_cleanup_error": fixture.get("cleanup_error") if isinstance(fixture, dict) else None,
        "fixture_evidence_error": fixture.get("evidence_error") if isinstance(fixture, dict) else None,
        "correctness_report_present": isinstance(correctness, dict),
        "correctness_outcome": correctness.get("correctness_outcome") if isinstance(correctness, dict) else None,
        "measurement_report_present": isinstance(measurement, dict),
        "measurement_outcome": measurement.get("measurement_outcome") if isinstance(measurement, dict) else None,
    }
    complete_status = row["fixture_status"] == "FIXTURE_COMPLETE_UNRECONCILED"
    manifest_complete = row["expected_arm"] in ("steady", "burst") and \
        row["fixture_arm"] == row["expected_arm"] and row["manifest_arm"] == row["expected_arm"]
    correctness_complete = (
        row["correctness_report_present"]
        and correctness.get("evaluator") == "m2a2-c1-independent-oracle-v1"
        and correctness.get("correctness_outcome") in ("PASS", "INCOMPLETE", "FAIL")
    ) if isinstance(correctness, dict) else False
    measurement_complete = (
        row["measurement_report_present"]
        and measurement.get("evaluator") == "m2a2-c1-independent-measurement-v1"
        and measurement.get("measurement_outcome") in ("PASS", "INCONCLUSIVE", "FAIL", "BLOCKED")
    ) if isinstance(measurement, dict) else False
    row["correctness_report_complete"] = correctness_complete
    row["measurement_report_complete"] = measurement_complete
    reports_exist = correctness_complete and measurement_complete and manifest_complete
    row["pair_eligible"] = bool(
        fixture_rc == 0 and row["outcome_fixture_exit_code"] == fixture_rc
        and oracle_rc == 0 and measurement_rc == 0 and cleanup_rc == 0
        and complete_status and row["fixture_cleanup"] == "PASS" and reports_exist
    )
    row["execution_outcome"] = (
        "PASS" if row["pair_eligible"] else
        "BLOCKED" if row["fixture_status"] == "BLOCKED" and fixture_rc != 0 else
        "FAIL"
    )
    if not row["pair_eligible"]:
        row["reason"] = "C1 arm execution, required report, or verified cleanup gate failed"
    (evidence / "arm-execution.json").write_text(
        json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n"
    )
    return row


def pair_is_eligible(steady_dir, burst_dir):
    rows = [_read_json(Path(path) / "arm-execution.json") for path in (steady_dir, burst_dir)]
    return all(isinstance(row, dict) and row.get("pair_eligible") is True for row in rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    arm = sub.add_parser("arm")
    arm.add_argument("evidence", type=Path)
    for name in ("fixture", "oracle", "measurement", "cleanup"):
        arm.add_argument(f"--{name}-exit", type=int, required=True)
    pair = sub.add_parser("pair-eligible")
    pair.add_argument("steady", type=Path)
    pair.add_argument("burst", type=Path)
    args = parser.parse_args()
    if args.command == "arm":
        row = record_arm(args.evidence, args.fixture_exit, args.oracle_exit,
                         args.measurement_exit, args.cleanup_exit)
        print(json.dumps(row, sort_keys=True))
        raise SystemExit(0 if row["pair_eligible"] else 1)
    eligible = pair_is_eligible(args.steady, args.burst)
    print("PAIR_READY" if eligible else "PAIR_SUPPRESSED")
    raise SystemExit(0 if eligible else 1)


if __name__ == "__main__":
    main()
