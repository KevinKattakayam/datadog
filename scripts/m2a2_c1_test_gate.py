#!/usr/bin/env python3
"""Fail-closed validation of verbose unittest completion evidence."""

import argparse
import re
import sys
from pathlib import Path


SUMMARY = re.compile(r"^Ran ([0-9]+) tests? in ([0-9]+(?:\.[0-9]+)?)s$")
CASE_START = re.compile(r"^(test\S*) \((scripts(?:\.[A-Za-z0-9_]+)+)\) \.\.\.(?: ?(.*))$")
CASE_LIKE = re.compile(r"^test\S* \(")
TERMINAL_RESULTS = {"ok", "FAIL", "ERROR", "expected failure", "unexpected success"}


def _result_marker(line):
    marker = line.strip()
    if marker in TERMINAL_RESULTS:
        return marker
    if marker.startswith("skipped "):
        return marker
    return None


def parse_unittest_log(log_text):
    """Return completed (test identity, result) pairs and structural errors.

    unittest writes each result marker after the test body. With stdout and
    stderr merged, test diagnostics can appear between the test prefix and its
    final marker. The parser therefore tracks one active test and recognizes
    only a complete standalone unittest result token, never a substring such
    as "ok" or "FAIL" inside diagnostics.
    """
    results = []
    errors = []
    active = None
    summary_lines = []

    for line_number, line in enumerate(log_text.splitlines(), start=1):
        summary = SUMMARY.fullmatch(line.strip())
        if summary:
            summary_lines.append((line_number, int(summary.group(1))))
            if active is not None:
                errors.append(f"test {active!r} has no result before the completion summary")
                active = None
            continue

        start = CASE_START.fullmatch(line)
        if start:
            if active is not None:
                errors.append(f"test {active!r} has no result before the next test")
                active = None
            identity = start.group(2)
            if any(previous == identity for previous, _ in results):
                errors.append(f"duplicate test identity {identity!r}")
            active = identity
            initial = start.group(3) or ""
            marker = _result_marker(initial)
            if marker is not None:
                results.append((active, marker))
                active = None
            continue

        if CASE_LIKE.match(line):
            errors.append(f"malformed test-result record on line {line_number}")
            continue

        marker = _result_marker(line)
        if marker is not None:
            if active is None:
                errors.append(f"orphan or duplicate result marker {marker!r} on line {line_number}")
            else:
                results.append((active, marker))
                active = None
            continue

        # Non-marker lines while a test is active are its diagnostic output.

    if active is not None:
        errors.append(f"test {active!r} is missing its final result marker")
    if len(summary_lines) != 1:
        errors.append("expected exactly one valid unittest completion summary")
        summary_count = None
    else:
        summary_count = summary_lines[0][1]
    return results, summary_count, errors


def validate(log_text, *, exit_code, minimum_tests, required_modules):
    errors = []
    if exit_code != 0:
        errors.append(f"unittest process exited with status {exit_code}")
    if minimum_tests < 1:
        errors.append("minimum test count must be positive")
    if not required_modules:
        errors.append("at least one required test module must be specified")

    results, summary_count, parse_errors = parse_unittest_log(log_text)
    errors.extend(parse_errors)
    if summary_count is not None and summary_count < minimum_tests:
        errors.append(f"test count {summary_count} is below required minimum {minimum_tests}")
    if summary_count is not None and len(results) != summary_count:
        errors.append(
            f"summary reports {summary_count} tests but log contains {len(results)} test results"
        )

    failed = [(name, result) for name, result in results if result != "ok"]
    if failed:
        errors.append("test results include failures, errors, skips, or unexpected successes")
    missing = sorted(
        module
        for module in set(required_modules)
        if not any(identity.startswith(module + ".") for identity, _ in results)
    )
    if missing:
        errors.append("required test modules did not execute: " + ", ".join(missing))

    # The final non-empty line must be the sole unskipped unittest terminator.
    completion = [line.strip() for line in log_text.splitlines() if line.strip()]
    if not completion or completion[-1] != "OK":
        errors.append("unittest output does not end with an unskipped OK completion")
    if completion.count("OK") != 1:
        errors.append("unittest output must contain exactly one final OK completion")
    if any(line.startswith("FAILED") or line.startswith("FAIL:") or line.startswith("ERROR:")
           or line.startswith("UNEXPECTED SUCCESS:") for line in completion):
        errors.append("unittest output contains a failure or error summary")

    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--exit-code", type=int, required=True)
    parser.add_argument("--minimum-tests", type=int, required=True)
    parser.add_argument("--required-module", action="append", default=[])
    args = parser.parse_args(argv)
    if args.minimum_tests < 1 or not args.required_module:
        parser.error("minimum-tests must be positive and at least one required-module is needed")
    try:
        log_text = args.log.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        print(f"test gate FAIL: cannot read unittest log: {exc}", file=sys.stderr)
        return 1
    errors = validate(
        log_text,
        exit_code=args.exit_code,
        minimum_tests=args.minimum_tests,
        required_modules=args.required_module,
    )
    if errors:
        for error in errors:
            print(f"test gate FAIL: {error}", file=sys.stderr)
        return 1
    print(f"test gate PASS: {len(parse_unittest_log(log_text)[0])} tests; required modules present; no skips")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
