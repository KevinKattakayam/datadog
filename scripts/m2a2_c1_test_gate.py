#!/usr/bin/env python3
"""Fail-closed validation of verbose unittest completion evidence."""

import argparse
import re
import sys
from pathlib import Path


SUMMARY = re.compile(r"^Ran ([0-9]+) tests? in ([0-9]+(?:\.[0-9]+)?)s$", re.MULTILINE)
CASE = re.compile(
    r"^test[^\n]* \((scripts(?:\.[A-Za-z0-9_]+)+)\) \.\.\. (.+)$",
    re.MULTILINE,
)


def validate(log_text, *, exit_code, minimum_tests, required_modules):
    errors = []
    if exit_code != 0:
        errors.append(f"unittest process exited with status {exit_code}")

    summaries = list(SUMMARY.finditer(log_text))
    if len(summaries) != 1:
        errors.append("expected exactly one valid unittest completion summary")
        count = 0
    else:
        count = int(summaries[0].group(1))
        if count < minimum_tests:
            errors.append(f"test count {count} is below required minimum {minimum_tests}")

    cases = list(CASE.finditer(log_text))
    if len(cases) != count:
        errors.append(f"summary reports {count} tests but log contains {len(cases)} test results")
    case_names = [case.group(1) for case in cases]
    missing = sorted(
        module for module in set(required_modules)
        if not any(name.startswith(module + ".") for name in case_names)
    )
    if missing:
        errors.append("required test modules did not execute: " + ", ".join(missing))

    bad_results = [case.group(2) for case in cases if case.group(2) != "ok"]
    if bad_results:
        errors.append("test results include failures, errors, or skips")
    if re.search(r"^FAILED(?: \(|$)|^ERROR:|^FAIL:|^UNEXPECTED SUCCESS:", log_text, re.MULTILINE):
        errors.append("unittest output contains a failure or error marker")

    tail = log_text[summaries[0].end():].splitlines() if summaries else []
    completion = [line.strip() for line in tail if line.strip()]
    if completion != ["OK"]:
        errors.append("unittest output does not end with an unskipped OK completion")
    if re.search(r"\bskipped\s*=|\.\.\. skipped\b|^skipped=", log_text, re.MULTILINE):
        errors.append("unittest output contains an unexpected skip")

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
    count = SUMMARY.search(log_text).group(1)
    print(f"test gate PASS: {count} tests; required modules present; no skips")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
