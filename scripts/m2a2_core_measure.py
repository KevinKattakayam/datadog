#!/usr/bin/env python3
"""Evaluate fresh native-statistics generation coverage for registered windows.

Window boundaries, observation freshness and final scrape grace are supplied by
the frozen registration. This module never invents a window or treats an
unavailable statistic as a zero queue observation.
"""
from __future__ import annotations

import json
import math
from pathlib import Path

from m2_resource_evidence import native_observation, series


class CoreMeasurementError(ValueError):
    pass


def evaluate_native_coverage(samples, windows, *, role="consumer", freshness_seconds=30,
                             scrape_grace_seconds=2):
    if (role not in ("consumer", "alerts", "dlq") or
            type(freshness_seconds) is not int or not 1 <= freshness_seconds <= 30 or
            type(scrape_grace_seconds) is not int or not 0 <= scrape_grace_seconds <= 10 or
            not isinstance(windows, list) or not windows):
        raise CoreMeasurementError("registered_native_coverage_contract_invalid")
    normalized, names = [], set()
    for window in windows:
        if (not isinstance(window, dict) or set(window) != {"name", "start_unix_ns", "end_unix_ns"} or
                not isinstance(window["name"], str) or not window["name"] or window["name"] in names or
                type(window["start_unix_ns"]) is not int or type(window["end_unix_ns"]) is not int or
                window["start_unix_ns"] >= window["end_unix_ns"]):
            raise CoreMeasurementError("registered_native_window_invalid")
        names.add(window["name"])
        normalized.append(window)
    normalized.sort(key=lambda row: row["start_unix_ns"])
    if any(left["end_unix_ns"] > right["start_unix_ns"]
           for left, right in zip(normalized, normalized[1:])):
        raise CoreMeasurementError("registered_native_windows_overlap")
    generations = {window["name"]: {} for window in normalized}
    invalid = {window["name"]: 0 for window in normalized}
    for sample in samples:
        if not isinstance(sample, dict):
            raise CoreMeasurementError("resource_sample_malformed")
        observed_ns = sample.get("observed_unix_ns")
        if type(observed_ns) is not int or observed_ns <= 0:
            raise CoreMeasurementError("resource_sample_clock_invalid")
        window = next((w for w in normalized if w["start_unix_ns"] <= observed_ns <
                       w["end_unix_ns"] + scrape_grace_seconds * 1_000_000_000), None)
        if window is None:
            continue
        if sample.get("status") != "observed" or not isinstance(sample.get("metrics"), list):
            invalid[window["name"]] += 1
            continue
        scrape_ns = sample.get("metrics_scrape_unix_ns")
        if type(scrape_ns) is not int or not 0 < scrape_ns <= observed_ns:
            raise CoreMeasurementError("resource_sample_clock_invalid")
        try:
            values = series(sample["metrics"])
            observation = native_observation(values, role, scrape_ns)
        except ValueError as exc:
            raise CoreMeasurementError("native_statistics_metric_invalid") from exc
        if observation is None:
            invalid[window["name"]] += 1
            continue
        generation_seconds = observation["generated"]
        generation_ns = generation_seconds * 1_000_000_000
        if (observation["age_seconds"] > freshness_seconds or
                generation_ns < window["start_unix_ns"] or generation_ns >= window["end_unix_ns"] or
                (observed_ns - scrape_ns) > scrape_grace_seconds * 1_000_000_000):
            invalid[window["name"]] += 1
            continue
        generations[window["name"]].setdefault(generation_seconds, {
            "generated_unix_seconds": generation_seconds,
            "queue_bytes": observation["bytes"], "queue_records": observation["records"],
            "first_scrape_unix_ns": scrape_ns, "scrapes": 0})["scrapes"] += 1
    missing = [name for name, rows in generations.items() if not rows]
    if missing:
        raise CoreMeasurementError("native_generation_missing_for_windows:" + ",".join(missing))
    return {"status": "NATIVE_COVERAGE_PASS", "role": role,
            "windows": [{"name": row["name"], "distinct_generations": len(generations[row["name"]]),
                         "observations": sorted(generations[row["name"]].values(),
                                                 key=lambda item: item["generated_unix_seconds"]),
                         "invalid_or_unavailable_samples": invalid[row["name"]]}
                        for row in normalized],
            "interpretation": "point observations only; no continuous occupancy inference"}


def evaluate_file(samples_path: Path, registration: dict) -> dict:
    try:
        rows = [json.loads(line) for line in samples_path.read_text().splitlines() if line]
        contract = registration["native_coverage"]
        return evaluate_native_coverage(rows, contract["windows"], role=contract["role"],
                                        freshness_seconds=contract["freshness_seconds"],
                                        scrape_grace_seconds=contract["scrape_grace_seconds"])
    except (OSError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise CoreMeasurementError("native_sampler_or_registration_missing") from exc


def evaluate_detector_state(samples, expected_keys, *, drain_unix_ns, freshness_seconds=30):
    if (type(expected_keys) is not int or expected_keys not in (1, 256, 1024) or
            type(drain_unix_ns) is not int or drain_unix_ns <= 0 or
            type(freshness_seconds) is not int or not 1 <= freshness_seconds <= 30):
        raise CoreMeasurementError("registered_detector_measurement_contract_invalid")
    candidates = []
    for sample in samples:
        if not isinstance(sample, dict) or sample.get("status") != "observed":
            continue
        scrape_ns = sample.get("metrics_scrape_unix_ns")
        if type(scrape_ns) is not int or scrape_ns < drain_unix_ns:
            continue
        if type(sample.get("observed_unix_ns")) is not int or sample["observed_unix_ns"] < scrape_ns:
            raise CoreMeasurementError("detector_sample_clock_invalid")
        if sample["observed_unix_ns"] - scrape_ns > freshness_seconds * 1_000_000_000:
            continue
        if not isinstance(sample.get("metrics"), list):
            continue
        try:
            values = series(sample["metrics"])
        except ValueError as exc:
            raise CoreMeasurementError("detector_metric_series_invalid") from exc
        tracked = values.get(("processor_detector_series_tracked", ""))
        capacity = values.get(("processor_detector_series_capacity", ""))
        evictions = values.get(("processor_detector_evictions_total", ""))
        if None in (tracked, capacity, evictions):
            continue
        if any(not math.isfinite(value) or value < 0 or value != int(value)
               for value in (tracked, capacity, evictions)):
            raise CoreMeasurementError("detector_metric_value_invalid")
        candidates.append((scrape_ns, int(tracked), int(capacity), int(evictions)))
    if not candidates:
        raise CoreMeasurementError("fresh_post_drain_detector_state_missing")
    scrape_ns, tracked, capacity, evictions = max(candidates)
    if capacity < expected_keys or tracked != expected_keys or evictions != 0:
        raise CoreMeasurementError("detector_keys_unrepresented_or_unexpected_eviction")
    return {"status": "C2B_DETECTOR_STATE_PASS", "expected_keys": expected_keys,
            "tracked_keys": tracked, "configured_capacity": capacity,
            "evictions": evictions, "metrics_scrape_unix_ns": scrape_ns,
            "freshness_seconds": freshness_seconds}
