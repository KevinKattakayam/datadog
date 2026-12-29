"""Decode bounded finalobserver output without trusting record counts alone."""
import base64
import binascii
import json
import math
import re


class BrokerEvidenceError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise BrokerEvidenceError(message)


def unique_object(pairs):
    out = {}
    for key, value in pairs:
        require(key not in out, "duplicate JSON field")
        out[key] = value
    return out


def decode_b64(value):
    require(isinstance(value, str) and len(value) <= 6 * 1024 * 1024, "invalid encoded value")
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise BrokerEvidenceError("invalid base64") from exc


def decode(snapshot):
    require(isinstance(snapshot, dict) and set(snapshot) == {"topic", "topic_uuid", "partitions", "records"},
            "invalid snapshot shape")
    topic, generation = snapshot["topic"], snapshot["topic_uuid"]
    require(isinstance(topic, str) and topic and isinstance(generation, str)
            and re.fullmatch(r"kafka-id:[0-9a-f]{32}", generation) is not None, "invalid topic identity")
    partitions, records = snapshot["partitions"], snapshot["records"]
    require(isinstance(partitions, list) and 0 < len(partitions) <= 128 and isinstance(records, list)
            and len(records) <= 2048, "unbounded snapshot")
    intervals = {}
    for row in partitions:
        require(isinstance(row, dict) and set(row) == {"partition", "start_offset", "end_offset"},
                "invalid partition shape")
        part, start, end = row["partition"], row["start_offset"], row["end_offset"]
        require(type(part) is int and part >= 0 and part not in intervals
                and type(start) is int and type(end) is int and 0 <= start <= end
                and end - start <= 2048, "invalid partition interval")
        intervals[part] = (start, end)
    require(sum(end - start for start, end in intervals.values()) <= 2048, "oversized interval")
    observed = set()
    decoded = []
    total_bytes = 0
    for row in records:
        require(isinstance(row, dict) and set(row) == {"topic", "partition", "offset", "key_base64", "payload_base64", "headers"},
                "invalid record shape")
        part, offset = row["partition"], row["offset"]
        require(row["topic"] == topic and type(part) is int and part in intervals and type(offset) is int
                and intervals[part][0] <= offset < intervals[part][1] and (part, offset) not in observed,
                "unexpected or duplicate record coordinate")
        observed.add((part, offset))
        payload, key = decode_b64(row["payload_base64"]), decode_b64(row["key_base64"])
        total_bytes += len(payload) + len(key)
        require(isinstance(row["headers"], list) and len(row["headers"]) <= 32, "invalid headers")
        headers = {}
        for header in row["headers"]:
            require(isinstance(header, dict) and set(header) == {"key_base64", "value_base64"}, "invalid header")
            raw_key = decode_b64(header["key_base64"])
            try:
                header_key = raw_key.decode("utf-8")
            except UnicodeError as exc:
                raise BrokerEvidenceError("invalid header key") from exc
            require(header_key not in headers, "duplicate header")
            headers[header_key] = decode_b64(header["value_base64"])
            total_bytes += len(raw_key) + len(headers[header_key])
        require(total_bytes <= 4 * 1024 * 1024, "broker evidence exceeds byte limit")
        try:
            metric = json.loads(payload, object_pairs_hook=unique_object,
                                parse_constant=lambda _: (_ for _ in ()).throw(BrokerEvidenceError("nonfinite JSON")))
        except (ValueError, UnicodeError) as exc:
            raise BrokerEvidenceError("invalid broker payload") from exc
        require(isinstance(metric, dict), "invalid metric object")
        tenant, name, host, timestamp, value = (metric.get(k) for k in ("tenant_id", "name", "host", "timestamp", "value"))
        unit, tags = metric.get("unit", ""), metric.get("tags", {})
        require(all(isinstance(s, str) and s for s in (tenant, name, host)) and isinstance(unit, str)
                and isinstance(tags, dict) and all(isinstance(k, str) and isinstance(v, str) for k, v in tags.items())
                and type(timestamp) is int and 0 < timestamp <= (2**63 - 1) // 1000
                and type(value) in (int, float) and abs(value) <= 10**100 and math.isfinite(value), "invalid metric identity")
        require(headers.get("tenant_id") == tenant.encode() and headers.get("schema_version") == b"2"
                and key == (tenant + "|" + host).encode(), "broker key or tenant headers mismatch")
        decoded.append({"topic": topic, "topic_uuid": generation, "partition": part, "offset": offset,
                        "tenant": tenant, "name": name, "host": host, "unit": unit, "tags": tags,
                        "timestamp_ms": timestamp * 1000, "value": value})
    expected = {(part, offset) for part, (start, end) in intervals.items() for offset in range(start, end)}
    require(observed == expected, "incomplete broker interval membership")
    return decoded
