"""Independent membership checks for a bounded same-coordinate replay.

This validates collected evidence only. It does not start services, establish
that records came from Kafka, or authorize a hosted execution.
"""

from collections import Counter
from math import isfinite
import re


class EvidenceError(ValueError):
    pass


def _require(condition, reason):
    if not condition:
        raise EvidenceError(reason)


def _identity(row):
    _require(isinstance(row, dict), "record is not an object")
    tenant, name, ts, value = (row.get(k) for k in ("tenant", "name", "timestamp_ms", "value"))
    _require(isinstance(tenant, str) and tenant and isinstance(name, str) and name,
             "missing tenant or metric name")
    _require(type(ts) is int and ts > 0, "invalid timestamp")
    _require(type(value) in (int, float) and abs(value) <= 10**100 and isfinite(value), "invalid numeric value")
    host, unit, tags = row.get("host"), row.get("unit"), row.get("tags")
    _require(isinstance(host, str) and host and isinstance(unit, str) and isinstance(tags, dict)
             and all(isinstance(k, str) and isinstance(v, str) for k, v in tags.items()),
             "missing or malformed metric dimensions")
    return tenant, name, ts, value, host, unit, tuple(sorted(tags.items()))


def _coordinate(row):
    _require(isinstance(row, dict), "record is not an object")
    partition, offset = row.get("partition"), row.get("offset")
    _require(type(partition) is int and partition >= 0 and type(offset) is int and offset >= 0,
             "invalid Kafka coordinate")
    return partition, offset


def _broker_source(row, topic, generation):
    _require(isinstance(row, dict), "broker record is not an object")
    _require(row.get("topic") == topic and row.get("topic_uuid") == generation,
             "broker topic or generation mismatch")
    return _coordinate(row)


def _logical_summary(rows):
    values = [row["value"] for row in rows]
    _require(bool(values), "empty logical population")
    return {"count": len(values), "sum": sum(values), "average": sum(values) / len(values),
            "minimum": min(values), "maximum": max(values)}


def reconcile(requests, broker, baseline, replay, after_new, frontiers, *, topic, topic_uuid,
              tenant_a, tenant_b):
    """Check exact identity membership, duplicates and committed frontiers.

    Each request and broker record has tenant/name/timestamp_ms/value; broker
    rows additionally carry topic/topic_uuid/partition/offset. Database rows
    carry partition/offset but the default table does not store a topic UUID.
    The caller must independently prove isolated single-topic membership. The
    first ten tenant A requests are values 1..10;
    a single tenant B control and a final tenant A value 11 are also required.
    Input collectors must establish their own authenticity and isolation.
    """
    _require(isinstance(topic, str) and topic and isinstance(topic_uuid, str)
             and re.fullmatch(r"kafka-id:[0-9a-f]{32}", topic_uuid) is not None,
             "missing topic provenance")
    _require(tenant_a != tenant_b and tenant_a and tenant_b, "invalid tenant scopes")
    _require(all(isinstance(x, list) for x in (requests, broker, baseline, replay, after_new))
             and isinstance(frontiers, dict),
             "evidence populations must be lists")
    _require(len(requests) == 12 and len(broker) == 12, "wrong offered or broker population")
    _require(all(len(rows) <= 256 for rows in (baseline, replay, after_new)),
             "physical evidence exceeds limit")
    identities = [_identity(r) for r in requests]
    _require(len(set(identities)) == 12, "duplicate offered identities")
    expected_a = [i for i in identities if i[0] == tenant_a]
    expected_b = [i for i in identities if i[0] == tenant_b]
    _require(len(expected_a) == 11 and sorted(i[3] for i in expected_a) == list(range(1, 12))
             and len(expected_b) == 1, "unexpected tenant or metric population")
    _require(all(r.get("acknowledged") is True for r in requests), "missing HTTP acknowledgement")
    broker_by_coord = {}
    for row in broker:
        coordinate = _broker_source(row, topic, topic_uuid)
        _require(coordinate not in broker_by_coord, "duplicate broker coordinate")
        broker_by_coord[coordinate] = _identity(row)
    _require(Counter(broker_by_coord.values()) == Counter(identities), "broker membership mismatch")
    new_identity = next(i for i in expected_a if i[3] == 11)
    initial_coords = {c for c, identity in broker_by_coord.items() if identity != new_identity}
    a_initial = {c for c in initial_coords if broker_by_coord[c][0] == tenant_a}

    def phase(rows, expected_coords, minimum_a_attempts):
        occurrences = Counter()
        for row in rows:
            coord = _coordinate(row)
            _require(coord in expected_coords and _identity(row) == broker_by_coord[coord],
                     "unexpected or conflicting durable record")
            occurrences[coord] += 1
        _require(set(occurrences) == expected_coords, "durable membership incomplete")
        _require(all(occurrences[c] >= minimum_a_attempts for c in a_initial),
                 "replay physical attempts not observed")
        return occurrences

    initial = phase(baseline, initial_coords, 1)
    _require(all(n == 1 for n in initial.values()), "unexpected initial physical duplicates")
    replayed = phase(replay, initial_coords, 2)
    final = phase(after_new, set(broker_by_coord), 2)
    _require(all(final[c] >= replayed[c] for c in initial_coords), "physical evidence regressed")
    control = next(c for c in initial_coords if broker_by_coord[c][0] == tenant_b)
    new_coord = next(c for c, identity in broker_by_coord.items() if identity == new_identity)
    # A control record may share a replayed partition; its logical identity
    # must remain unchanged even if it also receives a physical replay.
    _require(final[control] >= replayed[control] >= initial[control] and final[new_coord] == 1,
             "unexpected control or new-record physical attempts")
    _require(set(frontiers) == {"baseline", "replay", "after_new"}, "missing phase frontier")
    catalogs = []
    for phase_name, expected_coords in (("baseline", initial_coords), ("replay", initial_coords),
                                        ("after_new", set(broker_by_coord))):
        rows = frontiers[phase_name]
        _require(isinstance(rows, list) and 0 < len(rows) <= 128, "missing or oversized partition catalog")
        seen_partitions = set()
        for frontier in rows:
            _require(isinstance(frontier, dict), "invalid frontier")
            _require(frontier.get("topic") == topic and frontier.get("topic_uuid") == topic_uuid,
                     "frontier generation mismatch")
            partition, committed = frontier.get("partition"), frontier.get("committed_next")
            start, end = frontier.get("start_offset"), frontier.get("end_offset")
            _require(type(partition) is int and partition >= 0 and partition not in seen_partitions,
                     "unexpected or duplicate frontier")
            _require(type(start) is int and type(end) is int and 0 <= start <= end and end - start <= 12,
                     "invalid broker bounds")
            coords = [c[1] for c in expected_coords if c[0] == partition]
            # Fresh isolated topic: no unaccounted offsets, including empty partitions.
            _require(sorted(coords) == list(range(start, end)), "broker interval membership mismatch")
            if coords:
                _require(type(committed) is int and max(coords) < committed <= end,
                         "commit does not cover observed broker membership")
            else:
                _require(committed is None or (type(committed) is int and start <= committed <= end),
                         "invalid empty-partition frontier")
            seen_partitions.add(partition)
        _require({c[0] for c in expected_coords}.issubset(seen_partitions), "missing committed frontier")
        catalogs.append(seen_partitions)
    _require(catalogs[0] == catalogs[1] == catalogs[2], "partition catalog changed")
    def observed_summary(rows):
        unique = {}
        for row in rows:
            if row["tenant"] == tenant_a:
                unique[_coordinate(row)] = row
        return _logical_summary(list(unique.values()))

    return {"baseline": observed_summary(baseline), "after_replay": observed_summary(replay),
            "after_new": observed_summary(after_new),
            "physical_rows": {"baseline": len(baseline), "after_replay": len(replay), "after_new": len(after_new)}}
