"""Validate observed Grafana data frames; does not make network requests."""
import json
import math


class DashboardEvidenceError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise DashboardEvidenceError(message)


def rows(response):
    require(isinstance(response, dict) and isinstance(response.get("results"), dict), "missing Grafana results")
    result = response["results"].get("A")
    require(isinstance(result, dict) and not result.get("error") and result.get("status") == 200,
            "Grafana query failed")
    frames = result.get("frames")
    require(isinstance(frames, list) and len(frames) <= 128, "invalid frame count")
    output = []
    for frame in frames:
        require(isinstance(frame, dict) and isinstance(frame.get("schema"), dict)
                and isinstance(frame.get("data"), dict), "invalid frame")
        fields = frame["schema"].get("fields")
        values = frame["data"].get("values")
        require(isinstance(fields, list) and isinstance(values, list) and len(fields) == len(values)
                and 0 < len(fields) <= 32, "invalid frame columns")
        names = [f.get("name") if isinstance(f, dict) else None for f in fields]
        require(all(isinstance(x, str) and x for x in names) and len(set(names)) == len(names),
                "invalid frame field names")
        require(all(isinstance(col, list) for col in values), "invalid frame values")
        length = len(values[0])
        require(length <= 2048 and all(len(col) == length for col in values), "invalid frame length")
        output.extend(dict(zip(names, column)) for column in zip(*values))
    require(len(output) <= 2048, "too many result rows")
    return output


def _finite_number(value):
    return type(value) in (int, float) and abs(value) <= 10**100 and math.isfinite(value)


def _canonical(value):
    return sorted((json.dumps(row, sort_keys=True, separators=(",", ":")) for row in value))


def verify(tenant_a, tenant_b):
    """Verify normalized phase responses captured through Grafana's API.

    Each phase includes actual dashboard responses under `panels`, and a
    separate scoped summary query containing count/sum/average/minimum/maximum.
    Tenant isolation and datasource identity must be independently verified.
    """
    phases = ("baseline", "replay", "after_new")
    required = {"Total Metrics Stored (ClickHouse)", "Metrics Volume — 90 Day Trend (Hourly)",
                "Top metric series by tenant (24h estimate)", "Alerts Timeline"}
    require(isinstance(tenant_a, dict) and set(tenant_a) == set(phases)
            and isinstance(tenant_b, dict) and set(tenant_b) == set(phases), "incomplete phase evidence")
    normalized = {}
    for tenant, evidence in (("a", tenant_a), ("b", tenant_b)):
        normalized[tenant] = {}
        for phase in phases:
            stage = evidence[phase]
            require(isinstance(stage, dict) and isinstance(stage.get("panels"), dict)
                    and required.issubset(stage["panels"])
                    and all(key in stage for key in ("summary", "hourly", "daily")), "missing panel evidence")
            normalized[tenant][phase] = {key: rows(value) for key, value in stage["panels"].items()}
            for key in ("summary", "hourly", "daily"):
                normalized[tenant][phase][key] = rows(stage[key])
    for phase, count, total, average, maximum in (("baseline", 10, 55, 5.5, 10),
                                                   ("replay", 10, 55, 5.5, 10),
                                                   ("after_new", 11, 66, 6, 11)):
        stage = normalized["a"][phase]
        summary = stage["summary"]
        expected = {"count": count, "sum": total, "average": average, "minimum": 1, "maximum": maximum}
        require(len(summary) == 1 and all(_finite_number(summary[0].get(k)) and summary[0][k] == v
                                          for k, v in expected.items()), "logical summary mismatch")
        total_rows = stage["Total Metrics Stored (ClickHouse)"]
        require(len(total_rows) == 1 and total_rows[0].get("total") == count, "dashboard total mismatch")
        volume = stage["Metrics Volume — 90 Day Trend (Hourly)"]
        require(all(_finite_number(r.get("volume")) for r in volume)
                and sum(r["volume"] for r in volume) == count, "dashboard volume mismatch")
        for period in ("hourly", "daily"):
            grouped = stage[period]
            require(all(_finite_number(r.get("count")) and _finite_number(r.get("sum")) for r in grouped)
                    and sum(r["count"] for r in grouped) == count
                    and sum(r["sum"] for r in grouped) == total, "logical grouped aggregate mismatch")
    for panel in required:
        require(_canonical(normalized["a"]["baseline"][panel]) == _canonical(normalized["a"]["replay"][panel]),
                "dashboard changed during replay")
        require(_canonical(normalized["b"]["baseline"][panel]) == _canonical(normalized["b"]["replay"][panel])
                == _canonical(normalized["b"]["after_new"][panel]), "tenant control changed")
    for key in ("summary", "hourly", "daily"):
        require(_canonical(normalized["a"]["baseline"][key]) == _canonical(normalized["a"]["replay"][key]),
                "logical aggregates changed during replay")
        require(_canonical(normalized["b"]["baseline"][key]) == _canonical(normalized["b"]["replay"][key])
                == _canonical(normalized["b"]["after_new"][key]), "tenant control aggregate changed")
    card = "Top metric series by tenant (24h estimate)"
    old, new = normalized["a"]["baseline"][card], normalized["a"]["after_new"][card]
    require(len(old) == len(new) == 1 and all(old[0].get(k) == new[0].get(k)
                                             for k in ("tenant_id", "name", "approx_hosts", "approx_tag_combinations"))
            and _finite_number(old[0].get("estimated_payload_bytes"))
            and _finite_number(new[0].get("estimated_payload_bytes"))
            and new[0]["estimated_payload_bytes"] > old[0]["estimated_payload_bytes"],
            "new source not reflected in cardinality cost")
    return {"phases": list(phases), "replay_panels_unchanged": True, "tenant_control_unchanged": True}
