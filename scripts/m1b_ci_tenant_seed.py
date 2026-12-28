#!/usr/bin/env python3
"""Insert two distinct tenants with one ClickHouse query per statement."""
import json
from pathlib import Path
import subprocess
import sys

TENANTS = {'alpha': ('host-a', 1), 'beta': ('host-b', 2)}


def query(client, sql):
    result = subprocess.run(client + ['--query', sql], capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(f'ClickHouse fixture SQL failed: {sql.split()[0]}: {result.stderr.strip()[:500]}')
    return result.stdout


def rows(client, sql):
    return [json.loads(line) for line in query(client, sql + ' FORMAT JSONEachRow').splitlines()]


def seed(client, evidence):
    for tenant, (host, value) in TENANTS.items():
        query(client, "INSERT INTO observability.metrics (ts,tenant_id,name,host,value) "
              f"SELECT now64(3),'{tenant}','security_fixture','{host}',{value}")
        query(client, "INSERT INTO observability.alerts "
              "(ts,tenant_id,metric_name,host,value,anomaly_score,detector_type,severity,kafka_partition,kafka_offset) "
              f"SELECT now64(3),'{tenant}','security_fixture','{host}',{value},1,'test','warning',0,{value-1}")
    expected_metrics = [dict(tenant_id=t, name='security_fixture', host=h, value=float(v))
                        for t, (h, v) in TENANTS.items()]
    source = rows(client, "SELECT tenant_id,name,host,value FROM observability.metrics "
                  "WHERE name='security_fixture' ORDER BY tenant_id")
    if source != expected_metrics:
        raise ValueError(f'inserted source membership mismatch: {source}')
    alerts = rows(client, "SELECT tenant_id,metric_name,host,value FROM observability.alerts "
                  "WHERE metric_name='security_fixture' ORDER BY tenant_id")
    expected_alerts = [dict(tenant_id=t, metric_name='security_fixture', host=h, value=float(v))
                       for t, (h, v) in TENANTS.items()]
    if alerts != expected_alerts:
        raise ValueError('inserted alert membership mismatch')
    expected_rollup = [dict(tenant_id=t, name='security_fixture', fixture_rows=1) for t in TENANTS]
    for table in ('metrics_hourly', 'metrics_daily', 'cardinality_hourly'):
        actual = rows(client, f"SELECT tenant_id,name,count() AS fixture_rows FROM observability.{table} "
                      "WHERE name='security_fixture' GROUP BY tenant_id,name ORDER BY tenant_id")
        for row in actual:
            if set(row) != {'tenant_id', 'name', 'fixture_rows'}:
                raise ValueError(f'{table} malformed derived evidence')
            value = row['fixture_rows']
            if type(value) not in (int, str) or not str(value).isdigit():
                raise ValueError(f'{table} malformed aggregate count')
            row['fixture_rows'] = int(row['fixture_rows'])
        if actual != expected_rollup:
            raise ValueError(f'{table} derived membership mismatch: {actual}')
    Path(evidence).write_text(json.dumps({'metrics': source, 'alerts': alerts,
                                          'derived_rows_per_tenant': 1}, sort_keys=True) + '\n')


if __name__ == '__main__':
    try:
        separator = sys.argv.index('--')
        if separator != 2:
            raise ValueError('usage: EVIDENCE_FILE -- ADMIN_CLIENT...')
        seed(sys.argv[separator + 1:], sys.argv[1])
        print('exact two-tenant source and derived membership verified')
    except (OSError, ValueError, RuntimeError) as exc:
        print(f'tenant seed failed: {exc}', file=sys.stderr)
        raise SystemExit(1) from None
