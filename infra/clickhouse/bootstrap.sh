#!/bin/bash
set -euo pipefail

ch() {
  clickhouse-client --host "${CLICKHOUSE_HOST:-clickhouse}" "$@"
}

echo "Applying ClickHouse database, roles, and additive local-volume migrations..."
ch --multiquery --query "
  CREATE DATABASE IF NOT EXISTS observability;
  CREATE USER IF NOT EXISTS processor IDENTIFIED WITH plaintext_password BY 'processor_dev';
  GRANT SELECT, INSERT ON observability.* TO processor;
  CREATE USER IF NOT EXISTS grafana_ro IDENTIFIED WITH plaintext_password BY 'grafana_dev';
  REVOKE SELECT ON observability.* FROM grafana_ro;
  ALTER TABLE observability.metrics ADD COLUMN IF NOT EXISTS tenant_id LowCardinality(String) DEFAULT 'default' AFTER ts;
  ALTER TABLE observability.metrics ADD COLUMN IF NOT EXISTS ingested_at DateTime64(3) DEFAULT now64(3);
  ALTER TABLE observability.alerts ADD COLUMN IF NOT EXISTS tenant_id LowCardinality(String) DEFAULT 'default' AFTER ts;
  ALTER TABLE observability.alerts ADD COLUMN IF NOT EXISTS kafka_partition UInt16 DEFAULT 0;
  ALTER TABLE observability.alerts ADD COLUMN IF NOT EXISTS kafka_offset UInt64 DEFAULT 0;
"
ch --multiquery < /bootstrap/schema.sql
ch --multiquery --query "
  GRANT SELECT ON observability.metrics TO grafana_ro;
  GRANT SELECT ON observability.metrics_hourly TO grafana_ro;
  GRANT SELECT ON observability.metrics_daily TO grafana_ro;
  GRANT SELECT ON observability.alerts TO grafana_ro;
  GRANT SELECT ON observability.cardinality_hourly TO grafana_ro;
  GRANT SELECT ON observability.dlq_events TO grafana_ro;
"
echo "ClickHouse bootstrap complete."
