#!/usr/bin/env bash
set -euo pipefail
# Disposable ClickHouse 24.3 authorization/migration fixture. No Kafka or app.
evidence_dir=${1:?evidence directory}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1b-auth-ci.XXXXXX)
task_id=${task_dir##*/}
ch="$task_id-ch"
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
cleanup() {
  local rc=$?
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir" || rc=1
  # The task-only server log can include access-control SQL. It is not needed
  # in the uploaded artifact; retain the sanitized assertions and exit state.
  rm -f -- "$evidence_dir/$ch-final.log"
  return "$rc"
}
trap cleanup EXIT
python3 scripts/resource_preflight.py clickhouse-local > "$evidence_dir/preflight.json"
umask 077
python3 - "$task_dir" <<'PY'
import pathlib,secrets,sys
root=pathlib.Path(sys.argv[1])
for tenant in ('alpha','beta'):
    (root/(tenant+'.password')).write_text(secrets.token_urlsafe(24)+'\n')
PY
docker volume create --label "m1b.task=$task_id" "$task_id-ch-data" >/dev/null
docker run -d --label "m1b.task=$task_id" --name "$ch" --network none \
  --memory=1g --memory-swap=1g --cpus=1 --pids-limit=256 \
  --mount "type=volume,src=$task_id-ch-data,dst=/var/lib/clickhouse" \
  --mount "type=bind,src=$task_dir,dst=/task/tenant-creds,readonly" \
  --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1b.xml,readonly" \
  --mount "type=bind,src=$PWD/infra/clickhouse/schema.sql,dst=/bootstrap/schema.sql,readonly" \
  --mount "type=bind,src=$PWD/infra/clickhouse/bootstrap.sh,dst=/bootstrap/bootstrap.sh,readonly" \
  -e CLICKHOUSE_USER=m1b -e CLICKHOUSE_PASSWORD=m1b_local_only \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.3-alpine >/dev/null
admin=(docker exec -i "$ch" clickhouse-client --user m1b --password m1b_local_only)
for _ in $(seq 1 60); do
  if "${admin[@]}" --query 'SELECT 1' >/dev/null 2>&1; then break; fi
  sleep 1
done
"${admin[@]}" --query 'SELECT 1' >/dev/null
"${admin[@]}" --multiquery < infra/clickhouse/schema.sql
# Reproduce the old shared-reader boundary against two synthetic tenants.
"${admin[@]}" --multiquery --query "
  CREATE USER IF NOT EXISTS grafana_ro IDENTIFIED WITH plaintext_password BY 'grafana_dev';
  CREATE USER IF NOT EXISTS processor IDENTIFIED WITH plaintext_password BY 'processor_dev';
  GRANT SELECT ON observability.metrics TO grafana_ro;
  GRANT SELECT, INSERT ON observability.* TO processor;
  INSERT INTO observability.metrics (ts,tenant_id,name,host,value) VALUES
    (now64(3),'alpha','security_fixture','host-a',1),
    (now64(3),'beta','security_fixture','host-b',2);
  INSERT INTO observability.alerts
    (ts,tenant_id,metric_name,host,value,anomaly_score,detector_type,severity,kafka_partition,kafka_offset)
    VALUES (now64(3),'alpha','security_fixture','host-a',1,1,'test','warning',0,0),
           (now64(3),'beta','security_fixture','host-b',2,1,'test','warning',0,1);
"
shared=$(docker exec "$ch" clickhouse-client --user grafana_ro --password grafana_dev --query "SELECT count() FROM observability.metrics WHERE name='security_fixture'")
[[ "$shared" == 2 ]] || { echo 'baseline cross-tenant read not reproduced' >&2; exit 1; }
printf 'legacy_shared_reader_visible_tenants=2\n' > "$evidence_dir/assertions.txt"
# Apply additive migration twice. The reader policy is provisioned only after
# both tenants and all five tenant-bearing tables exist.
for _ in 1 2; do
  docker exec -e CLICKHOUSE_HOST=localhost "$ch" bash /bootstrap/bootstrap.sh >/dev/null
done
operator_count=$(docker exec "$ch" clickhouse-client --user grafana_ro --password grafana_dev --query "SELECT count() FROM observability.metrics WHERE name='security_fixture'")
[[ "$operator_count" == 2 ]] || { echo 'operator dashboard lost existing cross-tenant function' >&2; exit 1; }
docker exec "$ch" clickhouse-client --user grafana_ro --password grafana_dev --query 'SELECT count() FROM observability.dlq_events' >/dev/null
if docker exec "$ch" clickhouse-client --user grafana_ro --password grafana_dev --query 'SELECT count() FROM observability.metric_event_attempts_v2' >/dev/null 2>&1; then
  echo 'operator reader gained V2 ledger access' >&2; exit 1
fi
printf 'operator_dashboard_visible_tenants=2 v2_ledger=denied\n' >> "$evidence_dir/assertions.txt"
writer=(docker exec "$ch" clickhouse-client --user processor --password processor_dev)
"${writer[@]}" --query 'SELECT 1 FROM observability.metrics LIMIT 0' >/dev/null
"${writer[@]}" --query "INSERT INTO observability.metrics (ts,tenant_id,name,host,value) VALUES (now64(3),'writer_probe','role_probe','host',1)"
"${writer[@]}" --query "INSERT INTO observability.alerts (ts,tenant_id,metric_name,host,value,anomaly_score,detector_type,severity,kafka_partition,kafka_offset) VALUES (now64(3),'writer_probe','role_probe','host',1,1,'test','warning',0,2)"
"${writer[@]}" --query "INSERT INTO observability.metric_event_attempts_v2 (tenant_id,logical_key,source_topic,source_generation,source_partition,source_offset,event_ts_ms) VALUES ('writer_probe','role_probe','probe.raw','test',0,0,1797000000000)"
if "${writer[@]}" --query 'SELECT count() FROM observability.metric_event_attempts_v2' >/dev/null 2>&1; then
  echo 'processor writer retained ledger SELECT' >&2; exit 1
fi
printf 'processor_exact_table_writes=passed ledger_read=denied\n' >> "$evidence_dir/assertions.txt"
for tenant in alpha beta; do
  python3 infra/clickhouse/provision_tenant_reader.py "$tenant" "$task_dir/$tenant.password" -- "${admin[@]}" >> "$evidence_dir/assertions.txt"
done
tables=(metrics metrics_hourly metrics_daily alerts cardinality_hourly)
tenant_query() {
  local tenant=$1 sql=$2
  docker exec --user 0 "$ch" sh -c '
    export CLICKHOUSE_USER="tenant_${1}_ro"
    export CLICKHOUSE_PASSWORD="$(cat "/task/tenant-creds/$1.password")"
    exec clickhouse-client --query "$2"
  ' sh "$tenant" "$sql"
}
for tenant in alpha beta; do
  user="tenant_${tenant}_ro"
  other=alpha
  [[ "$tenant" == alpha ]] && other=beta
  for table in "${tables[@]}"; do
    own=$(tenant_query "$tenant" "SELECT count() FROM observability.$table WHERE tenant_id='$tenant'")
    foreign=$(tenant_query "$tenant" "SELECT count() FROM observability.$table WHERE tenant_id='$other'")
    all=$(tenant_query "$tenant" "SELECT count() FROM observability.$table")
    [[ "$own" == 1 && "$foreign" == 0 && "$all" == 1 ]] || { echo "tenant isolation failed on $table" >&2; exit 1; }
    printf '%s %s own=1 foreign=0 unfiltered=1\n' "$user" "$table" >> "$evidence_dir/assertions.txt"
  done
  for table in dlq_events metric_event_attempts_v2 metric_events_canonical_v2 metric_event_conflicts_v2; do
    if tenant_query "$tenant" "SELECT count() FROM observability.$table" >/dev/null 2>&1; then
      echo "unauthorized $table read succeeded" >&2; exit 1
    fi
    printf '%s %s direct_sql=denied\n' "$user" "$table" >> "$evidence_dir/assertions.txt"
  done
  if tenant_query "$tenant" "INSERT INTO observability.metrics (ts,tenant_id,name,host,value) VALUES (now64(3),'$other','forbidden','host',1)" >/dev/null 2>&1; then
    echo 'tenant reader gained INSERT privilege' >&2; exit 1
  fi
  printf '%s insert=denied\n' "$user" >> "$evidence_dir/assertions.txt"
done
grants=$("${admin[@]}" --query 'SHOW GRANTS FOR processor')
[[ "$grants" != *'observability.*'* ]] || { echo 'processor retained database-wide grant' >&2; exit 1; }
printf 'processor_database_wide_grant=absent\n' >> "$evidence_dir/assertions.txt"
printf 'PASS tenant authorization and additive migration\n' >> "$evidence_dir/assertions.txt"
