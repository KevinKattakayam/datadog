#!/usr/bin/env bash
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_processes.sh
set -euo pipefail

# Manual, task-owned mixed-version Kafka runtime fixture.
# Requires prebuilt processor binary and Docker; never uses application volumes.
processor_bin=${1:?current processor binary}
ingestor_bin=${2:?current ingestor binary}
old_processor_bin=${3:?baseline processor binary}
old_ingestor_bin=${4:?baseline ingestor binary}
topicid_bin=${5:?topic ID oracle binary}
fixture_bin=${6:?Kafka fixture binary}
evidence_dir=${7:?evidence directory}
dlqobserver_bin=${8:?authorized test-only DLQ observer}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1b-compat-ci.XXXXXX)
task_id=$(basename "$task_dir")
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
network="${task_id}-net"
kafka="${task_id}-kafka"
ch="${task_id}-ch"
topic="${task_id}.raw"
alerts="${task_id}.alerts"
dlq="${task_id}.dlq"
group="${task_id}.group"
proxy_port=29097
kafka_port=29096
ch_port=18126
processor_pid=
ingestor_pid=

cleanup() {
  m1b_cleanup_processes || return 1
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir"

}
trap cleanup EXIT

python3 scripts/resource_preflight.py m1b-distributed-small > "$evidence_dir/preflight.json"
docker network create --label "m1b.task=$task_id" "$network" >/dev/null

docker volume create --label "m1b.task=$task_id" "${task_id}-ch-data" >/dev/null
docker run -d --label "m1b.task=$task_id" --name "$ch" --network "$network" --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 -p "127.0.0.1:${ch_port}:8123" --mount "type=volume,src=${task_id}-ch-data,dst=/var/lib/clickhouse" --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1b.xml,readonly" -e CLICKHOUSE_USER=m1b -e CLICKHOUSE_PASSWORD=m1b_local_only -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.3-alpine >/dev/null
m1b_auth_prepare "$task_dir"
m1b_auth_start_broker "$kafka" "$network" "$task_dir" "$kafka_port" "$kafka_port"

m1b_wait_ready "$kafka" "$ch" "$evidence_dir/readiness.txt"
docker exec -i "$ch" clickhouse-client --user m1b --password m1b_local_only --multiquery < infra/clickhouse/schema.sql
for t in "$topic" "$alerts" "$dlq"; do
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --create --topic "$t" --partitions 1 --replication-factor 1
done
m1b_auth_acls "$kafka" "$topic" "$alerts" "$dlq" "$group"
m1b_auth_client "$task_dir" ingestor


printf '%s:tenant-a\n' "$(printf %s m1b-local-test-key | sha256sum | cut -d' ' -f1)" > "$task_dir/keys"
id=$("$topicid_bin" "localhost:$kafka_port" "$topic")
[[ "$id" =~ ^kafka-id:[0-9a-f]{32}$ ]] || exit 1
printf '%s\n' "$id" > "$evidence_dir/topic-id.txt"
start_ingestor() {
  local binary=$1 label=$2
  shift 2
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" API_KEYS_PATH="$task_dir/keys" INGESTOR_PORT=18080 INGESTOR_DRAIN_DELAY_SECONDS=1 "$@" python3 scripts/run_bounded.py --timeout 180 --address-gib 2 --reserve-gib 2 --rss-mib 128 --status-file "$evidence_dir/ingestor-$label-status.json" -- "$binary" > "$evidence_dir/ingestor-$label.txt" 2>&1 &
  ingestor_pid=$!
  m1b_register_runner "$ingestor_pid" "$evidence_dir/ingestor-$label-status.json"
  for i in $(seq 1 100); do
    m1b_require_runner "$ingestor_pid" "ingestor $label" || return 1
    if curl -fsS --max-time 1 http://127.0.0.1:18080/ready >/dev/null 2>&1; then return; fi
    sleep .1
  done
  echo "ingestor $label not ready" >&2; exit 1
}
post() {
  local label=$1
  local status
  status=$(curl -sS --max-time 10 -o "$evidence_dir/http-$label.txt" -w '%{http_code}' -H 'Authorization: Bearer m1b-local-test-key' -H 'Content-Type: application/json' --data-binary @"$evidence_dir/input-$label.json" http://127.0.0.1:18080/ingest)
  [ "$status" = 202 ] || { echo "$label HTTP $status" >&2; exit 1; }
  printf '%s %s\n' "$label" "$status" >> "$evidence_dir/http-acks.txt"
}
start_processor() {
  local binary=$1 label=$2 group_id=$3
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group_id" CLICKHOUSE_URL="http://127.0.0.1:$ch_port" CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true KAFKA_SASL_USERNAME=processor KAFKA_SASL_PASSWORD_FILE="$task_dir/creds/processor.password" PROCESSOR_EXPECTED_TOPIC_GENERATION="$id" PROCESSOR_METRICS_PORT=19194 PROCESSOR_BATCH_SIZE=1 PROCESSOR_FLUSH_INTERVAL_MS=200 RUST_LOG=info python3 scripts/run_bounded.py --timeout 140 --address-gib 2 --reserve-gib 2 --rss-mib 384 --status-file "$evidence_dir/processor-$label-status.json" -- "$binary" > "$evidence_dir/processor-$label.txt" 2>&1 &
  processor_pid=$!
  m1b_register_runner "$processor_pid" "$evidence_dir/processor-$label-status.json"
}
wait_frontier() {
  local n=$1 group_id=$2 label=$3
  for i in $(seq 1 150); do
    m1b_require_runner "$processor_pid" "processor $label" || return 1
    docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --group "$group_id" --describe > "$evidence_dir/broker-$label.txt" 2>&1 || true
    if python3 -c 'import sys; assert any(x.split()[3:5]==[sys.argv[2],sys.argv[2]] for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-$label.txt" "$n" 2>/dev/null; then return; fi
    sleep .2
  done
  echo "group $label did not reach $n" >&2; exit 1
}
cat > "$evidence_dir/input-old-ingestor.json" <<'JSON'
{"schema_version":2,"name":"m1b.compat.oldingestor","value":1,"timestamp":1797002712,"host":"compat-host","tenant_id":"forged","event_id":"event:compat-old"}
JSON
cat > "$evidence_dir/input-legacy-client.json" <<'JSON'
{"name":"m1b.compat.legacyclient","value":2,"timestamp":1797002712,"host":"compat-host","tenant_id":"forged"}
JSON
cat > "$evidence_dir/input-v2-client.json" <<'JSON'
{"schema_version":2,"name":"m1b.compat.v2client","value":3,"timestamp":1797002712,"host":"compat-host","tenant_id":"forged","event_id":"event:compat-v2"}
JSON
# A baseline binary has no SASL client support. It must not be allowed to
# participate in the protected V2 topic. Preserve its retained wire shape by
# publishing one exact legacy record through the authenticated fixture writer.
set +e
env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" API_KEYS_PATH="$task_dir/keys" INGESTOR_PORT=18080 python3 scripts/run_bounded.py --timeout 12 --address-gib 2 --reserve-gib 2 --rss-mib 128 -- "$old_ingestor_bin" > "$evidence_dir/ingestor-baseline-denied.txt" 2>&1
old_ingestor_rc=$?
set -e
[ "$old_ingestor_rc" -ne 0 ] || { echo 'baseline ingestor unexpectedly started on protected broker' >&2; exit 1; }
grep -q 'failed to initialize kafka producer' "$evidence_dir/ingestor-baseline-denied.txt"
grep -q 'connect kafka' "$evidence_dir/ingestor-baseline-denied.txt"
! grep -q 'HTTP server listening' "$evidence_dir/ingestor-baseline-denied.txt"
python3 - "$evidence_dir" <<'PY'
import json, pathlib, sys
d=pathlib.Path(sys.argv[1]); source=json.loads((d/'input-old-ingestor.json').read_text())
source.pop('schema_version',None); source.pop('event_id',None); source['tenant_id']='tenant-a'
(d/'retained-legacy-source.json').write_text(json.dumps(source,separators=(',',':'))+'\n')
PY
"$fixture_bin" "localhost:$kafka_port" "$topic" < "$evidence_dir/retained-legacy-source.json" > "$evidence_dir/retained-legacy-ack.txt"
grep -q 'acknowledged partition=0 offset=0' "$evidence_dir/retained-legacy-ack.txt"
start_ingestor "$ingestor_bin" current KAFKA_TOPIC_GENERATION=broker-id
post legacy-client
post v2-client
m1b_stop_runner "$ingestor_pid"; ingestor_pid=
start_processor "$processor_bin" current "$group.current"
wait_frontier 3 "$group.current" current
m1b_stop_runner "$processor_pid"; processor_pid=
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,identity_kind,event_id,payload_hash,source_topic,source_generation,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts-before-old.jsonl"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_records,canonical_payload_json FROM observability.metric_events_canonical_v2 WHERE logical_key LIKE '%$topic%' OR logical_key='client:event:compat-v2' FORMAT JSONEachRow" > "$evidence_dir/canonical.jsonl"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,name,count() AS rows FROM observability.metrics WHERE name LIKE 'm1b.compat.%' GROUP BY tenant_id,name FORMAT JSONEachRow" > "$evidence_dir/legacy-metrics-before-old.jsonl"
# The baseline processor has no SASL client support. Protected-topic rollout
# deliberately rejects it; a mixed consumer group is unsupported.
start_processor "$old_processor_bin" baseline "$group.baseline"
for i in $(seq 1 100); do
  if grep -Eiq 'SASL|authenticat|disconnected' "$evidence_dir/processor-baseline.txt"; then break; fi
  sleep .1
done
m1b_stop_runner "$processor_pid"; processor_pid=
grep -Eiq 'SASL|authenticat|disconnected' "$evidence_dir/processor-baseline.txt"
grep -Eq '29096|9092' "$evidence_dir/processor-baseline.txt"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_topic,source_offset FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts-after-old.jsonl"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,name,count() AS rows FROM observability.metrics WHERE name LIKE 'm1b.compat.%' GROUP BY tenant_id,name FORMAT JSONEachRow" > "$evidence_dir/legacy-metrics.jsonl"
# Direct unsupported version must be durably rejected with original bytes.
invalid='{"schema_version":99,"name":"m1b.compat.invalid","value":4,"timestamp":1797002712,"host":"compat-host"}'
printf '%s\n' "$invalid" > "$evidence_dir/invalid-source.json"
printf '%s\n' "$invalid" | "$fixture_bin" "localhost:$kafka_port" "$topic" 'schema_version=99' > "$evidence_dir/invalid-producer-ack.txt"
grep -q 'acknowledged partition=0 offset=3' "$evidence_dir/invalid-producer-ack.txt"
start_processor "$processor_bin" current-invalid "$group.current"
wait_frontier 4 "$group.current" invalid
m1b_stop_runner "$processor_pid"; processor_pid=
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$dlq" > "$evidence_dir/dlq-end-offsets.txt"
m1b_auth_client "$task_dir" admin
"$dlqobserver_bin" "localhost:$kafka_port" "$dlq" > "$evidence_dir/dlq-observed.json"
m1b_auth_client "$task_dir" ingestor
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_topic,source_offset FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts-final.jsonl"
python3 scripts/m1b_ci_compat_oracle.py "$evidence_dir" "$topic" "$id"
