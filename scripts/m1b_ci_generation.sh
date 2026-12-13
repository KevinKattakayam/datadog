#!/usr/bin/env bash
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_generation_principal.sh
source scripts/m1b_ci_processes.sh
set -euo pipefail

# Manual, task-owned broker topic-incarnation and trusted-header fixture.
# Requires prebuilt processor binary and Docker; never uses application volumes.
processor_bin=${1:?path to prebuilt processor binary}
ingestor_bin=${2:?path to prebuilt ingestor binary}
topicid_bin=${3:?path to prebuilt topic ID oracle}
fixture_bin=${4:?path to prebuilt Kafka fixture producer}
evidence_dir=${5:?evidence directory}
groupoffset_bin=${6:?path to authenticated group offset query}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1b-generation-ci.XXXXXX)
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

printf '%s:tenant-a\n' "$(printf %s m1b-local-test-key | sha256sum | cut -d' ' -f1)" > "$task_dir/keys"
start_ingestor() {
  local configured=$1
  local label=$2
  m1b_generation_as "$task_dir" ingestor env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_GENERATION="$configured" API_KEYS_PATH="$task_dir/keys" INGESTOR_PORT=18080 INGESTOR_DRAIN_DELAY_SECONDS=1 python3 scripts/run_bounded.py --timeout 180 --address-gib 2 --reserve-gib 2 --rss-mib 128 --status-file "$evidence_dir/ingestor-$label-status.json" -- "$ingestor_bin" > "$evidence_dir/ingestor-$label.txt" 2>&1 &
  ingestor_pid=$!
  m1b_register_runner "$ingestor_pid" "$evidence_dir/ingestor-$label-status.json"
}
start_processor() {
  local expected=$1
  local group_id=$2
  local label=$3
  m1b_generation_as "$task_dir" processor env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group_id" CLICKHOUSE_URL="http://127.0.0.1:$ch_port" CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true PROCESSOR_EXPECTED_TOPIC_GENERATION="$expected" PROCESSOR_METRICS_PORT=19194 PROCESSOR_BATCH_SIZE=1 PROCESSOR_FLUSH_INTERVAL_MS=200 RUST_LOG=info python3 scripts/run_bounded.py --timeout 130 --address-gib 2 --reserve-gib 2 --rss-mib 384 --status-file "$evidence_dir/processor-$label-status.json" -- "$processor_bin" > "$evidence_dir/processor-$label.txt" 2>&1 &
  processor_pid=$!
  m1b_register_runner "$processor_pid" "$evidence_dir/processor-$label-status.json"
}
wait_ready() {
  for i in $(seq 1 100); do
    m1b_require_runner "$ingestor_pid" ingestor || return 1
    if curl -fsS --max-time 1 http://127.0.0.1:18080/ready >/dev/null 2>&1; then return; fi
    sleep .1
  done
  echo 'ingestor did not become ready' >&2; exit 1
}
post() {
  local label=$1
  local status
  status=$(curl -sS --max-time 10 -o "$evidence_dir/http-$label.txt" -w '%{http_code}' -H 'Authorization: Bearer m1b-local-test-key' -H 'Content-Type: application/json' --data-binary @"$evidence_dir/input.json" http://127.0.0.1:18080/ingest)
  [ "$status" = 202 ] || { echo "unexpected HTTP $status for $label" >&2; exit 1; }
  printf '%s %s\n' "$label" "$status" >> "$evidence_dir/http-acks.txt"
}
wait_frontier() {
  local target=$1
  local group_id=$2
  for i in $(seq 1 150); do
    m1b_require_runner "$processor_pid" processor || return 1
    docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --group "$group_id" --describe > "$evidence_dir/broker-${group_id##*.}.txt" 2>&1 || true
    if python3 -c 'import sys; assert any(x.split()[3:5]==[sys.argv[2],sys.argv[2]] for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-${group_id##*.}.txt" "$target" 2>/dev/null; then return; fi
    sleep .2
  done
  echo "broker group $group_id did not reach $target" >&2; exit 1
}

id1=$(m1b_generation_as "$task_dir" ingestor "$topicid_bin" "localhost:$kafka_port" "$topic")
[[ "$id1" =~ ^kafka-id:[0-9a-f]{32}$ ]] || { echo 'invalid broker topic UUID' >&2; exit 1; }
printf '%s\n' "$id1" > "$evidence_dir/topic-id-first.txt"
python3 scripts/m1b_ci_http_inputs.py "$evidence_dir" generation
start_ingestor broker-id first
wait_ready
post first
start_processor "$id1" "$group.first" first
wait_frontier 1 "$group.first"
m1b_stop_runner "$processor_pid"; processor_pid=
m1b_stop_runner "$ingestor_pid"; ingestor_pid=
id_restart=$(m1b_generation_as "$task_dir" ingestor "$topicid_bin" "localhost:$kafka_port" "$topic")
[ "$id_restart" = "$id1" ] || { echo 'topic UUID rotated across ordinary restart' >&2; exit 1; }
start_ingestor "$id1" restart
wait_ready
post restart
start_processor "$id1" "$group.first" restart
wait_frontier 2 "$group.first"
m1b_stop_runner "$processor_pid"; processor_pid=
m1b_stop_runner "$ingestor_pid"; ingestor_pid=

docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --delete --topic "$topic"
for i in $(seq 1 100); do
  if ! m1b_generation_as "$task_dir" ingestor "$topicid_bin" "localhost:$kafka_port" "$topic" > /dev/null 2>&1; then break; fi
  sleep .2
done
if m1b_generation_as "$task_dir" ingestor "$topicid_bin" "localhost:$kafka_port" "$topic" > /dev/null 2>&1; then echo 'topic not deleted' >&2; exit 1; fi
for i in $(seq 1 100); do
  if docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --create --topic "$topic" --partitions 1 --replication-factor 1 > "$evidence_dir/topic-recreate.txt" 2>&1; then break; fi
  sleep .2
done
id2=$(m1b_generation_as "$task_dir" ingestor "$topicid_bin" "localhost:$kafka_port" "$topic")
[[ "$id2" =~ ^kafka-id:[0-9a-f]{32}$ && "$id2" != "$id1" ]] || { echo 'recreated topic retained old UUID' >&2; exit 1; }
printf '%s\n' "$id2" > "$evidence_dir/topic-id-recreated.txt"
start_ingestor "$id1" stale-config
for i in $(seq 1 50); do
  if grep -q 'configured topic generation' "$evidence_dir/ingestor-stale-config.txt"; then break; fi
  sleep .1
done
grep -q 'configured topic generation' "$evidence_dir/ingestor-stale-config.txt" || { echo 'stale generation was not rejected' >&2; exit 1; }
m1b_stop_runner "$ingestor_pid"
ingestor_pid=
start_ingestor broker-id recreated
wait_ready
post recreated
start_processor "$id1" "$group.second" stale-generation
for i in $(seq 1 100); do
  if grep -q 'topic generation differs from configured broker incarnation' "$evidence_dir/processor-stale-generation.txt"; then break; fi
  sleep .1
done
grep -q 'topic generation differs from configured broker incarnation' "$evidence_dir/processor-stale-generation.txt"
m1b_stop_runner "$processor_pid"; processor_pid=
m1b_generation_as "$task_dir" processor "$groupoffset_bin" "localhost:$kafka_port" "$group.second" "$topic" 0 > "$evidence_dir/offset-mismatch.json"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$topic" > "$evidence_dir/end-mismatch.txt"
python3 scripts/m1b_ci_offset_evidence.py "$evidence_dir" mismatch "$group.second" "$topic" absent 1
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT count() FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' AND source_generation='$id2'" > "$evidence_dir/mismatch-ledger-count.txt"
[ "$(cat "$evidence_dir/mismatch-ledger-count.txt")" = 0 ]
start_processor "$id2" "$group.second" recreated
wait_frontier 1 "$group.second"
m1b_generation_as "$task_dir" processor "$groupoffset_bin" "localhost:$kafka_port" "$group.second" "$topic" 0 > "$evidence_dir/offset-valid.json"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$topic" > "$evidence_dir/end-valid.txt"
python3 scripts/m1b_ci_offset_evidence.py "$evidence_dir" valid "$group.second" "$topic" 1 1
m1b_stop_runner "$processor_pid"; processor_pid=
m1b_stop_runner "$ingestor_pid"; ingestor_pid=
# An authorized test writer with the ingestor principal can forge a stale
# header. The strict processor must stop without DLQ/commit. Protecting the
# ingestor credential is part of the trusted-writer boundary.
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' AND source_generation='$id2' LIMIT 1 FORMAT TSVRaw" > "$evidence_dir/forged-source.json"
python3 -c 'import sys; sys.path.insert(0,"scripts"); from m1b_ci_generation_oracle import validate_forged_source; validate_forged_source(sys.argv[1])' "$evidence_dir"
m1b_generation_as "$task_dir" ingestor "$fixture_bin" "localhost:$kafka_port" "$topic" "tenant_id=tenant-a" "schema_version=2" "source_topic_generation=$id1" < "$evidence_dir/forged-source.json" > "$evidence_dir/forged-producer-ack.txt"
grep -q 'acknowledged partition=0 offset=1' "$evidence_dir/forged-producer-ack.txt"
start_processor "$id2" "$group.second" forged
for i in $(seq 1 100); do
  if grep -q 'topic generation differs from configured broker incarnation' "$evidence_dir/processor-forged.txt"; then break; fi
  sleep .1
done
grep -q 'topic generation differs from configured broker incarnation' "$evidence_dir/processor-forged.txt"
m1b_stop_runner "$processor_pid"; processor_pid=
m1b_generation_as "$task_dir" processor "$groupoffset_bin" "localhost:$kafka_port" "$group.second" "$topic" 0 > "$evidence_dir/offset-forged.json"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$topic" > "$evidence_dir/end-forged.txt"
python3 scripts/m1b_ci_offset_evidence.py "$evidence_dir" forged "$group.second" "$topic" 1 2
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$dlq" > "$evidence_dir/dlq-end-offsets.txt"
python3 - "$evidence_dir/dlq-end-offsets.txt" "$dlq" <<'PY'
import sys
assert open(sys.argv[1]).read().strip()==f'{sys.argv[2]}:0:0'
PY
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,event_id,payload_hash,source_topic,source_generation,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts.jsonl"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_records,canonical_payload_json FROM observability.metric_events_canonical_v2 WHERE logical_key='client:event:topic-reused' FORMAT JSONEachRow" > "$evidence_dir/canonical.jsonl"
python3 scripts/m1b_ci_generation_oracle.py "$evidence_dir" "$topic" "$id1" "$id2"
