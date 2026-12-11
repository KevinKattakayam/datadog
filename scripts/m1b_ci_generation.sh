#!/usr/bin/env bash
source scripts/m1b_ci_kafka_auth.sh
set -euo pipefail

# Manual, task-owned broker topic-incarnation and trusted-header fixture.
# Requires prebuilt processor binary and Docker; never uses application volumes.
processor_bin=${1:?path to prebuilt processor binary}
ingestor_bin=${2:?path to prebuilt ingestor binary}
topicid_bin=${3:?path to prebuilt topic ID oracle}
fixture_bin=${4:?path to prebuilt Kafka fixture producer}
evidence_dir=${5:?evidence directory}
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

stop_runner() {
  local runner=$1
  [ -z "$runner" ] && return
  # run_bounded starts its child in a task-owned process group. Stop that
  # group before the monitor so a failed fixture cannot leave clients alive.
  for child in $(ps -o pid= --ppid "$runner" 2>/dev/null); do
    kill -TERM -- "-$child" 2>/dev/null || true
  done
  kill "$runner" 2>/dev/null || true
  wait "$runner" 2>/dev/null || true
}
cleanup() {
  set +e
  stop_runner "$processor_pid"
  stop_runner "$ingestor_pid"
  cat /proc/meminfo > "$evidence_dir/host-meminfo.txt"
  cat /proc/pressure/memory > "$evidence_dir/host-memory-pressure.txt"
  for c in "$kafka" "$ch"; do
    docker exec "$c" sh -c 'cat /sys/fs/cgroup/memory.peak; cat /sys/fs/cgroup/memory.events; cat /sys/fs/cgroup/memory.swap.current' > "$evidence_dir/$c-memory.txt" 2>&1
    docker inspect "$c" --format '{{.Name}} {{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' >> "$evidence_dir/exit-states.txt" 2>&1
    docker logs --tail 150 "$c" > "$evidence_dir/$c.log" 2>&1
    docker stop "$c" >/dev/null 2>&1
    docker rm "$c" >/dev/null 2>&1
  done
  docker network rm "$network" >/dev/null 2>&1
  rm -rf -- "$task_dir"
}
trap cleanup EXIT

python3 scripts/resource_preflight.py m1b-distributed-small > "$evidence_dir/preflight.json"
docker network create "$network" >/dev/null
mkdir -p "$task_dir/kafka" "$task_dir/ch"
docker run -d --name "$ch" --network "$network" --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 -p "127.0.0.1:${ch_port}:8123" --mount "type=bind,src=$task_dir/ch,dst=/var/lib/clickhouse" --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1b.xml,readonly" -e CLICKHOUSE_USER=m1b -e CLICKHOUSE_PASSWORD=m1b_local_only -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.3-alpine >/dev/null
m1b_auth_prepare "$task_dir"
m1b_auth_start_broker "$kafka" "$network" "$task_dir" "$kafka_port" "$kafka_port"

for i in $(seq 1 45); do
  if docker exec "$ch" clickhouse-client --query 'SELECT 1' >/dev/null 2>&1 && docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/admin.properties --list >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec -i "$ch" clickhouse-client --multiquery < infra/clickhouse/schema.sql
for t in "$topic" "$alerts" "$dlq"; do
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/admin.properties --create --topic "$t" --partitions 1 --replication-factor 1
done
m1b_auth_acls "$kafka" "$topic" "$alerts" "$dlq" "$group"
m1b_auth_client "$task_dir" ingestor

printf '%s:tenant-a\n' "$(printf %s m1b-local-test-key | sha256sum | cut -d' ' -f1)" > "$task_dir/keys"
start_ingestor() {
  local configured=$1
  local label=$2
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_GENERATION="$configured" API_KEYS_PATH="$task_dir/keys" INGESTOR_PORT=18080 INGESTOR_DRAIN_DELAY_SECONDS=1 python3 scripts/run_bounded.py --timeout 180 --address-gib 2 --reserve-gib 2 --rss-mib 128 -- "$ingestor_bin" > "$evidence_dir/ingestor-$label.txt" 2>&1 &
  ingestor_pid=$!
}
start_processor() {
  local expected=$1
  local group_id=$2
  local label=$3
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group_id" CLICKHOUSE_URL="http://127.0.0.1:$ch_port" CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true KAFKA_SASL_USERNAME=processor KAFKA_SASL_PASSWORD_FILE="$task_dir/processor.password" PROCESSOR_EXPECTED_TOPIC_GENERATION="$expected" PROCESSOR_METRICS_PORT=19194 PROCESSOR_BATCH_SIZE=1 PROCESSOR_FLUSH_INTERVAL_MS=200 RUST_LOG=info python3 scripts/run_bounded.py --timeout 130 --address-gib 2 --reserve-gib 2 --rss-mib 384 -- "$processor_bin" > "$evidence_dir/processor-$label.txt" 2>&1 &
  processor_pid=$!
}
wait_ready() {
  for i in $(seq 1 100); do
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
    docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/admin.properties --group "$group_id" --describe > "$evidence_dir/broker-${group_id##*.}.txt" 2>&1 || true
    if python3 -c 'import sys; assert any(x.split()[3:5]==[sys.argv[2],sys.argv[2]] for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-${group_id##*.}.txt" "$target" 2>/dev/null; then return; fi
    sleep .2
  done
  echo "broker group $group_id did not reach $target" >&2; exit 1
}

id1=$("$topicid_bin" "localhost:$kafka_port" "$topic")
[[ "$id1" =~ ^kafka-id:[0-9a-f]{32}$ ]] || { echo 'invalid broker topic UUID' >&2; exit 1; }
printf '%s\n' "$id1" > "$evidence_dir/topic-id-first.txt"
cat > "$evidence_dir/input.json" <<'JSON'
{"schema_version":2,"name":"m1b.generation","value":3,"unit":"count","tags":{"a":"b"},"timestamp":1797002712,"host":"generation-host","tenant_id":"forged","event_id":"event:topic-reused"}
JSON
start_ingestor broker-id first
wait_ready
post first
start_processor "$id1" "$group.first" first
wait_frontier 1 "$group.first"
stop_runner "$processor_pid"; processor_pid=
stop_runner "$ingestor_pid"; ingestor_pid=
id_restart=$("$topicid_bin" "localhost:$kafka_port" "$topic")
[ "$id_restart" = "$id1" ] || { echo 'topic UUID rotated across ordinary restart' >&2; exit 1; }
start_ingestor "$id1" restart
wait_ready
post restart
start_processor "$id1" "$group.first" restart
wait_frontier 2 "$group.first"
stop_runner "$processor_pid"; processor_pid=
stop_runner "$ingestor_pid"; ingestor_pid=

docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/admin.properties --delete --topic "$topic"
for i in $(seq 1 100); do
  if ! "$topicid_bin" "localhost:$kafka_port" "$topic" > /dev/null 2>&1; then break; fi
  sleep .2
done
if "$topicid_bin" "localhost:$kafka_port" "$topic" > /dev/null 2>&1; then echo 'topic not deleted' >&2; exit 1; fi
for i in $(seq 1 100); do
  if docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/admin.properties --create --topic "$topic" --partitions 1 --replication-factor 1 > "$evidence_dir/topic-recreate.txt" 2>&1; then break; fi
  sleep .2
done
id2=$("$topicid_bin" "localhost:$kafka_port" "$topic")
[[ "$id2" =~ ^kafka-id:[0-9a-f]{32}$ && "$id2" != "$id1" ]] || { echo 'recreated topic retained old UUID' >&2; exit 1; }
printf '%s\n' "$id2" > "$evidence_dir/topic-id-recreated.txt"
start_ingestor "$id1" stale-config
for i in $(seq 1 50); do
  if grep -q 'configured topic generation' "$evidence_dir/ingestor-stale-config.txt"; then break; fi
  sleep .1
done
grep -q 'configured topic generation' "$evidence_dir/ingestor-stale-config.txt" || { echo 'stale generation was not rejected' >&2; exit 1; }
stop_runner "$ingestor_pid"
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
stop_runner "$processor_pid"; processor_pid=
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/admin.properties --group "$group.second" --describe > "$evidence_dir/broker-mismatch.txt" 2>&1
python3 -c 'import sys; assert any(x.split()[3] in ("-","0") and x.split()[4]=="1" for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-mismatch.txt"
start_processor "$id2" "$group.second" recreated
wait_frontier 1 "$group.second"
stop_runner "$processor_pid"; processor_pid=
stop_runner "$ingestor_pid"; ingestor_pid=
# An authorized test writer with the ingestor principal can forge a stale
# header. The strict processor must stop without DLQ/commit. Protecting the
# ingestor credential is part of the trusted-writer boundary.
printf '%s\n' "$(docker exec "$ch" clickhouse-client --query "SELECT payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' AND source_generation='$id2' LIMIT 1 FORMAT TSVRaw")" | "$fixture_bin" "localhost:$kafka_port" "$topic" "tenant_id=tenant-a" "schema_version=2" "source_topic_generation=$id1" > "$evidence_dir/forged-producer-ack.txt"
start_processor "$id2" "$group.second" forged
for i in $(seq 1 100); do
  if grep -q 'topic generation differs from configured broker incarnation' "$evidence_dir/processor-forged.txt"; then break; fi
  sleep .1
done
grep -q 'topic generation differs from configured broker incarnation' "$evidence_dir/processor-forged.txt"
stop_runner "$processor_pid"; processor_pid=
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/admin.properties --group "$group.second" --describe > "$evidence_dir/broker-forged.txt" 2>&1
python3 -c 'import sys; assert any(x.split()[3:5]==["1","2"] for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-forged.txt"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/admin.properties --topic "$dlq" > "$evidence_dir/dlq-end-offsets.txt"
python3 - "$evidence_dir/dlq-end-offsets.txt" "$dlq" <<'PY'
import sys
assert open(sys.argv[1]).read().strip()==f'{sys.argv[2]}:0:0'
PY
docker exec "$ch" clickhouse-client --query "SELECT tenant_id,event_id,payload_hash,source_topic,source_generation,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts.jsonl"
docker exec "$ch" clickhouse-client --query "SELECT tenant_id,logical_key,source_records,canonical_payload_json FROM observability.metric_events_canonical_v2 WHERE logical_key='client:event:topic-reused' FORMAT JSONEachRow" > "$evidence_dir/canonical.jsonl"
python3 scripts/m1b_ci_generation_oracle.py "$evidence_dir" "$topic" "$id1" "$id2"
