#!/usr/bin/env bash
source scripts/m1b_ci_kafka_auth.sh
set -euo pipefail

# Manual, task-owned two-processor durable-write/revocation fixture.
# Requires prebuilt processor binary and Docker; never uses application volumes.
processor_bin=${1:?path to prebuilt processor binary}
evidence_dir=${2:?evidence directory}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1b-rebalance-ci.XXXXXX)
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
first_pid=
second_pid=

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
  stop_runner "$first_pid"
  stop_runner "$second_pid"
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

python3 scripts/resource_preflight.py m1b-distributed-rebalance > "$evidence_dir/preflight.json"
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
m1b_auth_client "$task_dir" processor
payload='{"name":"m1b.commit","value":11,"timestamp":1797000000000,"host":"commit-host"}'
printf '%s\n' "$payload" | docker exec -i -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-console-producer --bootstrap-server localhost:9092 --producer.config /task/ingestor.properties --topic "$topic" --producer-property acks=all
printf '%s\n' "$payload" > "$evidence_dir/acknowledged-source.jsonl"


barrier="$task_dir/barrier"
mkdir -p "$barrier"
start_processor() {
  local suffix=$1
  shift
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group" CLICKHOUSE_URL="http://127.0.0.1:$ch_port" CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true PROCESSOR_BATCH_SIZE=1 PROCESSOR_FLUSH_INTERVAL_MS=200 RUST_LOG=info "$@" python3 scripts/run_bounded.py --timeout 150 --address-gib 2 --reserve-gib 2 --rss-mib 384 -- "$processor_bin" > "$evidence_dir/processor-$suffix.txt" 2>&1 &
  last_pid=$!
}
start_processor old PROCESSOR_METRICS_PORT=19194 PROCESSOR_FAILPOINT=barrier_after_write_before_commit PROCESSOR_BARRIER_DIR="$barrier"
first_pid=$last_pid
for i in $(seq 1 400); do
  [ -f "$barrier/durable" ] && break
  sleep .1
done
[ -f "$barrier/durable" ] || { echo 'old processor never reached durable barrier' >&2; exit 1; }
docker exec "$ch" clickhouse-client --query "SELECT tenant_id,logical_key,source_topic,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts-before-revoke.jsonl"
[ -s "$evidence_dir/attempts-before-revoke.jsonl" ] || { echo 'durable marker without ledger row' >&2; exit 1; }
start_processor new PROCESSOR_METRICS_PORT=19195
second_pid=$last_pid
for i in $(seq 1 800); do
  if grep -q 'partitions revoked' "$evidence_dir/processor-old.txt" && grep -q 'partitions assigned' "$evidence_dir/processor-new.txt"; then break; fi
  sleep .1
done
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/admin.properties --group "$group" --describe --members --verbose > "$evidence_dir/group-members.txt"
grep -q 'partitions revoked' "$evidence_dir/processor-old.txt" || { echo 'old owner did not observe revoke' >&2; exit 1; }
grep -q 'partitions assigned' "$evidence_dir/processor-new.txt" || { echo 'new owner did not receive assignment' >&2; exit 1; }
touch "$barrier/release"
for i in $(seq 1 300); do
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/admin.properties --group "$group" --describe > "$evidence_dir/broker-after-rebalance.txt" 2>&1 || true
  if grep -q 'released uncommitted batch' "$evidence_dir/processor-old.txt" && python3 -c 'import sys; assert any(x.split()[3:5]==["1","1"] for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-after-rebalance.txt" 2>/dev/null; then break; fi
  sleep .1
done
grep -q 'released uncommitted batch' "$evidence_dir/processor-old.txt"
python3 -c 'import sys; assert any(x.split()[3:5]==["1","1"] for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-after-rebalance.txt"
docker exec "$ch" clickhouse-client --query "SELECT tenant_id,logical_key,source_topic,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts.jsonl"
docker exec "$ch" clickhouse-client --query "SELECT tenant_id,logical_key,source_records,canonical_payload_json FROM observability.metric_events_canonical_v2 WHERE logical_key LIKE '%$topic%' FORMAT JSONEachRow" > "$evidence_dir/canonical.jsonl"
python3 - "$evidence_dir" "$topic" <<'PY'
import json,sys
from pathlib import Path
d,t=Path(sys.argv[1]),sys.argv[2]
p=json.loads((d/'acknowledged-source.jsonl').read_text())
a=[json.loads(x) for x in (d/'attempts.jsonl').read_text().splitlines()]
c=[json.loads(x) for x in (d/'canonical.jsonl').read_text().splitlines()]
assert len(a)>=2 and len(c)==1, (a,c)
assert {(x['tenant_id'],x['source_topic'],int(x['source_partition']),int(x['source_offset']),x['payload_json']) for x in a}=={('default',t,0,0,json.dumps(p,separators=(',',':')))}
assert int(c[0]['source_records'])==1 and json.loads(c[0]['canonical_payload_json'])==p
print('PASS revoked old owner, new owner replay, exact source and canonical membership')
PY
