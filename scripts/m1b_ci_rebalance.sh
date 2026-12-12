#!/usr/bin/env bash
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_processes.sh
set -euo pipefail

# Manual, task-owned two-processor durable-write/revocation fixture.
# Requires prebuilt processor binary and Docker; never uses application volumes.
processor_bin=${1:?path to prebuilt processor binary}
evidence_dir=${2:?evidence directory}
fixture_bin=${3:?path to prebuilt authenticated fixture producer}
groupoffset_bin=${4:?path to authenticated group offset query}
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

cleanup() {
  m1b_cleanup_processes || return 1
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir"

}
trap cleanup EXIT

python3 scripts/resource_preflight.py m1b-distributed-rebalance > "$evidence_dir/preflight.json"
docker network create --label "m1b.task=$task_id" "$network" >/dev/null

docker volume create --label "m1b.task=$task_id" "${task_id}-ch-data" >/dev/null
docker run -d --label "m1b.task=$task_id" --name "$ch" --network "$network" --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 -p "127.0.0.1:${ch_port}:8123" --mount "type=volume,src=${task_id}-ch-data,dst=/var/lib/clickhouse" --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1b.xml,readonly" -e CLICKHOUSE_USER=m1b -e CLICKHOUSE_PASSWORD=m1b_local_only -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.3-alpine >/dev/null
m1b_auth_prepare "$task_dir"
m1b_auth_start_broker "$kafka" "$network" "$task_dir" "$kafka_port" "$kafka_port"

m1b_wait_ready "$kafka" "$ch" "$evidence_dir/readiness.txt"
docker exec -i "$ch" clickhouse-client --user m1b --password m1b_local_only --multiquery < infra/clickhouse/schema.sql
for t in "$topic" "$alerts" "$dlq"; do
  parts=1; [ "$t" = "$topic" ] && parts=2
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --create --topic "$t" --partitions "$parts" --replication-factor 1
done
m1b_auth_acls "$kafka" "$topic" "$alerts" "$dlq" "$group"
m1b_auth_client "$task_dir" ingestor
for part in 0 1; do
  payload="{\"name\":\"m1b.rebalance.$part\",\"value\":$((11+part)),\"timestamp\":1797000000000,\"host\":\"commit-host\"}"
  printf '%s' "$payload" | "$fixture_bin" "localhost:$kafka_port" "$topic" "--partition=$part" > "$evidence_dir/producer-$part-ack.txt"
  python3 - "$part" "$payload" >> "$evidence_dir/acknowledged-sources.jsonl" <<'PY'
import json,sys
print(json.dumps({'partition':int(sys.argv[1]),'payload':json.loads(sys.argv[2])}))
PY
  grep -q "acknowledged partition=$part offset=0" "$evidence_dir/producer-$part-ack.txt"
done
m1b_auth_client "$task_dir" processor


barrier="$task_dir/barrier"
mkdir -p "$barrier"
start_processor() {
  local suffix=$1
  shift
  local flush_ms=200
  [ "$suffix" = old ] && flush_ms=60000
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group" CLICKHOUSE_URL="http://127.0.0.1:$ch_port" CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true PROCESSOR_BATCH_SIZE=2 PROCESSOR_FLUSH_INTERVAL_MS="$flush_ms" RUST_LOG=info "$@" python3 scripts/run_bounded.py --timeout 150 --address-gib 2 --reserve-gib 2 --rss-mib 384 --status-file "$evidence_dir/processor-$suffix-status.json" -- "$processor_bin" > "$evidence_dir/processor-$suffix.txt" 2>&1 &
  last_pid=$!
  m1b_register_runner "$last_pid" "$evidence_dir/processor-$suffix-status.json"
  if [ "$suffix" = old ]; then m1b_wait_runner_port "$last_pid" 19194 "old processor"; else m1b_wait_runner_port "$last_pid" 19195 "new processor"; fi
}
start_processor old PROCESSOR_METRICS_PORT=19194 PROCESSOR_FAILPOINT=barrier_after_write_before_commit PROCESSOR_BARRIER_DIR="$barrier"
first_pid=$last_pid
for i in $(seq 1 400); do
  m1b_require_runner "$first_pid" "old processor" || exit 1
  [ -f "$barrier/durable" ] && break
  sleep .1
done
[ -f "$barrier/durable" ] || { echo 'old processor never reached durable barrier' >&2; exit 1; }
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_topic,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts-before-revoke.jsonl"
[ -s "$evidence_dir/attempts-before-revoke.jsonl" ] || { echo 'durable marker without ledger row' >&2; exit 1; }
python3 - "$evidence_dir/attempts-before-revoke.jsonl" <<'PY'
import json,sys
rows=[json.loads(x) for x in open(sys.argv[1])]
assert len(rows)==2 and {(int(r['source_partition']),int(r['source_offset'])) for r in rows}=={(0,0),(1,0)}
PY
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --group "$group" --describe --members --verbose > "$evidence_dir/group-before-rebalance.txt"
python3 - "$evidence_dir/group-before-rebalance.txt" "$topic" <<'PY'
import re,sys
assignments=re.findall(re.escape(sys.argv[2])+r'\(([^)]*)\)',open(sys.argv[1]).read())
assert len(assignments)==1 and set(map(int,re.findall(r'\d+',assignments[0])))=={0,1},assignments
PY
for part in 0 1; do
  "$groupoffset_bin" "localhost:$kafka_port" "$group" "$topic" "$part" > "$evidence_dir/offset-before-$part.json"
done
python3 - "$evidence_dir" "$group" "$topic" <<'PY'
import json,sys
from pathlib import Path
d,g,t=Path(sys.argv[1]),sys.argv[2],sys.argv[3]
for p in (0,1):
    row=json.loads((d/f'offset-before-{p}.json').read_text())
    assert row=={'group':g,'topic':t,'partition':p,'status':'absent','offset':-1},row
PY
python3 - "$evidence_dir/processor-old.txt" <<'PY'
import sys
sys.path.insert(0,'scripts')
from m1b_ci_rebalance_oracle import callback_partitions
assert {0,1} in callback_partitions(open(sys.argv[1]).read(),'assigned')
PY
start_processor new PROCESSOR_METRICS_PORT=19195
second_pid=$last_pid
for i in $(seq 1 800); do
  m1b_require_runner "$first_pid" "old processor" || exit 1
  m1b_require_runner "$second_pid" "new processor" || exit 1
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --group "$group" --describe --members --verbose > "$evidence_dir/group-members.txt" 2>&1 || true
  if python3 -c 'import sys; sys.path.insert(0,"scripts"); from m1b_ci_rebalance_oracle import transfer; transfer(*sys.argv[1:])' "$evidence_dir" "$topic" 2>/dev/null; then break; fi
  sleep .1
done
python3 -c 'import sys; sys.path.insert(0,"scripts"); from m1b_ci_rebalance_oracle import transfer; transfer(*sys.argv[1:])' "$evidence_dir" "$topic"
touch "$barrier/release"
for i in $(seq 1 300); do
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --group "$group" --describe > "$evidence_dir/broker-after-rebalance.txt" 2>&1 || true
  if python3 - "$evidence_dir" "$topic" <<'PY'
import re,sys
sys.path.insert(0,'scripts')
from m1b_ci_rebalance_oracle import transfer
d,t=sys.argv[1:]
revoked=transfer(d,t)
old=open(d+'/processor-old.txt').read()
assert all(any('released uncommitted batch' in line and re.search(rf'partition\s*=\s*{part}\b',line) for line in old.splitlines()) for part in revoked)
frontiers={int(f[2]):f[3:5] for line in open(d+'/broker-after-rebalance.txt') if len(f:=line.split())>=5 and f[1]==t and f[2] in ('0','1')}
assert frontiers=={0:['1','1'],1:['1','1']}
PY
  then break; fi
  sleep .1
done
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_topic,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts.jsonl"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_records,canonical_payload_json FROM observability.metric_events_canonical_v2 WHERE logical_key LIKE '%$topic%' FORMAT JSONEachRow" > "$evidence_dir/canonical.jsonl"
python3 scripts/m1b_ci_rebalance_oracle.py "$evidence_dir" "$topic" | tee "$evidence_dir/oracle.txt"
