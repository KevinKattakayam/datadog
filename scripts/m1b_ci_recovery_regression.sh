#!/usr/bin/env bash
# Sourced only after m1b_ci_offset_commit.sh has created a secured task broker,
# ClickHouse schema, ACLs and one acknowledged source record.
ulimit -c 0
recovery_policy=${M1B_RECOVERY_BATCH_POLICY:-fixed}
[[ "$recovery_policy" == fixed || "$recovery_policy" == adaptive ]] || exit 2
printf '%s\n' "$recovery_policy" > "$evidence_dir/recovery-batch-policy.txt"
start_recovery_processor() {
  local label=$1 clickhouse_port=$2 failpoint=${3:-}
  env PROCESSOR_BATCH_POLICY="$recovery_policy" PROCESSOR_ADAPTIVE_MIN_RECORDS=1 \
    PROCESSOR_ADAPTIVE_INITIAL_RECORDS=1 PROCESSOR_ADAPTIVE_MAX_RECORDS=1 \
    PROCESSOR_ADAPTIVE_RSS_LOW_BYTES=167772160 PROCESSOR_ADAPTIVE_RSS_HIGH_BYTES=230686720 \
    KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group" CLICKHOUSE_URL="http://127.0.0.1:$clickhouse_port" CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true PROCESSOR_FAILPOINT="$failpoint" PROCESSOR_METRICS_PORT=19194 PROCESSOR_BATCH_SIZE=1 PROCESSOR_FLUSH_INTERVAL_MS=200 RUST_LOG=info python3 scripts/run_bounded.py --timeout 75 --address-gib 2 --reserve-gib 2 --rss-mib 256 --status-file "$evidence_dir/processor-$label-status.json" -- "$processor_bin" > "$evidence_dir/processor-$label.txt" 2>&1 &
  processor_pid=$!
  m1b_register_runner "$processor_pid" "$evidence_dir/processor-$label-status.json"
  # The crash failpoint may abort immediately after a durable write. Its
  # ledger row and abort marker are the startup evidence for that run.
  if [ "$label" = recovery ]; then
    m1b_wait_runner_port "$processor_pid" 19194 "recovery processor"
  fi
}
broker_frontier() {
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-consumer-groups --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --group "$group" --describe > "$evidence_dir/broker-$1.txt" 2>&1
}
wait_frontier_one() {
  local label=$1
  for _ in $(seq 1 150); do
    m1b_require_runner "$processor_pid" "recovery processor $label" || return 1
    broker_frontier "$label"
    if python3 -c 'import sys; assert any(x.split()[3:5]==["1","1"] for x in open(sys.argv[1]) if ".raw" in x)' "$evidence_dir/broker-$label.txt" 2>/dev/null; then return; fi
    sleep .2
  done
  echo 'broker frontier failed to reach acknowledged source' >&2
  exit 1
}

if [ "$mode" = crash ]; then
  start_recovery_processor fault "$ch_port" after_write_before_commit
  set +e
  wait "$processor_pid"
  first_rc=$?
  set -e
  processor_pid=
  [ "$first_rc" -ne 0 ] || { echo 'failpoint did not abort processor' >&2; exit 1; }
  grep -q 'after_write_before_commit' "$evidence_dir/processor-fault.txt"
  docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT source_topic,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts-before-restart.jsonl"
  python3 - "$evidence_dir" "$topic" <<'PY'
import json,sys
from pathlib import Path
d,t=Path(sys.argv[1]),sys.argv[2]
p=json.loads((d/'acknowledged-source.jsonl').read_text())
a=[json.loads(x) for x in (d/'attempts-before-restart.jsonl').read_text().splitlines()]
assert len(a)==1 and a[0]['source_topic']==t and int(a[0]['source_partition'])==0 and int(a[0]['source_offset'])==0 and json.loads(a[0]['payload_json'])==p
PY
  broker_frontier before-restart
  python3 - "$evidence_dir/broker-before-restart.txt" <<'PY'
import sys
for line in open(sys.argv[1]):
    if '.raw' in line:
        assert line.split()[3] in ('-','0'), line
PY
  start_recovery_processor recovery "$ch_port"
else
  python3 scripts/run_bounded.py --timeout 100 --address-gib 1 --reserve-gib 2 --rss-mib 64 --status-file "$evidence_dir/db-ack-proxy-status.json" -- python3 scripts/m1b_clickhouse_ack_proxy.py --listen-port 18127 --upstream-port "$ch_port" --evidence "$evidence_dir/db-ack-proxy.jsonl" --ready-file "$task_dir/db-ack-proxy.ready" > "$evidence_dir/db-ack-proxy-run.txt" 2>&1 &
  proxy_pid=$!
  m1b_register_runner "$proxy_pid" "$evidence_dir/db-ack-proxy-status.json"
  m1b_wait_runner_file "$proxy_pid" "$task_dir/db-ack-proxy.ready" "ClickHouse acknowledgement proxy"
  for _ in $(seq 1 50); do
    if curl -fsS --max-time 1 http://127.0.0.1:18127/ping >/dev/null 2>&1; then break; fi
    sleep .1
  done
  curl -fsS --max-time 1 http://127.0.0.1:18127/ping >/dev/null
  start_recovery_processor fault 18127
fi

wait_frontier_one after-recovery
m1b_stop_runner "$processor_pid"; processor_pid=
if [ "$mode" = db-ack ]; then
  m1b_stop_runner "$proxy_pid"; proxy_pid=
  python3 - "$evidence_dir/db-ack-proxy.jsonl" <<'PY'
import json,sys
rows=[json.loads(x) for x in open(sys.argv[1]) if x.strip()]
ledger=[r for r in rows if r['ledger']]
assert len(ledger)>=2 and ledger[0]['reply_lost'] and ledger[0]['upstream_status']==200
assert ledger[1]['upstream_status']==200 and ledger[1]['request_sha256']==ledger[0]['request_sha256'] and ledger[1]['request_bytes']==ledger[0]['request_bytes']
PY
fi

docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_topic,source_generation,source_partition,source_offset,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts.jsonl"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_records,canonical_payload_json FROM observability.metric_events_canonical_v2 WHERE logical_key LIKE '%$topic%' FORMAT JSONEachRow" > "$evidence_dir/canonical.jsonl"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$dlq" > "$evidence_dir/dlq-end-offsets.txt"
python3 - "$evidence_dir" "$topic" <<'PY'
import json,sys
from pathlib import Path
d,t=Path(sys.argv[1]),sys.argv[2]
p=json.loads((d/'acknowledged-source.jsonl').read_text())
a=[json.loads(x) for x in (d/'attempts.jsonl').read_text().splitlines()]
c=[json.loads(x) for x in (d/'canonical.jsonl').read_text().splitlines()]
assert len(a)>=2 and len(c)==1
identities={(x['tenant_id'],x['logical_key'],x['source_topic'],x['source_generation'],int(x['source_partition']),int(x['source_offset']),json.dumps(json.loads(x['payload_json']),sort_keys=True)) for x in a}
assert len(identities)==1
identity=next(iter(identities))
assert identity[0]=='default' and identity[2:]==(t,'',0,0,json.dumps(p,sort_keys=True))
assert c[0]['logical_key']==identity[1] and int(c[0]['source_records'])==1 and json.loads(c[0]['canonical_payload_json'])==p
assert all(line.rstrip().endswith(':0') for line in (d/'dlq-end-offsets.txt').read_text().splitlines())
print('PASS exact acknowledged source, replay attempts and one canonical payload')
PY
