#!/usr/bin/env bash
set -euo pipefail
# C5 bounded broker -> processor -> ledger -> snapshot -> reducer -> publication.
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_generation_principal.sh
source scripts/m1b_ci_processes.sh
processor_bin=${1:?processor binary}
ingestor_bin=${2:?ingestor binary}
topicid_bin=${3:?topicid binary}
groupoffset_bin=${4:?groupoffset binary}
rawobserver_bin=${5:?rawobserver binary}
reducer_bin=${6:?reducer binary}
evidence_dir=${7:?evidence directory}
read_hook=${8:-}
[[ -z "$read_hook" || "$read_hook" == c6 ]] || { echo 'unsupported read hook' >&2; exit 2; }
mkdir -p "$evidence_dir"
if [[ -n "${M2A2_SMOKE_MODE:-}" ]]; then
  [[ "$M2A2_SMOKE_MODE" == s0 || "$M2A2_SMOKE_MODE" == s1 ]] || exit 2
  task_dir=$(mktemp -d "/tmp/m2a2-$M2A2_SMOKE_MODE-ci.XXXXXX")
else
  task_dir=$(mktemp -d /tmp/m1c-c5-ci.XXXXXX)
fi
task_id=${task_dir##*/}
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
network=$task_id-net kafka=$task_id-kafka ch=$task_id-ch
topic=$task_id.raw alerts=$task_id.alerts dlq=$task_id.dlq group=$task_id.group
processor_pid= ingestor_pid=
cleanup() {
  local fixture_rc=$? host_rc=0 docker_rc=0
  m1b_cleanup_processes || host_rc=$?
  for file in host-process-cleanup.json host-process-registered.tsv; do
    [[ ! -f "$task_dir/$file" ]] || cp -- "$task_dir/$file" "$evidence_dir/$file" || host_rc=1
  done
  for status in "$task_dir"/*-status.json; do
    [[ ! -f "$status" ]] || cp -- "$status" "$evidence_dir/${status##*/}" || host_rc=1
  done
  if [[ -d "$task_dir" ]]; then
    python3 - "$task_dir" "$evidence_dir" <<'PY' || host_rc=1
from pathlib import Path
import sys
task,evidence=map(Path,sys.argv[1:3]); secrets=[]
for path in list(task.glob('*.password'))+list((task/'creds').glob('*.password')):
    if path.is_file(): secrets.append(path.read_bytes().strip())
leaked=[]
for path in evidence.rglob('*'):
    if not path.is_file(): continue
    content=path.read_bytes()
    for secret in secrets:
        if secret and secret in content:
            content=content.replace(secret,b'[REDACTED]'); leaked.append(path.name)
    path.write_bytes(content)
if leaked: raise SystemExit('task credential redacted from retained evidence')
PY
  fi
  if [[ "$fixture_rc" -ne 0 && -d "$task_dir" ]]; then
    for name in "$ch" "$kafka"; do
      docker logs --tail 300 "$name" > "$task_dir/$name-error.log" 2>&1 || true
      python3 - "$task_dir" "$name" "$evidence_dir/$name-error-sanitized.txt" <<'PY' || host_rc=1
from pathlib import Path
import re,sys
task,name,target=Path(sys.argv[1]),sys.argv[2],Path(sys.argv[3]); data=(task/(name+'-error.log')).read_text(errors='replace')
for secret_file in list(task.glob('*.password'))+list((task/'creds').glob('*.password')):
    if secret_file.is_file(): data=data.replace(secret_file.read_text().strip(),'[REDACTED]')
data=re.sub(r'(?i)(password\s*[=:]\s*)\S+',r'\1[REDACTED]',data)
target.write_text(data[:100_000])
PY
    done
  fi
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir" || docker_rc=$?
  rm -f -- "$evidence_dir/$ch-final.log" "$evidence_dir/$kafka-final.log"
  printf 'fixture_exit=%s host_cleanup_exit=%s docker_cleanup_exit=%s\n' "$fixture_rc" "$host_rc" "$docker_rc" > "$evidence_dir/exits.txt"
  [[ "$fixture_rc" -eq 0 && "$host_rc" -eq 0 && "$docker_rc" -eq 0 ]]
}
trap cleanup EXIT
python3 scripts/resource_preflight.py m1b-distributed-small > "$evidence_dir/preflight.json"
umask 077
python3 - "$task_dir" "$evidence_dir" <<'PY'
from pathlib import Path
import hashlib,json,os,secrets,sys,time
task,evidence=map(Path,sys.argv[1:3]); passwords={n:secrets.token_urlsafe(24) for n in ('admin','processor-ch','publisher','reader','api-a','api-b')}
for name,value in passwords.items(): (task/(name+'.password')).write_text(value+'\n')
for suffix in ('a','b'):
    (task/('api-'+suffix+'.header')).write_text('Authorization: Bearer '+passwords['api-'+suffix]+'\n')
(task/'ch.env').write_text('CLICKHOUSE_USER=m1c\nCLICKHOUSE_PASSWORD='+passwords['admin']+'\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\n')
digest=hashlib.sha256(passwords['processor-ch'].encode()).hexdigest()
(task/'processor-role.sql').write_text("CREATE USER IF NOT EXISTS m1c_processor IDENTIFIED WITH sha256_hash BY '"+digest+"';\n"
    'GRANT SELECT, INSERT ON observability.metrics TO m1c_processor;\n'
    'GRANT INSERT ON observability.alerts TO m1c_processor;\n'
    'GRANT INSERT ON observability.metric_event_attempts_v2 TO m1c_processor;\n')
stamp=int(time.time()); start=(stamp//3600)*3600
(task/'window.json').write_text(json.dumps({'timestamp':stamp,'start_ms':start*1000,'end_ms':(start+3600)*1000})+'\n')
base={'schema_version':2,'name':'m1c.c5.scalar','unit':'count','tags':{},'host':'c5-host','tenant_id':'forged'}
spec=[('a-one','tenant-a','event:shared',1,stamp),('a-two','tenant-a','event:a-two',2,stamp),
      ('b-one','tenant-b','event:shared',3,stamp),('a-retry','tenant-a','event:shared',1,stamp),
      ('a-four','tenant-a','event:a-four',4,stamp),('a-late-retry','tenant-a','event:shared',1,stamp),
      ('a-conflict','tenant-a','event:a-two',20,stamp-7200)]
for label,tenant,ident,value,event_time in spec:
    payload={**base,'event_id':ident,'value':value,'timestamp':event_time}
    if os.environ.get('M2_RESOURCE_VARIATION') == '1':
        # Same logical retry keeps the same bytes; dimensions are not part of
        # the C5 rollup grouping, but original broker bytes remain verified.
        # The ingestor permits at most 20 tags and 256 bytes per value.
        shapes={'event:shared':(0,0),'event:a-two':(8,128),'event:a-four':(20,256)}
        count,width=(1,64) if tenant=='tenant-b' else shapes.get(ident,(0,0))
        payload['tags']={f'm2_pad_{i:02d}':'x'*width for i in range(count)}
    (task/(label+'.json')).write_text(json.dumps(payload,separators=(',',':'))+'\n')
(evidence/'input-specification.json').write_text(json.dumps({'window':{'start_ms':start*1000,'end_ms':(start+3600)*1000},
   'records':[{'label':a,'tenant':b,'event_id':c,'value':d,'timestamp':e} for a,b,c,d,e in spec]},sort_keys=True)+'\n')
PY
mkdir -p "$evidence_dir/inputs"
cp -- "$task_dir"/a-*.json "$task_dir"/b-one.json "$task_dir/window.json" "$evidence_dir/inputs/"
m1b_auth_prepare "$task_dir"
docker network create --label "m1c.task=$task_id" "$network" >/dev/null
docker volume create --label "m1c.task=$task_id" "$task_id-ch-data" >/dev/null
docker run -d --label "m1c.task=$task_id" --name "$ch" --network "$network" \
  --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 -p 127.0.0.1:18126:8123 \
  --mount "type=volume,src=$task_id-ch-data,dst=/var/lib/clickhouse" \
  --mount "type=bind,src=$task_dir,dst=/task/m1c,readonly" \
  --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1c.xml,readonly" \
  --env-file "$task_dir/ch.env" clickhouse/clickhouse-server:24.3-alpine >/dev/null
m1b_auth_start_broker "$kafka" "$network" "$task_dir" 29096 29096 m1c.task
admin() { bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password "$@"; }
app() { python3 scripts/m1c_publication.py "$@" --container "$ch"; }
ready=0
for _ in $(seq 1 60); do
  if admin --query 'SELECT 1' >/dev/null 2>&1 && docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --list >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[[ "$ready" -eq 1 ]] || { echo 'task broker or database did not become ready' >&2; exit 1; }
printf 'kafka=ready clickhouse=ready\n' > "$evidence_dir/readiness.txt"
admin --multiquery < infra/clickhouse/schema.sql
admin --multiquery < "$task_dir/processor-role.sql"
python3 scripts/m1c_publication_roles.py "$task_dir/publisher.password" "$task_dir/reader.password" -- bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password > "$evidence_dir/roles.txt"
for name in "$topic" "$alerts" "$dlq"; do
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --create --topic "$name" --partitions 1 --replication-factor 1 >/dev/null
done
m1b_auth_acls "$kafka" "$topic" "$alerts" "$dlq" "$group"
id=$(m1b_generation_as "$task_dir" ingestor "$topicid_bin" localhost:29096 "$topic")
[[ "$id" =~ ^kafka-id:[0-9a-f]{32}$ ]] || { echo 'invalid broker topic generation' >&2; exit 1; }
printf '%s\n' "$id" > "$evidence_dir/topic-generation.txt"
for tenant in a b; do
  name=tenant-$tenant
  key=$(cat "$task_dir/api-$tenant.password")
  printf '%s:%s\n' "$(printf %s "$key" | sha256sum | cut -d' ' -f1)" "$name" >> "$task_dir/keys"
done
start_ingestor() {
  local label=$1
  m1b_generation_start "$task_dir" ingestor "$evidence_dir/ingestor-$label.txt" "$task_dir/ingestor-$label-status.json" \
    env KAFKA_BOOTSTRAP_SERVERS=localhost:29096 KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_GENERATION="$id" API_KEYS_PATH="$task_dir/keys" INGESTOR_PORT=18080 INGESTOR_DRAIN_DELAY_SECONDS=1 \
    python3 scripts/run_bounded.py --timeout 230 --address-gib 2 --reserve-gib 2 --rss-mib 128 --status-file "$task_dir/ingestor-$label-status.json" -- "$ingestor_bin"
  ingestor_pid=$M1B_GENERATION_PID
  for _ in $(seq 1 100); do
    m1b_require_runner "$ingestor_pid" ingestor
    if curl -fsS --max-time 1 http://127.0.0.1:18080/ready >/dev/null 2>&1; then return; fi
    sleep .1
  done
  echo 'ingestor readiness timed out' >&2; return 1
}
processor_statuses=()
start_processor() {
  local label=$1 failpoint=${2:-}
  local status="$task_dir/processor-$label-status.json"
  local smoke_url=http://127.0.0.1:18126 smoke_batch=1 smoke_timeout=
  if [[ -n "${M2A2_SMOKE_MODE:-}" ]]; then
    smoke_url=${M2A2_CLICKHOUSE_URL:-$smoke_url}
    smoke_batch=${M2A2_BATCH_SIZE:-16}
    smoke_timeout=30000
  fi
  m1b_generation_check_principal "$task_dir" processor
  (
    m1b_auth_client "$task_dir" processor
    export KAFKA_BOOTSTRAP_SERVERS=localhost:29096 KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group"
    export CLICKHOUSE_URL="$smoke_url" CLICKHOUSE_USER=m1c_processor
    CLICKHOUSE_PASSWORD=$(cat "$task_dir/processor-ch.password"); export CLICKHOUSE_PASSWORD
    export PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true PROCESSOR_EXPECTED_TOPIC_GENERATION="$id" PROCESSOR_FAILPOINT="$failpoint"
    export PROCESSOR_METRICS_PORT=19194 PROCESSOR_BATCH_SIZE="$smoke_batch" PROCESSOR_FLUSH_INTERVAL_MS=200 RUST_LOG=info
    if [[ -n "$smoke_timeout" ]]; then export PROCESSOR_CLICKHOUSE_TIMEOUT_MS="$smoke_timeout"; fi
    exec python3 scripts/run_bounded.py --timeout 180 --address-gib 2 --reserve-gib 2 --rss-mib 384 --status-file "$status" -- "$processor_bin"
  ) > "$evidence_dir/processor-$label.txt" 2>&1 &
  processor_pid=$!
  m1b_register_runner "$processor_pid" "$status"
  processor_statuses+=("$status")
  if [[ -z "$failpoint" ]]; then m1b_wait_runner_port "$processor_pid" 19194 "processor $label"; fi
}
post() {
  local label=$1 tenant=$2 code
  code=$(curl -sS --max-time 10 -o "$evidence_dir/http-$label.txt" -w '%{http_code}' \
    -H @"$task_dir/api-$tenant.header" -H 'Content-Type: application/json' \
    --data-binary @"$task_dir/$label.json" http://127.0.0.1:18080/ingest)
  [[ "$code" == 202 ]] || { echo "HTTP ingestion $label returned $code" >&2; return 1; }
  printf '%s 202\n' "$label" >> "$evidence_dir/http-acks.txt"
}
offset() { m1b_generation_as "$task_dir" processor "$groupoffset_bin" localhost:29096 "$group" "$topic" 0; }
end() { docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$topic"; }
wait_commit() {
  local wanted=$1 label=$2 result rc
  for _ in $(seq 1 150); do
    m1b_require_runner "$processor_pid" "processor $label" || return 1
    result=$(offset 2> "$task_dir/offset-error.txt") && rc=0 || rc=$?
    if [[ "$rc" -eq 0 ]]; then
      if python3 - "$result" "$wanted" <<'PY' >/dev/null 2>&1; then return; fi
import json,sys
r=json.loads(sys.argv[1]); assert r['status']=='committed' and r['offset']==int(sys.argv[2])
PY
    else
      grep -Eiq 'COORDINATOR_NOT_AVAILABLE|Coordinator.*not available|NOT_COORDINATOR' "$task_dir/offset-error.txt" || { echo 'nontransient authenticated offset query failure' >&2; return 1; }
    fi
    sleep .2
  done
  echo "processor $label did not commit $wanted" >&2; return 1
}
stop_processor() { m1b_stop_runner "$processor_pid"; processor_pid=; }
stop_ingestor() { m1b_stop_runner "$ingestor_pid"; ingestor_pid=; }
capture() {
  local label=$1 status args=()
  for status in "${processor_statuses[@]}"; do args+=(--processor-status "$status"); done
  python3 scripts/m1c_broker_capture.py --task-dir "$task_dir" --container "$ch" --kafka "$kafka" \
    --topic "$topic" --group "$group" --topicid "$topicid_bin" --groupoffset "$groupoffset_bin" \
    "${args[@]}" --output "$task_dir/exports" --tenant tenant-a --tenant tenant-b \
    --start-ms "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["start_ms"])' "$task_dir/window.json")" \
    --end-ms "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["end_ms"])' "$task_dir/window.json")" \
    --source-revision "$(git rev-parse HEAD)" > "$evidence_dir/snapshot-$label.json"
  python3 scripts/m1c_snapshot_export.py verify --output "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["snapshot_dir"])' "$evidence_dir/snapshot-$label.json")" > "$evidence_dir/snapshot-$label-verified.json"
}
snapshot_dir() { python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["snapshot_dir"])' "$evidence_dir/snapshot-$1.json"; }
reduce() {
  local label=$1
  "$reducer_bin" --snapshot "$(snapshot_dir "$label")" --output "$task_dir/rebuilds-$label" \
    --verifier "$PWD/scripts/m1c_snapshot_export.py" --code-revision "$(git rev-parse HEAD)" > "$evidence_dir/rebuild-$label-path.txt"
}
if [[ -n "${M2A2_SMOKE_MODE:-}" ]]; then
  source scripts/m2a2_ci_smoke.sh
  exit 0
fi
start_ingestor first
start_processor baseline
if [[ "${M2_RESOURCE_OBSERVE:-0}" == 1 ]]; then
  observed=0 view=
  for _ in $(seq 1 30); do
    m1b_require_runner "$processor_pid" 'resource baseline processor'
    view=$(curl -fsS --max-time 2 http://127.0.0.1:19194/metrics 2>/dev/null) || view=
    if grep -Eq '^processor_native_queue_sample_available\{role="consumer"\} 1' <<< "$view" &&
       grep -Eq '^processor_native_queue_sample_available\{role="alerts"\} 1' <<< "$view" &&
       grep -Eq '^processor_native_queue_sample_available\{role="dlq"\} 1' <<< "$view"; then observed=1; break; fi
    sleep .5
  done
  [[ "$observed" == 1 ]] || { echo 'native client statistics did not become available' >&2; exit 1; }
fi
post a-one a
if [[ "${M2_RESOURCE_OUTAGE:-0}" == 1 ]]; then
  wait_commit 1 baseline
  failure_baseline=$(curl -fsS --max-time 2 http://127.0.0.1:19194/metrics | awk '$1=="processor_clickhouse_request_failures_total" {print $2}')
  [[ "$failure_baseline" =~ ^[0-9]+$ ]] || { echo 'missing pre-outage failure counter' >&2; exit 1; }
  offset > "$evidence_dir/m2-outage-frontier-before.json"
  docker stop --time 5 "$ch" >/dev/null
  printf 'failure_baseline=%s\n' "$failure_baseline" > "$evidence_dir/m2-outage.txt"
  printf 'task_id=%s\ntopic=%s\ngroup=%s\ngeneration=%s\npartition=0\nprocessor_label=baseline\n' \
    "$task_id" "$topic" "$group" "$id" >> "$evidence_dir/m2-outage.txt"
  printf 'stopped_unix=%s\n' "$(date +%s)" >> "$evidence_dir/m2-outage.txt"
  post a-two a
  failure_after=0
  for _ in $(seq 1 80); do
    failure_after=$(curl -fsS --max-time 2 http://127.0.0.1:19194/metrics 2>/dev/null | awk '$1=="processor_clickhouse_request_failures_total" {print $2}') || failure_after=0
    [[ "$failure_after" =~ ^[0-9]+$ ]] && ((failure_after > failure_baseline)) && break
    sleep .5
  done
  offset > "$evidence_dir/m2-outage-frontier-during.json"
  python3 - "$evidence_dir/m2-outage-frontier-before.json" "$evidence_dir/m2-outage-frontier-during.json" <<'PY'
import json,sys
before=json.load(open(sys.argv[1])); during=json.load(open(sys.argv[2]))
assert before['status']=='committed' and during['status']=='committed'
assert before['offset']==during['offset']==1
PY
  printf 'failure_after=%s\n' "$failure_after" >> "$evidence_dir/m2-outage.txt"
  [[ "$failure_after" =~ ^[0-9]+$ ]] && ((failure_after > failure_baseline)) || { echo 'storage outage did not increase failed requests' >&2; exit 1; }
  # The bounded batch may cause the existing processor to exit after retry
  # exhaustion. Verify its task-owned shutdown before recovering the database.
  printf 'baseline_monitor_pid=%s\n' "$processor_pid" >> "$evidence_dir/m2-outage.txt"
  m1b_stop_runner "$processor_pid"
  cp -- "$task_dir/processor-baseline-status.json" "$evidence_dir/m2-outage-processor-stopped.json"
  processor_pid=
  printf 'processor_stopped=1\n' >> "$evidence_dir/m2-outage.txt"
  docker start "$ch" >/dev/null
  ready=0
  for _ in $(seq 1 60); do
    if admin --query 'SELECT 1' >/dev/null 2>&1; then ready=1; break; fi
    sleep 1
  done
  printf 'restarted_unix=%s\ndatabase_ready=%s\n' "$(date +%s)" "$ready" >> "$evidence_dir/m2-outage.txt"
  [[ "$ready" == 1 ]] || { echo 'bounded storage outage database did not recover' >&2; exit 1; }
  prior_attempts=$(admin --query "SELECT count() FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' AND source_offset=1")
  printf 'source_offset_1_attempts_after_outage=%s\n' "$prior_attempts" >> "$evidence_dir/m2-outage.txt"
  [[ "$prior_attempts" == 0 ]] || { echo 'outage source has durable attempt evidence; refusing replay under fixed C5 oracle' >&2; exit 1; }
  offset > "$evidence_dir/m2-outage-frontier-before-replay.json"
  python3 - "$evidence_dir/m2-outage-frontier-before-replay.json" <<'PY'
import json,sys
frontier=json.load(open(sys.argv[1]))
assert frontier['status']=='committed' and frontier['offset']==1
PY
  start_processor outage-recovery
  wait_commit 2 outage-recovery
  offset > "$evidence_dir/m2-outage-frontier-recovered.json"
  printf 'recovery_commit=2\n' >> "$evidence_dir/m2-outage.txt"
else
  post a-two a
fi
post b-one b; post a-retry a
wait_commit 4 baseline
stop_processor
post a-four a
start_processor fault after_write_before_commit
for _ in $(seq 1 100); do
  if grep -q 'after_write_before_commit triggered' "$evidence_dir/processor-fault.txt" && ! m1b_runner_alive "$processor_pid"; then break; fi
  sleep .1
done
grep -q 'after_write_before_commit triggered' "$evidence_dir/processor-fault.txt"
m1b_stop_runner "$processor_pid"; processor_pid=
[[ "$(admin --query "SELECT count() FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' AND source_offset=4")" == 1 ]]
offset > "$evidence_dir/offset-before-a.json"
end > "$evidence_dir/end-before-a.txt"
post a-late-retry a
end > "$evidence_dir/end-at-a.txt"
[[ "$(admin --query "SELECT count() FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic'")" == 5 ]]
capture a
stop_ingestor
reduce a
rebuild_a=$(cat "$evidence_dir/rebuild-a-path.txt")
snapshot_a=$(snapshot_dir a)
owner=$task_dir/owner
app publish --snapshot "$snapshot_a" --rebuild "$rebuild_a" --owner-root "$owner" --expected-predecessor 0 > "$evidence_dir/publish-a.json"
scope=$(python3 - "$snapshot_a" "$rebuild_a" <<'PY'
import pathlib,sys
sys.path.insert(0,'scripts')
from m1c_publication import validate_package,scope_id
print(scope_id(validate_package(pathlib.Path(sys.argv[1]),pathlib.Path(sys.argv[2]))['envelope']))
PY
)
app read --scope-id "$scope" --revision 1 > "$evidence_dir/read-a.json"
start_processor recovery
wait_commit 6 recovery
stop_processor
offset > "$evidence_dir/offset-at-replay.json"
end > "$evidence_dir/end-at-replay.txt"
capture replay
reduce replay
start_ingestor conflict
post a-conflict a
stop_ingestor
end > "$evidence_dir/end-before-b.txt"
start_processor conflict
wait_commit 7 conflict
stop_processor
offset > "$evidence_dir/offset-at-b.json"
end > "$evidence_dir/end-at-b.txt"
capture b
reduce b
snapshot_b=$(snapshot_dir b)
rebuild_b=$(cat "$evidence_dir/rebuild-b-path.txt")
app publish --snapshot "$snapshot_b" --rebuild "$rebuild_b" --owner-root "$owner" --expected-predecessor 1 > "$evidence_dir/publish-b.json"
app read --scope-id "$scope" --revision 1 > "$evidence_dir/read-a-after-b.json"
app read --scope-id "$scope" --revision 2 > "$evidence_dir/read-b.json"
app rollback --scope-id "$scope" --revision 1 --expected-predecessor 2 --owner-root "$owner" > "$evidence_dir/rollback.json"
app read --scope-id "$scope" --revision 3 > "$evidence_dir/read-after-rollback.json"
m1b_generation_as "$task_dir" processor "$rawobserver_bin" localhost:29096 "$topic" 7 > "$evidence_dir/broker-sources.jsonl"
end > "$evidence_dir/end-final.txt"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$dlq" > "$evidence_dir/dlq-end.txt"
admin --query 'SELECT * FROM observability.m1c_publications_v1 FORMAT JSONEachRow' > "$evidence_dir/publications.jsonl"
admin --query 'SELECT * FROM observability.m1c_rows_v1 FORMAT JSONEachRow' > "$evidence_dir/stored-rows.jsonl"
admin --query 'SELECT * FROM observability.m1c_rebuilds_v1 FORMAT JSONEachRow' > "$evidence_dir/stored-rebuilds.jsonl"
python3 scripts/m1c_c5_oracle.py "$evidence_dir" "$snapshot_a" "$(snapshot_dir replay)" "$snapshot_b" "$rebuild_a" "$(cat "$evidence_dir/rebuild-replay-path.txt")" "$rebuild_b" "$topic" "$id" > "$evidence_dir/assertions.json"
mkdir -p "$evidence_dir/sealed"
cp -a -- "$snapshot_a" "$(snapshot_dir replay)" "$snapshot_b" "$rebuild_a" "$(cat "$evidence_dir/rebuild-replay-path.txt")" "$rebuild_b" "$evidence_dir/sealed/"
if [[ "$read_hook" == c6 ]]; then
  source scripts/m1c_ci_read_hook.sh
fi
printf 'broker_capture=PASS durable_uncommitted=PASS concurrent_exclusion=PASS replay=PASS late_conflict=PASS publication=PASS rollback=PASS\n' > "$evidence_dir/outcome.txt"
