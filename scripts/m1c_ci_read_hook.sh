#!/usr/bin/env bash
# Sourced only after the accepted C5 A/replay/B oracle and rollback. Reuses its
# bounded task broker, ClickHouse volume, process registry and exact packages.
[[ "$read_hook" == c6 && -n "$task_dir" && -n "$evidence_dir" ]] || return 2
c6="$evidence_dir/c6"
mkdir -p "$c6"
python3 - "$task_dir" <<'PY'
from pathlib import Path
import hashlib,json,secrets,sys
task=Path(sys.argv[1]); entries=[]
for suffix,tenant,principal in (('alpha','tenant-a','tenant_tenanta_ro'),('beta','tenant-b','tenant_tenantb_ro')):
    token=secrets.token_urlsafe(32); sql_secret=secrets.token_urlsafe(24)
    (task/(suffix+'.password')).write_text(sql_secret+'\n')
    (task/('read-'+suffix+'.password')).write_text(token+'\n')
    (task/('read-'+suffix+'.header')).write_text('Authorization: Bearer '+token+'\n')
    entries.append({'principal':principal,'tenant_id':tenant,
                    'token_sha256':hashlib.sha256(token.encode()).hexdigest(),
                    'password_path':'/task/m1c/'+suffix+'.password'})
(task/'read-auth.json').write_text(json.dumps({'version':1,'principals':entries},sort_keys=True)+'\n')
PY
python3 scripts/m1c_ci_tenant_readers.py "$task_dir/alpha.password" "$task_dir/beta.password" -- \
  bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password > "$c6/tenant-roles.txt"
if M1C_AUTHORITATIVE_READ_ENABLED=false python3 scripts/m1c_read_service.py --container "$ch" \
  --auth-file "$task_dir/read-auth.json" > "$c6/default-disabled.txt" 2>&1; then
  echo 'authoritative reader unexpectedly enabled by default' >&2; return 1
fi
grep -Fq M1C_READ_DISABLED "$c6/default-disabled.txt"
M1C_AUTHORITATIVE_READ_ENABLED=true python3 scripts/run_bounded.py --timeout 600 --address-gib 2 --reserve-gib 2 --rss-mib 128 \
  --status-file "$task_dir/read-service-status.json" -- python3 scripts/m1c_read_service.py \
  --container "$ch" --auth-file "$task_dir/read-auth.json" --task-dir "$task_dir" \
  --topicid "$topicid_bin" --groupoffset "$groupoffset_bin" --topic "$topic" --group "$group" \
  --port 18081 > "$c6/read-service.txt" 2>&1 &
read_pid=$!
m1b_register_runner "$read_pid" "$task_dir/read-service-status.json"
m1b_wait_runner_port "$read_pid" 18081 'M1C read service'
curl -fsS --max-time 2 http://127.0.0.1:18081/health > "$c6/health.json"

make_request() {
  local label=$1 mode=$2 revision=$3 metric=${4:-m1c.c5.scalar}
  python3 - "$task_dir/window.json" "$task_dir/request-$label.json" "$mode" "$revision" "$metric" <<'PY'
import json,sys
window=json.load(open(sys.argv[1])); revision=None if sys.argv[4]=='null' else int(sys.argv[4])
body={'mode':sys.argv[3],'revision':revision,'start_ms':window['start_ms'],
      'end_ms':window['end_ms'],'window_kind':'hour','metric':sys.argv[5],
      'unit':None,'host':None,'dimension_tags':[],'tag_values':{}}
open(sys.argv[2],'w').write(json.dumps(body,separators=(',',':'))+'\n')
PY
}
probe() {
  local label=$1 identity=$2 expected_status=$3 expected_error=${4:-} status
  local headers=()
  if [[ "$identity" == alpha || "$identity" == beta || "$identity" == invalid ]]; then
    headers=(-H @"$task_dir/read-$identity.header")
  fi
  cp -- "$task_dir/request-$label.json" "$c6/request-$label.json"
  status=$(curl -sS --max-time 40 -o "$c6/response-$label.json" -w '%{http_code}' \
    "${headers[@]}" -H 'Content-Type: application/json' \
    --data-binary @"$task_dir/request-$label.json" http://127.0.0.1:18081/v1/rollups/query)
  [[ "$status" == "$expected_status" ]] || { echo "read $label returned HTTP $status, expected $expected_status" >&2; return 1; }
  if [[ -n "$expected_error" ]]; then
    python3 - "$c6/response-$label.json" "$expected_error" <<'PY'
import json,sys
assert json.load(open(sys.argv[1]))=={'error':{'code':sys.argv[2]}}
PY
  fi
  printf '%s %s %s\n' "$label" "$status" "${expected_error:-PASS}" >> "$c6/http-outcomes.txt"
}
negative_sql() {
  local label=$1 principal=$2 password=$3 sql=$4
  if bash scripts/m1c_ch_client.sh "$ch" "$principal" "/task/m1c/$password.password" --query "$sql" > "$c6/sql-$label.txt" 2>&1; then
    echo "tenant SQL $label unexpectedly succeeded" >&2; return 1
  fi
  grep -Eiq 'Not enough privileges|ACCESS_DENIED|Code: 497' "$c6/sql-$label.txt" || {
    echo "tenant SQL $label failed without authorization evidence" >&2; return 1;
  }
}

make_request missing latest_as_of null
probe missing none 401 UNAUTHORIZED
printf 'Authorization: Bearer %s\n' "$(cat "$task_dir/read-alpha.password")-wrong" > "$task_dir/read-invalid.header"
make_request invalid latest_as_of null
probe invalid invalid 401 UNAUTHORIZED
make_request a-historical historical 1
probe a-historical alpha 200
make_request b-historical historical 1
probe b-historical beta 200
make_request a-newer historical 2
probe a-newer alpha 200
make_request a-latest latest_as_of null
probe a-latest alpha 200
make_request a-empty latest_as_of null missing.metric
probe a-empty alpha 200
make_request rollback-stale current null
probe rollback-stale alpha 409 STALE_REVISION
make_request bad-revision historical 999
probe bad-revision beta 404 NOT_FOUND
make_request tenant-override latest_as_of null
python3 - "$task_dir/request-tenant-override.json" <<'PY'
import json,sys
p=sys.argv[1]; data=json.load(open(p));data['tenant_id']='tenant-b';open(p,'w').write(json.dumps(data)+'\n')
PY
probe tenant-override alpha 400 INVALID_REQUEST
make_request other-window latest_as_of null
python3 - "$task_dir/request-other-window.json" <<'PY'
import json,sys
p=sys.argv[1]; data=json.load(open(p));data['start_ms']+=3600000;data['end_ms']+=3600000;open(p,'w').write(json.dumps(data)+'\n')
PY
probe other-window alpha 404 NOT_FOUND
make_request unsupported-dim latest_as_of null
python3 - "$task_dir/request-unsupported-dim.json" <<'PY'
import json,sys
p=sys.argv[1]; data=json.load(open(p));data['dimension_tags']=['unknown'];open(p,'w').write(json.dumps(data)+'\n')
PY
probe unsupported-dim alpha 404 NOT_FOUND
make_request bad-window latest_as_of null
python3 - "$task_dir/request-bad-window.json" <<'PY'
import json,sys
p=sys.argv[1]; data=json.load(open(p));data['start_ms']=data['end_ms'];open(p,'w').write(json.dumps(data)+'\n')
PY
probe bad-window beta 400 INVALID_REQUEST
make_request oversized latest_as_of null
python3 - "$task_dir/request-oversized.json" <<'PY'
from pathlib import Path
import sys
path=Path(sys.argv[1]); path.write_bytes(path.read_bytes()+b' '*5000)
PY
probe oversized alpha 400 INVALID_REQUEST
for tenant in alpha beta; do
  principal=tenant_tenanta_ro; [[ "$tenant" == beta ]] && principal=tenant_tenantb_ro
  for table in m1c_rows_v1 m1c_rebuilds_v1 m1c_publications_v1 metric_event_attempts_v2; do
    negative_sql "$tenant-$table" "$principal" "$tenant" "SELECT count() FROM observability.$table"
  done
  negative_sql "$tenant-publication-insert" "$principal" "$tenant" "INSERT INTO observability.m1c_publications_v1 (scope_id,revision,predecessor,rebuild_id,publication_id,kind,actor,record_json) VALUES ('forged',1,0,'forged','forged','publish','forged','{}')"
done
admin --query "SELECT count() FROM observability.metrics WHERE name='m1c.c5.scalar'" > "$c6/legacy-metrics-count.txt"
[[ "$(cat "$c6/legacy-metrics-count.txt")" -ge 7 ]]

# Revise the stale rollback target with the already validated B package.
app publish --snapshot "$snapshot_b" --rebuild "$rebuild_b" --owner-root "$owner" --expected-predecessor 3 > "$c6/publish-revision-4.json"
make_request current-b current null
probe current-b alpha 200
make_request current-b-tenant-b current null
probe current-b-tenant-b beta 200
start_processor c6-active
make_request active-writer current null
probe active-writer alpha 503 CURRENT_UNAVAILABLE
stop_processor

# Authorized broker arrival while the processor is stopped must stale rev 4.
python3 - "$task_dir" <<'PY'
import json,sys
from pathlib import Path
task=Path(sys.argv[1]); payload=json.loads((task/'a-four.json').read_text())
payload['event_id']='event:c6-new';payload['value']=5
(task/'c6-new.json').write_text(json.dumps(payload,separators=(',',':'))+'\n')
PY
start_ingestor c6-backlog
post c6-new a
end > "$c6/end-with-backlog.txt"
make_request broker-backlog current null
probe broker-backlog alpha 409 STALE_REVISION
stop_ingestor
start_processor c6-durable
wait_commit 8 c6-durable
stop_processor
make_request durable-new current null
probe durable-new alpha 409 STALE_REVISION
capture c6-fresh
reduce c6-fresh
snapshot_c=$(snapshot_dir c6-fresh)
rebuild_c=$(cat "$evidence_dir/rebuild-c6-fresh-path.txt")
app stage --snapshot "$snapshot_c" --rebuild "$rebuild_c" --owner-root "$owner" > "$c6/staged-unpublished.json"
make_request unpublished latest_as_of null
probe unpublished alpha 200
make_request unpublished-current current null
probe unpublished-current alpha 409 STALE_REVISION
app publish --snapshot "$snapshot_c" --rebuild "$rebuild_c" --owner-root "$owner" --expected-predecessor 4 > "$c6/publish-revision-5.json"
make_request current-c current null
probe current-c alpha 200

# Fixture-only physical retry at an older source coordinate; preserve every
# trusted semantic field and allow ClickHouse to create a new physical UUID.
columns='tenant_id,logical_key,identity_kind,event_id,semantic_fingerprint,payload_hash,schema_version,source_topic,source_generation,generation_known,source_partition,source_offset,event_ts_ms,ingestion_ts_ms,name,value,unit,host,tags,payload_json'
admin --query "INSERT INTO observability.metric_event_attempts_v2 ($columns) SELECT $columns FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' AND source_offset=0 LIMIT 1"
make_request old-coordinate-retry current null
probe old-coordinate-retry beta 409 STALE_REVISION
capture c6-retry
reduce c6-retry
snapshot_d=$(snapshot_dir c6-retry)
rebuild_d=$(cat "$evidence_dir/rebuild-c6-retry-path.txt")
cmp "$rebuild_c/rows.json" "$rebuild_d/rows.json"
app publish --snapshot "$snapshot_d" --rebuild "$rebuild_d" --owner-root "$owner" --expected-predecessor 5 > "$c6/publish-revision-6.json"
make_request current-d current null
probe current-d alpha 200
app rollback --scope-id "$scope" --revision 2 --expected-predecessor 6 --owner-root "$owner" > "$c6/rollback-revision-7.json"
make_request stale-rollback current null
probe stale-rollback alpha 409 STALE_REVISION
make_request rollback-as-of latest_as_of null
probe rollback-as-of alpha 200
app publish --snapshot "$snapshot_d" --rebuild "$rebuild_d" --owner-root "$owner" --expected-predecessor 7 > "$c6/publish-revision-8.json"
make_request current-after-republish current null
probe current-after-republish alpha 200

# A genuine outside-window late conflict makes the published D revision stale.
python3 - "$task_dir" <<'PY'
import json,sys
from pathlib import Path
task=Path(sys.argv[1]); payload=json.loads((task/'a-four.json').read_text())
payload['value']=50;payload['timestamp']-=7200
(task/'c6-conflict.json').write_text(json.dumps(payload,separators=(',',':'))+'\n')
PY
start_ingestor c6-conflict
post c6-conflict a
stop_ingestor
start_processor c6-conflict
wait_commit 9 c6-conflict
stop_processor
[[ "$(admin --query "SELECT variant_count FROM observability.metric_event_conflicts_v2 WHERE tenant_id='tenant-a' AND logical_key='client:event:a-four'")" == 2 ]]
make_request late-conflict current null
probe late-conflict alpha 409 STALE_REVISION
m1b_generation_as "$task_dir" processor "$rawobserver_bin" localhost:29096 "$topic" 9 > "$c6/broker-sources.jsonl"
end > "$c6/end-before-topic-recreation.txt"
admin --query "SELECT source_offset,source_generation,tenant_id,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' AND source_offset IN (7,8) FORMAT JSONEachRow" > "$c6/ledger-new.jsonl"

# A task-owned paused broker makes exact frontier observation unavailable.
docker pause "$kafka" >/dev/null
make_request failed-frontier current null
if ! probe failed-frontier beta 503 CURRENT_UNAVAILABLE; then
  docker unpause "$kafka" >/dev/null || true
  return 1
fi
docker unpause "$kafka" >/dev/null
make_request after-frontier-recovery current null
probe after-frontier-recovery alpha 409 STALE_REVISION

# No application is running when the administrator performs controlled topic
# recreation; old durable generations must not be relabeled with the new UUID.
printf '%s\n' "$id" > "$c6/topic-id-before.txt"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --delete --topic "$topic" > "$c6/topic-delete.txt"
for _ in $(seq 1 100); do
  if ! m1b_generation_as "$task_dir" ingestor "$topicid_bin" localhost:29096 "$topic" >/dev/null 2>&1; then break; fi
  sleep .2
done
for _ in $(seq 1 100); do
  if docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --create --topic "$topic" --partitions 1 --replication-factor 1 > "$c6/topic-recreate.txt" 2>&1; then break; fi
  sleep .2
done
new_id=$(m1b_generation_as "$task_dir" ingestor "$topicid_bin" localhost:29096 "$topic")
[[ "$new_id" =~ ^kafka-id:[0-9a-f]{32}$ && "$new_id" != "$id" ]]
printf '%s\n' "$new_id" > "$c6/topic-id-after.txt"
make_request generation-changed current null
probe generation-changed alpha 503 CURRENT_UNAVAILABLE

# A contradictory physical C4 row must also fail the tenant-facing path.
rid=${rebuild_d##*/rebuild-}
[[ "$rid" =~ ^[0-9a-f]{64}$ ]]
admin --query "INSERT INTO observability.m1c_rows_v1 (rebuild_id,ordinal,tenant_id,row_json,row_sha256) VALUES ('$rid',0,'tenant-a','{}','bad')"
make_request corrupt-published latest_as_of null
probe corrupt-published alpha 500 INTEGRITY_FAILURE
admin --query 'SELECT * FROM observability.m1c_publications_v1 FORMAT JSONEachRow' > "$c6/publications.jsonl"
mkdir -p "$c6/sealed"
cp -a -- "$snapshot_c" "$snapshot_d" "$rebuild_c" "$rebuild_d" "$c6/sealed/"
python3 scripts/m1c_ci_read_oracle.py "$c6" "$rebuild_a" "$rebuild_b" "$rebuild_c" "$rebuild_d" > "$c6/assertions.json"
printf 'authentication=PASS tenant_scope=PASS historical=PASS current=PASS backlog=denied durable=denied retry=denied late_conflict=denied generation=denied rollback=denied cleanup=pending\n' > "$c6/outcome.txt"
