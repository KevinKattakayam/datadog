#!/usr/bin/env bash
# Core task lifecycle adapter. Reuses the bounded, authenticated M1B/M1C/C1
# service primitives while retaining core task identities and scenario bounds.
set -euo pipefail
source scripts/m2a2_c1_infra.sh

c1_task_validate() {
  [[ "${1:-}" =~ ^m2a2-core-(c2a|c2b|c3|c4)-ci\.[A-Za-z0-9]{6}$ ]] || return 2
}

core_task_create() {
  local id=${1:?core task id required} root
  c1_task_validate "$id"
  root="/tmp/$id"
  [[ ! -e "$root" && ! -L "$root" ]] || { echo 'core task root already exists' >&2; return 1; }
  install -d -m 0700 "$root"
  [[ ! -L "$root" && $(stat -c %u "$root") == "$(id -u)" ]] || return 1
  printf '%s\n' "$id" > "$root/task-id.txt"
  chmod 0600 "$root/task-id.txt"
  printf '%s\n' "$root"
}

core_start_services() {
  local id=${1:?} root=${2:?} evidence=${3:?} readiness=${4:?} topicid=${5:?}
  c1_task_validate "$id"
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  [[ -x "$readiness" && ! -L "$readiness" && -x "$topicid" && ! -L "$topicid" ]] || return 2
  C1_READINESS_BIN="$readiness" C1_READINESS_AUTH_NEGATIVE_TEST=0 \
    c1_start_services "$id" "$root"
  C1_READINESS_BIN="$readiness" C1_READINESS_AUTH_NEGATIVE_TEST=0 \
    c1_initialize_services "$id" "$root" "$evidence" "$topicid"
}

core_start_clients() {
  local id=${1:?} root=${2:?} evidence=${3:?} ingestor=${4:?} processor=${5:?} timeout=${6:?}
  local scenario=${7:-c2} apply_fault=${8:-0} hold_ms=${9:-0} hold_after=${10:-1} storage_timeout=${11:-30000}
  local policy=${12:-fixed}
  c1_task_validate "$id"
  [[ "$timeout" =~ ^[1-9][0-9]{0,2}$ && "$timeout" -le 120 ]] || return 2
  local ch_url=http://127.0.0.1:18126
  if [[ "$scenario" == c3 && "$apply_fault" == 1 ]]; then
    core_start_c3_proxy "$id" "$root" "$evidence" "$hold_ms" "$hold_after" "$storage_timeout" || return 1
    ch_url=http://127.0.0.1:18127
  elif [[ "$scenario" != c2 && "$scenario" != c2a && "$scenario" != c2b &&
          "$scenario" != c3 && "$scenario" != c4 ]]; then
    return 2
  fi
  c1_start_ingestor "$id" "$root" "$ingestor" "$evidence" >/dev/null
  c1_start_processor "$id" "$root" "$processor" "$evidence" "$ch_url" "$storage_timeout" "$policy" >/dev/null
  c1_wait_http_ready "$id" "$root" ingestor http://127.0.0.1:18080/ready "$timeout"
  c1_wait_http_ready "$id" "$root" processor http://127.0.0.1:19194/ready "$timeout"
}

core_start_c3_proxy() {
  local id=${1:?} root=${2:?} evidence=${3:?} hold_ms=${4:?} hold_after=${5:?} storage_timeout=${6:?}
  local python status binary
  c1_task_validate "$id"
  [[ "$id" == m2a2-core-c3-ci.* && "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  [[ "$hold_ms" =~ ^[1-9][0-9]{0,5}$ && "$hold_ms" -lt "$storage_timeout" &&
     "$storage_timeout" -le 300000 && "$hold_after" =~ ^[1-9][0-9]{0,3}$ ]] || return 2
  python=$(realpath "$(command -v python3)")
  binary=$(realpath scripts/m2a2_core_response_proxy.py)
  status="$root/proxy-runner-status.json"
  c1_write_launch_receipt "$id" "$root" proxy "$python" 420 1 64
  python3 - "$root/proxy-launch.json" "$binary" "$hold_ms" "$hold_after" "$storage_timeout" <<'PY'
import hashlib,json,os,pathlib,sys,tempfile
path=pathlib.Path(sys.argv[1]); script=pathlib.Path(sys.argv[2])
row=json.loads(path.read_bytes()); row.update(proxy_script=str(script),proxy_script_sha256=hashlib.sha256(script.read_bytes()).hexdigest(),
    drop_ack=True,upstream='http://127.0.0.1:18126',listen='127.0.0.1:18127',hold_ms=int(sys.argv[3]),
    hold_after_eligible_insert=int(sys.argv[4]),clickhouse_timeout_ms=int(sys.argv[5]))
fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',dir=path.parent)
with os.fdopen(fd,'w') as out: json.dump(row,out,sort_keys=True);out.write('\n');out.flush();os.fsync(out.fileno())
os.chmod(tmp,0o600);os.replace(tmp,path)
PY
  python3 scripts/run_bounded.py --timeout 420 --address-gib 1 --reserve-gib 2 --rss-mib 64 \
    --status-file "$status" -- env PYTHONUNBUFFERED=1 python3 "$binary" \
      --task-id "$id" --task-root "$root" --upstream http://127.0.0.1:18126 \
      --hold-ms "$hold_ms" --hold-after "$hold_after" \
      --request-timeout-ms "$storage_timeout" --listen-port 18127 --drop-ack \
    > "$root/proxy.log" 2>&1 &
  local proxy_pid=$!
  m1b_register_runner "$proxy_pid" "$status"
  c1_record_runner "$id" "$root" proxy "$proxy_pid" || return 1
  for _ in {1..100}; do
    if ss -ltnH 'sport = :18127' | grep -q .; then return 0; fi
    m1b_require_runner "$proxy_pid" 'C3 response proxy' || return 1
    sleep .1
  done
  echo 'C3 response proxy did not bind its task loopback port' >&2
  return 1
}

core_c4_run_outage() {
  local id=${1:?} root=${2:?} evidence=${3:?} initial=${4:?} manifest=${5:?} receipts=${6:?}
  local container topicid=${7:?} groupoffset=${8:?}
  c1_task_validate "$id"
  [[ "$id" == m2a2-core-c4-ci.* && "$root" == "/tmp/$id" && -f "$initial" && -f "$manifest" ]] || return 2
  container=$(c1_immutable_container_id "$id" ch) || return 1
  python3 scripts/m2a2_core_c4_outage.py run --task-id "$id" --container-id "$container" \
    --initial-frontier "$initial" --manifest "$manifest" --offer-receipts "$receipts" \
    --broker-records "$evidence/c4-broker-before.jsonl" --durable-sources "$evidence/c4-durable-before.jsonl" \
    --frontier-binary "$topicid" --offset-binary "$groupoffset" --task-root "$root" --evidence "$evidence"
}

core_start_sampler() {
  local id=${1:?} root=${2:?} evidence=${3:?} duration=${4:?}
  c1_task_validate "$id"
  [[ "$duration" =~ ^[1-9][0-9]{0,3}$ && "$duration" -le 1800 ]] || return 2
  c1_start_sampler "$id" "$root" "$evidence" "$duration" >/dev/null
}

core_stop_sampler() {
  local id=${1:?} root=${2:?} evidence=${3:?}
  c1_task_validate "$id"
  c1_stop_sampler "$id" "$root" "$evidence"
}

core_frontiers() {
  local id=${1:?} root=${2:?} evidence=${3:?} topicid=${4:?} groupoffset=${5:?}
  c1_task_validate "$id"
  c1_json_frontiers "$id" "$root" "$evidence" "$topicid" "$groupoffset"
}

# Narrow one-record diagnostic capture; C2 capture and drain remain unchanged.
core_diagnostic_stop_clients() {
  local id=${1:?} root=${2:?}
  c1_task_validate "$id"
  c1_stop_clients "$id" "$root"
}

core_diagnostic_capture_broker() {
  local id=${1:?} root=${2:?} evidence=${3:?} observer=${4:?} topic output
  c1_task_validate "$id"
  c1_evidence_root "$id" "$root"
  c1_validate_evidence_dir "$evidence"
  c1_validate_binary "$observer"
  topic=$(<"$root/topic.txt"); [[ "$topic" == "$id.raw" ]] || return 2
  output="$evidence/diagnostic-broker.jsonl"
  [[ ! -e "$output" && ! -L "$output" ]] || return 2
  (ulimit -f 2048; timeout --foreground --signal=TERM --kill-after=3 20s \
    bash -c 'source scripts/m1b_ci_kafka_auth.sh; source scripts/m1b_ci_generation_principal.sh; m1b_generation_as "$@"' \
      diagnostic-raw "$root" processor "$observer" localhost:29096 "$topic" 1 \
      > "$output" 2> "$evidence/diagnostic-broker.stderr.txt")
}

core_diagnostic_capture_ledger() {
  local id=${1:?} root=${2:?} evidence=${3:?} kind query output
  c1_task_validate "$id"
  c1_evidence_root "$id" "$root"
  c1_validate_evidence_dir "$evidence"
  for kind in attempts sources canonical conflicts; do
    output="$evidence/diagnostic-$kind.jsonl"
    [[ ! -e "$output" && ! -L "$output" ]] || return 2
    case "$kind" in
      attempts) query="SELECT tenant_id,logical_key,event_id,payload_hash,source_topic,source_generation,generation_known,source_partition,source_offset,payload_json,toString(attempt_row_id) AS attempt_row_id FROM observability.metric_event_attempts_v2 SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow" ;;
      sources) query="SELECT DISTINCT tenant_id,source_topic,source_generation,generation_known,source_partition,source_offset FROM observability.metric_event_attempts_v2 SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow" ;;
      canonical) query="SELECT tenant_id,logical_key FROM observability.metric_events_canonical_v2 FORMAT JSONEachRow" ;;
      conflicts) query="SELECT tenant_id,logical_key FROM observability.metric_event_conflicts_v2 FORMAT JSONEachRow" ;;
    esac
    (ulimit -f 2048; C1_CH_CLIENT_TIMEOUT=30 c1_ch_client "$id-ch" /task/m1c/admin.password --query "$query" \
      > "$output" 2> "$evidence/diagnostic-$kind.stderr.txt") || return 1
  done
}

core_c4_raw_frontier() {
  local id=${1:?} root=${2:?} topicid=${3:?} groupoffset=${4:?}
  local topic group generation offsets
  [[ "$id" == m2a2-core-c4-ci.* ]] || return 2
  c1_evidence_root "$id" "$root" || return
  c1_validate_binary "$topicid" || return
  c1_validate_binary "$groupoffset" || return
  topic="$id.raw"; group="$id.group"
  generation=$(m1b_generation_as "$root" ingestor "$topicid" localhost:29096 "$topic") || return
  offsets=$(m1b_generation_as "$root" processor "$groupoffset" localhost:29096 "$group" "$topic" 0 --with-log-end) || return
  python3 - "$id" "$root/topic-generations.json" "$generation" "$offsets" <<'PY'
import json,pathlib,re,sys
task,registry_path,generation,raw=sys.argv[1:]
topic=task+'.raw'; group=task+'.group'
registry=json.loads(pathlib.Path(registry_path).read_bytes())
if (registry.get('task_id')!=task or not re.fullmatch(r'kafka-id:[0-9a-f]{32}',generation)
        or registry.get('topics',{}).get(topic)!=generation):
    raise SystemExit('C4 frontier topic incarnation mismatch')
row=json.loads(raw)
if (set(row)!={'group','topic','partition','status','offset','log_end_next_offset'}
        or (row['group'],row['topic'],row['partition'],row['status'])!=(group,topic,0,'committed')
        or type(row['offset']) is not int or type(row['log_end_next_offset']) is not int
        or not 0<=row['offset']<=row['log_end_next_offset']):
    raise SystemExit('C4 raw frontier malformed')
print(json.dumps({'task_id':task,'frontiers':[{'topic':topic,'generation':generation,'partition':0,
                    'committed_next_offset':row['offset'],'log_end_next_offset':row['log_end_next_offset']}]}))
PY
}

core_wait_clickhouse() {
  local id=${1:?} timeout=${2:?} expected_container=${3:?} deadline
  c1_task_validate "$id"
  [[ "$timeout" =~ ^[1-9][0-9]{0,2}$ && "$timeout" -le 120 ]] || return 2
  deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    [[ "$(c1_immutable_container_id "$id" ch)" == "$expected_container" ]] || return 1
    if timeout --foreground --signal=TERM --kill-after=2 2s docker exec "$expected_container" sh -c '
        export CLICKHOUSE_PASSWORD="$(cat /task/m1c/admin.password)"
        exec clickhouse-client --user m1c --query "SELECT 1 FROM observability.metric_event_attempts_v2 LIMIT 0"
      ' >/dev/null 2>&1; then
      return 0
    fi
    sleep .2
  done
  return 1
}

core_capture_c4_trigger() {
  local id=${1:?} root=${2:?} evidence=${3:?} rawobserver=${4:?} topicid=${5:?} groupoffset=${6:?}
  local topic
  c1_task_validate "$id"
  [[ "$id" == m2a2-core-c4-ci.* && "$root" == "/tmp/$id" && -d "$root" ]] || return 2
  topic=$(<"$root/topic.txt")
  [[ "$topic" == "$id.raw" ]] || return 2
  # Establish a bounded prefix frontier first. rawobserver consumes exactly
  # this prefix; it must not wait for the full registered workload while the
  # sender is still running.
  c1_validate_evidence_dir "$evidence" || return 2
  (umask 077; set -o noclobber
    core_c4_raw_frontier "$id" "$root" "$topicid" "$groupoffset" > "$evidence/c4-frontier-before.json"
  ) || return 1
  local prefix committed generation
  read -r prefix committed generation < <(python3 - "$evidence/c4-frontier-before.json" "$topic" <<'PY'
import json,pathlib,sys
doc=json.loads(pathlib.Path(sys.argv[1]).read_bytes())
rows=[r for r in doc.get('frontiers',[]) if r.get('topic')==sys.argv[2]]
if len(rows)!=1: raise SystemExit('C4 trigger frontier missing')
r=rows[0]; end=r.get('log_end_next_offset'); commit=r.get('committed_next_offset'); gen=r.get('generation')
if type(end) is not int or type(commit) is not int or not 512 <= commit <= end <= 1024 or not isinstance(gen,str):
    raise SystemExit('C4 trigger frontier has not reached the bounded durable candidate')
print(end,commit,gen)
PY
) || return 1
  (ulimit -f 8192; timeout --foreground --signal=TERM --kill-after=2 40s \
    bash -c 'source scripts/m1b_ci_kafka_auth.sh; source scripts/m1b_ci_generation_principal.sh; m1b_generation_as "$@"' \
      c4-broker-observer "$root" processor "$rawobserver" localhost:29096 "$topic" "$prefix" \
      > "$evidence/c4-broker-before.jsonl" 2> "$evidence/c4-broker-before.stderr.txt") || return 1
  [[ $(stat -c %s "$evidence/c4-broker-before.jsonl") -le 8*1024*1024 ]] || return 1
  local query
  query="SELECT DISTINCT event_id, source_topic, source_generation, source_partition, source_offset FROM observability.metric_event_attempts_v2 WHERE tenant_id=unhex('74656e616e742d61') AND source_topic='$topic' AND source_offset < $prefix ORDER BY event_id FORMAT JSONEachRow"
  C1_CH_CLIENT_TIMEOUT=10 c1_ch_client "$id-ch" /task/m1c/admin.password --query "$query" \
    > "$evidence/c4-durable-before.jsonl" 2> "$evidence/c4-durable-before.stderr.txt" || return 1
  [[ $(stat -c %s "$evidence/c4-durable-before.jsonl") -le 2*1024*1024 ]] || return 1
  local observed
  observed=$(core_c4_raw_frontier "$id" "$root" "$topicid" "$groupoffset") || return 1
  python3 - "$observed" "$topic" "$committed" "$generation" <<'PY'
import json,sys
doc=json.loads(sys.argv[1]); rows=[r for r in doc.get('frontiers',[]) if r.get('topic')==sys.argv[2]]
if len(rows)!=1 or rows[0].get('committed_next_offset')!=int(sys.argv[3]) or rows[0].get('generation')!=sys.argv[4]:
    raise SystemExit('C4 trigger frontier changed while binding durable membership')
PY
}

core_ledger_counts() {
  local id=${1:?} root=${2:?} output=${3:?} raw query topic
  c1_task_validate "$id"
  c1_evidence_root "$id" "$root"
  topic=$(<"$root/topic.txt")
  [[ "$topic" == "$id.raw" && "$output" == "$root/core-ledger-count-current.json" ]] || return 2
  query="SELECT count(), uniqExact(tuple(source_topic,source_generation,source_partition,source_offset)) FROM observability.metric_event_attempts_v2 WHERE tenant_id=unhex('74656e616e742d61') AND source_topic='$topic' FORMAT TabSeparatedRaw"
  raw=$(c1_ch_client "$id-ch" /task/m1c/admin.password --query "$query" 2>"$root/ledger-query.stderr") || return 1
  python3 - "$id" "$raw" "$output" <<'PY'
import json,os,pathlib,sys,tempfile,time
task,raw,output=sys.argv[1:]; lines=raw.splitlines()
if len(lines)!=1: raise SystemExit('malformed core durable-ledger count')
fields=lines[0].split('\t')
if len(fields)!=2 or any(not x.isdigit() for x in fields): raise SystemExit('invalid core durable-ledger count')
physical,sources=map(int,fields)
if sources>physical or physical>10000 or sources>1024: raise SystemExit('core ledger count exceeds task bound')
path=pathlib.Path(output); body={'version':1,'task_id':task,'observed_unix_ns':time.time_ns(),'physical_attempts':physical,'distinct_sources':sources}
fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',dir=path.parent)
with os.fdopen(fd,'w') as stream: json.dump(body,stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,path)
PY
}

core_wait_drain() {
  local id=${1:?} root=${2:?} evidence=${3:?} receipts=${4:?} topicid=${5:?} groupoffset=${6:?} timeout=${7:?}
  local started deadline commit end sources physical
  c1_task_validate "$id"
  [[ "$receipts" == "$root/core-offer-receipts.json" && -f "$receipts" && ! -L "$receipts" &&
     "$timeout" =~ ^[1-9][0-9]{0,2}$ ]] || return 2
  case "$id" in
    m2a2-core-c2?-ci.*) [[ "$timeout" -eq 120 ]] || return 2 ;;
    m2a2-core-c3-ci.*) [[ "$timeout" -eq 180 ]] || return 2 ;;
    m2a2-core-c4-ci.*) [[ "$timeout" -eq 240 ]] || return 2 ;;
    *) return 2 ;;
  esac
  started=$(python3 - "$receipts" "$id" <<'PY'
import json,pathlib,sys
r=json.loads(pathlib.Path(sys.argv[1]).read_bytes())
if r.get('task_id')!=sys.argv[2] or r.get('status')!='SCHEDULE_COMPLETE' or r.get('acknowledged_offers')!=1024 or r.get('registered_count')!=1024:
    raise SystemExit('complete acknowledged 1024-source schedule required before drain')
print(r['schedule_start_monotonic']+25.6)
PY
) || return 1
  while python3 - "$started" <<'PY'
import sys,time
raise SystemExit(0 if time.monotonic()<float(sys.argv[1]) else 1)
PY
  do sleep .1; done
  deadline=$((SECONDS + timeout))
  install -m 0600 /dev/null "$evidence/core-drain-observations.jsonl"
  while (( SECONDS < deadline )); do
    core_frontiers "$id" "$root" "$evidence" "$topicid" "$groupoffset" || return 1
    core_ledger_counts "$id" "$root" "$root/core-ledger-count-current.json" || return 1
    read -r commit end sources physical < <(python3 - "$evidence/frontier-current.json" "$root/core-ledger-count-current.json" "$id" <<'PY'
import json,pathlib,sys
f=json.loads(pathlib.Path(sys.argv[1]).read_bytes()); l=json.loads(pathlib.Path(sys.argv[2]).read_bytes()); task=sys.argv[3]
rows=[r for r in f['frontiers'] if r.get('topic')==task+'.raw']
if len(rows)!=1 or l.get('task_id')!=task: raise SystemExit('task frontier or ledger count missing')
print(rows[0].get('committed_next_offset',-1),rows[0]['log_end_next_offset'],l['distinct_sources'],l['physical_attempts'])
PY
) || return 1
    printf '{"observed_unix_ns":%s,"committed_next_offset":%s,"log_end_next_offset":%s,"distinct_sources":%s,"physical_attempts":%s}\n' \
      "$(date +%s%N)" "$commit" "$end" "$sources" "$physical" >> "$evidence/core-drain-observations.jsonl"
    [[ $(stat -c %s "$evidence/core-drain-observations.jsonl") -le 1048576 ]] || return 1
    if [[ "$commit" == "$end" && "$sources" -eq 1024 && "$physical" -ge 1024 ]]; then
      python3 - "$id" "$evidence/frontier-current.json" "$root/core-ledger-count-current.json" "$evidence/drain-result.json" <<'PY'
import json,os,pathlib,sys,tempfile,time
task,front,ledger,out=sys.argv[1:]; f=json.loads(pathlib.Path(front).read_bytes()); l=json.loads(pathlib.Path(ledger).read_bytes())
raw=[r for r in f['frontiers'] if r.get('topic')==task+'.raw']
if len(raw)!=1 or raw[0].get('committed_next_offset')!=raw[0].get('log_end_next_offset') or l.get('distinct_sources')!=1024 or l.get('physical_attempts',0)<1024:
 raise SystemExit('core durable frontier is incomplete')
if any(r.get('topic') in (task+'.alerts',task+'.dlq') and r.get('log_end_next_offset')!=0 for r in f['frontiers']):
 raise SystemExit('unexpected alert/DLQ output in C2 rehearsal')
body={'version':1,'task_id':task,'drained':True,'completed_unix_ns':time.time_ns(),'final_frontiers':f['frontiers'],'ledger':l}
p=pathlib.Path(out); fd,tmp=tempfile.mkstemp(prefix='.'+p.name+'.',dir=p.parent)
with os.fdopen(fd,'w') as stream: json.dump(body,stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,p)
PY
      return
    fi
    sleep 1
  done
  echo 'core bounded drain expired before exact source/frontier reconciliation' >&2
  return 1
}

core_stop_clients() {
  local id=${1:?} root=${2:?} evidence=${3:?} topicid=${4:?} groupoffset=${5:?}
  c1_task_validate "$id"
  c1_stop_clients "$id" "$root"
  core_frontiers "$id" "$root" "$evidence" "$topicid" "$groupoffset"
  core_ledger_counts "$id" "$root" "$root/core-ledger-count-current.json"
  python3 - "$root/core-ledger-count-current.json" "$evidence/frontier-current.json" "$id" <<'PY'
import json,pathlib,sys
l=json.loads(pathlib.Path(sys.argv[1]).read_bytes());f=json.loads(pathlib.Path(sys.argv[2]).read_bytes());task=sys.argv[3]
r=[x for x in f['frontiers'] if x.get('topic')==task+'.raw']
if len(r)!=1 or r[0].get('committed_next_offset')!=r[0].get('log_end_next_offset') or l.get('distinct_sources')!=1024 or l.get('physical_attempts',0)<1024:
 raise SystemExit('post-stop frontier or ledger differs from successful drain')
PY
}

core_capture() {
  local id=${1:?} root=${2:?} evidence=${3:?} rawobserver=${4:?} topicid=${5:?} groupoffset=${6:?} reducer=${7:?} timestamp=${8:?} revision=${9:?}
  local topic generation snapshot start_ms end_ms output
  c1_task_validate "$id"
  [[ "$timestamp" =~ ^[0-9]{10}$ && "$revision" =~ ^[0-9a-f]{40}$ ]] || return 2
  topic=$(<"$root/topic.txt"); generation=$(<"$root/topic-generation.txt")
  [[ "$topic" == "$id.raw" && "$generation" =~ ^kafka-id:[0-9a-f]{32}$ ]] || return 2
  output="$evidence/broker-records.jsonl"
  [[ ! -e "$output" && ! -L "$output" ]] || return 2
  (ulimit -f 16384; timeout --foreground --signal=TERM --kill-after=3 65s \
    bash -c 'source scripts/m1b_ci_kafka_auth.sh; source scripts/m1b_ci_generation_principal.sh; m1b_generation_as "$@"' \
      core-raw "$root" processor "$rawobserver" localhost:29096 "$topic" 1024 > "$output" 2> "$evidence/broker-records.stderr.txt") || return 1
  python3 - "$output" "$topic" <<'PY'
import base64,json,pathlib,sys
p=pathlib.Path(sys.argv[1]);topic=sys.argv[2];seen=set();source=0;count=0
if p.stat().st_size>16*1024*1024: raise SystemExit('core raw broker evidence cap exceeded')
for line in p.read_bytes().splitlines():
 r=json.loads(line)
 if set(r)!={'topic','partition','offset','payload_base64','headers_base64'} or r['topic']!=topic or r['partition']!=0 or type(r['offset']) is not int: raise SystemExit('invalid actual broker coordinate')
 key=(r['topic'],r['partition'],r['offset'])
 if key in seen: raise SystemExit('duplicate broker coordinate')
 seen.add(key); payload=base64.b64decode(r['payload_base64'],validate=True); source+=len(payload);count+=1
if count!=1024 or source>8*1024*1024: raise SystemExit('core broker membership or payload cap mismatch')
PY
  core_frontiers "$id" "$root" "$evidence" "$topicid" "$groupoffset" || return 1
  c1_bind_raw_records_to_frontier "$id" "$evidence" || return 1
  c1_export_snapshot "$id" "$root" "$evidence" "$topicid" "$groupoffset" "$((timestamp * 1000))" "$(((timestamp + 26) * 1000))" "$revision" >/dev/null || return 1
  snapshot=$(find "$evidence/snapshots" -mindepth 1 -maxdepth 1 -type d -name 'snapshot-*' -print -quit)
  [[ -n "$snapshot" && ! -L "$snapshot" ]] || return 1
  c1_run_reducer "$id" "$snapshot" "$reducer" "$evidence" "$revision" || return 1
  python3 - "$evidence/frontier-current.json" "$id" "$evidence/dlq-observation.json" <<'PY'
import json,os,pathlib,sys,tempfile
front,task,out=sys.argv[1:]; r=json.loads(pathlib.Path(front).read_bytes()); rows=[x for x in r['frontiers'] if x.get('topic')==task+'.dlq']
if len(rows)!=1: raise SystemExit('missing actual DLQ frontier')
body={'task_id':task,'topic':rows[0]['topic'],'generation':rows[0]['generation'],'offset':rows[0]['log_end_next_offset']}
p=pathlib.Path(out);fd,tmp=tempfile.mkstemp(prefix='.'+p.name+'.',dir=p.parent)
with os.fdopen(fd,'w') as s: json.dump(body,s,sort_keys=True);s.write('\n');s.flush();os.fsync(s.fileno())
os.chmod(tmp,0o600);os.replace(tmp,p)
PY
  printf '%s\n' "$snapshot"
}

core_cleanup() {
  local id=${1:?} evidence=${2:?} capture_rc=0 cleanup_rc=0 verify_rc=0
  c1_task_validate "$id" || return
  if [[ ! -e "/tmp/$id" && ! -L "/tmp/$id" && -f "$evidence/core-resource-cleanup.json" ]]; then
    # Recheck Docker state without rewriting the original cleanup receipt.
    python3 scripts/m2a2_core_cleanup_evidence.py verify "$id" "$evidence" --cleanup-exit-code 0
    return
  fi
  python3 scripts/m2a2_core_cleanup_evidence.py capture "$id" "$evidence" \
    > "$evidence/core-resource-cleanup-capture.txt" 2>&1 || capture_rc=$?
  c1_cleanup "$id" "$evidence" || cleanup_rc=$?
  python3 scripts/m2a2_core_cleanup_evidence.py verify "$id" "$evidence" \
    --cleanup-exit-code "$cleanup_rc" > "$evidence/core-resource-cleanup-verify.txt" 2>&1 || verify_rc=$?
  if ((capture_rc != 0 || cleanup_rc != 0 || verify_rc != 0)); then
    echo "core cleanup incomplete: capture=$capture_rc base=$cleanup_rc verification=$verify_rc" >&2
    return 1
  fi
}
