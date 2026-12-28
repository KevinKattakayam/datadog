#!/usr/bin/env bash
# Narrow reusable task infrastructure primitives for C1 calibration.
# Scenario inputs, workload timing, oracle and acceptance remain external.
set -euo pipefail
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_generation_principal.sh
source scripts/m1b_ci_processes.sh

c1_task_validate() {
  local id=${1:?task id required}
  [[ "$id" =~ ^m2a2-c1-(steady|burst)-ci\.[A-Za-z0-9]{6}$ ]] || return 2
}

c1_task_create() {
  local id=${1:?task id required}
  local root="/tmp/$id"
  c1_task_validate "$id" || return
  [[ ! -e "$root" && ! -L "$root" ]] || { echo 'C1 task path already exists' >&2; return 1; }
  install -d -m 0700 "$root"
  [[ ! -L "$root" && $(stat -c %u "$root") == "$(id -u)" ]] || return 1
  printf '%s\n' "$id" > "$root/task-id.txt"
  chmod 0600 "$root/task-id.txt"
  printf '%s\n' "$root"
}

c1_validate_binary() {
  local binary=${1:?prebuilt binary path required}
  [[ "$binary" == /* && -f "$binary" && -x "$binary" && ! -L "$binary" ]] || {
    echo 'C1 binary must be an absolute executable regular file, not a symlink' >&2
    return 2
  }
}

c1_write_launch_receipt() {
  local id=${1:?task id required} root=${2:?task root required} role=${3:?role required}
  local binary=${4:?binary path required} timeout=${5:?timeout required} address=${6:?address cap required} rss=${7:?RSS cap required}
  c1_task_validate "$id"
  [[ "$role" == ingestor || "$role" == processor || "$role" == sampler || "$role" == startup || "$role" == proxy ]] || return 2
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  python3 - "$root/$role-launch.json" "$id" "$role" "$binary" "$timeout" "$address" "$rss" <<'PY'
import hashlib, json, os, pathlib, sys, tempfile
path=pathlib.Path(sys.argv[1])
binary=pathlib.Path(sys.argv[4])
if binary.is_symlink() or not binary.is_file() or not os.access(binary,os.X_OK):
    raise SystemExit('C1 launch binary changed or is unsafe')
with binary.open('rb') as source:
    binary_sha256=hashlib.file_digest(source,'sha256').hexdigest()
row={'task_id':sys.argv[2], 'role':sys.argv[3], 'binary':str(binary),
     'binary_sha256':binary_sha256,
     'timeout_seconds':int(sys.argv[5]), 'address_space_gib':float(sys.argv[6]),
     'process_group_rss_ceiling_mib':int(sys.argv[7]), 'reserve_gib':2}
fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.', dir=path.parent)
try:
    with os.fdopen(fd,'w') as out:
        json.dump(row,out,sort_keys=True); out.write('\n'); out.flush(); os.fsync(out.fileno())
    os.chmod(tmp,0o600); os.replace(tmp,path)
finally:
    pathlib.Path(tmp).unlink(missing_ok=True)
PY
}

c1_prepare_ingestor_auth() {
  local id=${1:?task id required} root=${2:?task root required}
  c1_task_validate "$id"
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" &&
     $(stat -c %u "$root") == "$(id -u)" ]] || return 2
  umask 077
  python3 - "$root" <<'PY'
from pathlib import Path
import hashlib, secrets, sys
root = Path(sys.argv[1])
token = secrets.token_urlsafe(32)
(root / 'api-keys').write_text(hashlib.sha256(token.encode()).hexdigest() + ':tenant-a\n')
(root / 'api.header').write_text('Authorization: Bearer ' + token + '\n')
(root / 'api-keys').chmod(0o600)
(root / 'api.header').chmod(0o600)
PY
}

# ClickHouse bootstrap credentials are distinct from Kafka principals. Keep
# them task-local, private, and compatible with the accepted C5 role contract.
c1_prepare_clickhouse() {
  local id=${1:?task id required} root=${2:?task root required}
  c1_task_validate "$id"
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" && $(stat -c %u "$root") == "$(id -u)" ]] || return 2
  umask 077
  python3 - "$root" <<'PY'
from pathlib import Path
import hashlib, secrets, sys
root = Path(sys.argv[1])
admin = secrets.token_urlsafe(24)
processor = secrets.token_urlsafe(24)
(root / 'admin.password').write_text(admin + '\n')
(root / 'processor-ch.password').write_text(processor + '\n')
(root / 'ch.env').write_text('CLICKHOUSE_USER=m1c\nCLICKHOUSE_PASSWORD=' + admin +
                             '\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\n')
digest = hashlib.sha256(processor.encode()).hexdigest()
(root / 'processor-role.sql').write_text(
    "CREATE USER IF NOT EXISTS m1c_processor IDENTIFIED WITH sha256_hash BY '" + digest + "';\n" +
    'GRANT SELECT, INSERT ON observability.metrics TO m1c_processor;\n' +
    'GRANT INSERT ON observability.alerts TO m1c_processor;\n' +
    'GRANT INSERT ON observability.metric_event_attempts_v2 TO m1c_processor;\n')
for name in ('admin.password', 'processor-ch.password', 'ch.env', 'processor-role.sql'):
    (root / name).chmod(0o600)
PY
  [[ -f "$root/admin.password" && ! -L "$root/admin.password" &&
     -f "$root/processor-ch.password" && ! -L "$root/processor-ch.password" &&
     -f "$root/ch.env" && ! -L "$root/ch.env" &&
     -f "$root/processor-role.sql" && ! -L "$root/processor-role.sql" ]] || return 1
}

c1_ch_client() {
  local container=${1:?container required} password_path=${2:?password path required}
  local command_timeout=${C1_CH_CLIENT_TIMEOUT:-180}
  shift 2
  [[ "$container" =~ ^m2a2-(c1-(steady|burst)|core-(c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}-ch$ &&
     "$password_path" == /task/m1c/admin.password ]] || return 2
  [[ "$command_timeout" =~ ^[1-9][0-9]{0,2}$ && "$command_timeout" -le 300 ]] || return 2
  timeout --foreground --signal=TERM --kill-after=2 "${command_timeout}s" docker exec -i "$container" sh -c '
    export CLICKHOUSE_PASSWORD="$(cat "$1")"
    shift
    exec clickhouse-client --user m1c "$@"
  ' sh "$password_path" "$@"
}

c1_immutable_container_id() {
  local id=${1:?task id required} suffix=${2:?container suffix required} output
  c1_task_validate "$id"
  [[ "$suffix" == kafka || "$suffix" == ch ]] || return 2
  output=$(docker inspect --type container --format '{{json .}}' "$id-$suffix") || return 1
  python3 - "$id" "$suffix" "$output" <<'PY'
import json,re,sys
task,suffix,raw=sys.argv[1:]
try: row=json.loads(raw)
except ValueError: raise SystemExit('malformed task container inspection')
if (row.get('Name')!='/'+task+'-'+suffix or
    (row.get('Config',{}).get('Labels') or {}).get('m1c.task')!=task or
    not re.fullmatch(r'[0-9a-f]{64}',str(row.get('Id','')))):
 raise SystemExit('task container identity mismatch')
print(row['Id'])
PY
}

c1_start_startup_diagnostic() {
  local id=${1:?task id required} root=${2:?task root required} pid status start
  c1_task_validate "$id" || return
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" &&
     $(stat -c %u "$root") == "$(id -u)" &&
     -f "$root/task-id.txt" && $(<"$root/task-id.txt") == "$id" &&
     ! -e "$root/startup-intent" && ! -L "$root/startup-intent" ]] || return 2
  local name
  for name in startup-process-registered.tsv startup-launch.json startup-identity.json \
      startup-runner-status.json kafka-startup-samples.jsonl kafka-startup-status.json \
      startup-stop startup.log; do
    [[ ! -e "$root/$name" && ! -L "$root/$name" ]] || return 2
  done
  # This durable intent makes an interrupted or partially registered launch fail closed.
  install -m 0600 /dev/null "$root/startup-intent"
  status="$root/startup-runner-status.json"
  c1_write_launch_receipt "$id" "$root" startup "$(realpath "$(command -v python3)")" 130 1 64
  python3 scripts/run_bounded.py --timeout 130 --address-gib 1 --reserve-gib 2 --rss-mib 64 \
    --status-file "$status" -- python3 scripts/m2_resource_sample.py \
      --container-startup --task-id "$id" --container-name "$id-kafka" \
      --output "$root/kafka-startup-samples.jsonl" --stop-file "$root/startup-stop" \
      --status-file "$root/kafka-startup-status.json" --interval-seconds .2 --max-seconds 120 \
    > "$root/startup.log" 2>&1 &
  pid=$!
  # Separate registration preserves the three workload process roles required by C1 measurement.
  start=$(m1b_runner_starttime "$pid") || start=exited
  M1B_RUNNER_START[$pid]=$start
  M1B_RUNNER_STATUS[$pid]=$status
  M1B_RUNNERS+=("$pid")
  M1B_PROCESS_EVIDENCE_DIR=$root
  printf '%s\t%s\n' "$pid" "$status" > "$root/startup-process-registered.tsv"
  chmod 0600 "$root/startup-process-registered.tsv"
  if ! c1_record_runner "$id" "$root" startup "$pid"; then
    m1b_stop_runner "$pid" || true
    return 1
  fi
  # Require the first observation (including an explicit unavailable state)
  # before the broker container can be created.
  m1b_wait_runner_file "$pid" "$root/kafka-startup-samples.jsonl" \
    'C1 Kafka startup diagnostic' "$root/startup.log" || return 1
}

c1_stop_startup_diagnostic() {
  local id=${1:?task id required} root=${2:?task root required} rc=0 pid
  c1_task_validate "$id" || return
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" &&
     -f "$root/startup-intent" && ! -L "$root/startup-intent" ]] || return 2
  touch "$root/startup-stop"
  c1_load_runner "$id" "$root" startup || rc=$?
  if [[ "$rc" -eq 0 ]]; then
    pid=$C1_LOADED_PID
    for _ in {1..30}; do
      m1b_runner_alive "$pid" || break
      sleep .1
    done
    m1b_stop_runner "$pid" || return 1
  elif [[ "$rc" -ne 2 ]]; then
    return 1
  fi
  python3 - "$root/kafka-startup-status.json" "$id" <<'PY'
import json, pathlib, sys
try:
    row=json.loads(pathlib.Path(sys.argv[1]).read_text())
    assert row['task_id']==sys.argv[2] and row['container_name']==sys.argv[2]+'-kafka'
    assert row['reason'] in ('stop_file','container_exited')
    assert type(row['samples']) is int and row['samples'] > 0
except (OSError, ValueError, KeyError, AssertionError, TypeError):
    raise SystemExit('C1 Kafka startup diagnostic has no verified termination receipt')
PY
  python3 scripts/m2a2_c1_process_cleanup.py "$root" "$root" "$id" --startup >/dev/null || {
    echo 'C1 Kafka startup process termination was not independently verified' >&2
    return 1
  }
}

c1_retain_startup_diagnostic() {
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence dir required}
  c1_task_validate "$id" || return
  python3 - "$root" "$evidence" <<'PY'
from pathlib import Path
import sys
root,evidence=map(Path,sys.argv[1:])
for name in ('startup-intent','startup-process-registered.tsv','startup-launch.json',
             'startup-identity.json','startup-runner-status.json',
             'kafka-startup-samples.jsonl','kafka-startup-status.json',
             'readiness-auth-negative.json'):
    source,target=root/name,evidence/name
    if not source.exists() and not source.is_symlink():
        continue
    if (source.is_symlink() or not source.is_file() or source.stat().st_size>1_000_000
            or target.is_symlink()):
        raise SystemExit('unsafe or oversized C1 Kafka startup evidence: '+name)
    target.write_bytes(source.read_bytes())
    target.chmod(0o600)
PY
  python3 - "$root" "$evidence" "$id" <<'PY'
import json, pathlib, re, subprocess, sys
import selectors, time
root,evidence,task=map(pathlib.Path,sys.argv[1:]); task=str(task)
target=evidence/'kafka-startup-logs.txt'; status=evidence/'kafka-startup-log-capture.json'
try:
    sampler=json.loads((root/'kafka-startup-status.json').read_text())
    cid=sampler.get('container_id')
    if not isinstance(cid,str) or not re.fullmatch(r'[0-9a-f]{64}',cid):
        located=subprocess.run(['docker','inspect','--type','container',task+'-kafka'],capture_output=True,text=True,timeout=5)
        if located.returncode: raise RuntimeError('task_container_lookup_failed')
        located_rows=json.loads(located.stdout)
        if len(located_rows)!=1: raise ValueError('task_container_lookup_cardinality')
        candidate=located_rows[0]
        if candidate.get('Name')!='/'+task+'-kafka' or (candidate.get('Config',{}).get('Labels') or {}).get('m1c.task')!=task:
            raise ValueError('task_container_lookup_identity_mismatch')
        cid=candidate.get('Id')
    if not isinstance(cid,str) or not re.fullmatch(r'[0-9a-f]{64}',cid): raise ValueError('missing_immutable_container_id')
    inspected=subprocess.run(['docker','inspect','--type','container',cid],capture_output=True,text=True,timeout=5)
    if inspected.returncode: raise RuntimeError('immutable_container_inspect_failed')
    rows=json.loads(inspected.stdout)
    if len(rows)!=1 or rows[0].get('Id')!=cid or rows[0].get('Name')!='/'+task+'-kafka' or (rows[0].get('Config',{}).get('Labels') or {}).get('m1c.task')!=task:
        raise ValueError('immutable_container_identity_mismatch')
    proc=subprocess.Popen(['docker','logs','--tail','200',cid],stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    data=bytearray(); selector=selectors.DefaultSelector(); selector.register(proc.stdout,selectors.EVENT_READ)
    deadline=time.monotonic()+8; capture_rc=124
    try:
        while time.monotonic()<deadline:
            if not selector.select(min(.2,max(0,deadline-time.monotonic()))):
                if proc.poll() is not None: capture_rc=proc.returncode; break
                continue
            chunk=proc.stdout.read1(min(65536,1_000_001-len(data)))
            if not chunk: capture_rc=proc.wait(timeout=1); break
            data.extend(chunk)
            if len(data)>1_000_000: capture_rc=124; break
    finally:
        selector.close()
    if proc.poll() is None: proc.kill()
    try: proc.wait(timeout=2)
    except subprocess.TimeoutExpired: capture_rc=124
    if len(data)>1_000_000: data=data[-1_000_000:]
    secrets=[]
    credential_files=sorted((root/'creds').glob('*.password'))
    if len(credential_files)>16: raise ValueError('credential_redaction_file_limit_exceeded')
    for path in credential_files:
        if path.is_symlink() or not path.is_file() or path.stat().st_size>4096: continue
        value=path.read_text().strip()
        if value: secrets.append(value.encode())
    for secret in secrets: data=data.replace(secret,b'[REDACTED]')
    data=re.sub(rb"""(?i)(password\s*[=:]\s*)("[^"]*"|'[^']*'|[^\s;]+)""",rb'\1[REDACTED]',data)
    if len(data)>1_000_000: raise ValueError('startup_log_cap_exceeded')
    target.write_bytes(data); target.chmod(0o600)
    status.write_text(json.dumps({'version':1,'task_id':task,'container_id':cid,'status':'captured' if capture_rc==0 else 'docker_logs_failed','exit_code':capture_rc,'retained_bytes':len(data)},sort_keys=True)+'\n'); status.chmod(0o600)
except Exception as exc:
    status.write_text(json.dumps({'version':1,'task_id':task,'status':'capture_failed','reason':str(exc)[:120]},sort_keys=True)+'\n'); status.chmod(0o600)
PY
}

c1_start_services() {
  local id=${1:?task id required} root=${2:?task root required}
  local network="$id-net" ch="$id-ch" kafka="$id-kafka"
  c1_task_validate "$id" || return
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  m1b_auth_prepare "$root"
  c1_prepare_clickhouse "$id" "$root"
  docker network create --label "m1c.task=$id" "$network" >/dev/null
  docker volume create --label "m1c.task=$id" "$id-ch-data" >/dev/null
  docker run -d --label "m1c.task=$id" --name "$ch" --network "$network" \
    --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 \
    -p 127.0.0.1:18126:8123 \
    --mount "type=volume,src=$id-ch-data,dst=/var/lib/clickhouse" \
    --mount "type=bind,src=$root,dst=/task/m1c,readonly" \
    --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1c.xml,readonly" \
    --env-file "$root/ch.env" clickhouse/clickhouse-server:24.3-alpine >/dev/null
  c1_start_startup_diagnostic "$id" "$root" || return 1
  m1b_auth_start_broker "$kafka" "$network" "$root" 29096 29096 m1c.task c1-one-cpu
}

c1_wait_services() {
  local id=${1:?task id required} ch="${1:?}-ch" kafka="${1:?}-kafka" root="/tmp/${1:?}"
  local seconds=${2:-90} deadline remaining probe states
  c1_task_validate "$id"
  [[ "$seconds" =~ ^[1-9][0-9]{0,2}$ && "$seconds" -le 120 ]] || return 2
  deadline=$((SECONDS + seconds))
  while (( SECONDS < deadline )); do
    remaining=$((deadline - SECONDS)); probe=3; ((remaining < probe)) && probe=$remaining
    states=$(timeout --foreground --signal=TERM --kill-after=1 "${probe}s" docker inspect --format '{{.State.Status}}' "$ch" "$kafka" 2>/dev/null) || return 1
    [[ "$states" == $'running\nrunning' ]] || { echo "C1 service exited before readiness: $states" >&2; return 1; }
    if C1_CH_CLIENT_TIMEOUT="$probe" c1_ch_client "$ch" /task/m1c/admin.password --query 'SELECT 1' >/dev/null 2>&1 && \
       [[ -x "${C1_READINESS_BIN:-}" ]] && \
       timeout --foreground --signal=TERM --kill-after=1 "${probe}s" env \
         KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT KAFKA_SASL_MECHANISM=PLAIN \
         KAFKA_SASL_USERNAME=admin KAFKA_SASL_PASSWORD_FILE="$root/creds/admin.password" \
         KAFKA_READINESS_NEGATIVE_TEST= KAFKA_TLS_CA_FILE= \
         "$C1_READINESS_BIN" "$id" localhost:29096 "$root" >/dev/null 2>&1; then
      if [[ "${C1_READINESS_AUTH_NEGATIVE_TEST:-0}" == 1 && ! -e "$root/readiness-auth-negative.json" ]]; then
        python3 - "$root" "$id" "$C1_READINESS_BIN" "$probe" <<'PY'
import json, os, pathlib, subprocess, sys
root,task,binary,timeout=sys.argv[1:]; root=pathlib.Path(root)
path=root/'creds/readiness-invalid.password'; receipt=root/'readiness-auth-negative.json'
admin=root/'creds/admin.password'
if admin.is_symlink() or not admin.is_file() or receipt.exists() or receipt.is_symlink(): raise SystemExit('unsafe readiness authentication fixture')
info=admin.stat(follow_symlinks=False)
if info.st_uid!=os.getuid() or not (0<info.st_size<=4096): raise SystemExit('unsafe readiness credential ownership')
if path.exists() or path.is_symlink(): raise SystemExit('stale readiness negative credential file')
fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,'O_NOFOLLOW',0),0o600)
with os.fdopen(fd,'wb') as stream: stream.write(b'replaylens-invalid-readiness-password\n'); stream.flush(); os.fsync(stream.fileno())
try:
    env=os.environ.copy(); env.update({'KAFKA_SECURITY_PROTOCOL':'SASL_PLAINTEXT','KAFKA_SASL_MECHANISM':'PLAIN','KAFKA_SASL_USERNAME':'admin','KAFKA_SASL_PASSWORD_FILE':str(path),'KAFKA_READINESS_NEGATIVE_TEST':'1','KAFKA_TLS_CA_FILE':''})
    result=subprocess.run([binary,task,'localhost:29096',str(root)],capture_output=True,timeout=min(2,max(1,int(timeout))),env=env)
finally:
    path.unlink(missing_ok=True)
if result.returncode!=1 or result.stdout or result.stderr.strip()!=b'authentication_failure': raise SystemExit('Kafka readiness did not reject the bounded invalid-credential probe')
if path.exists() or path.is_symlink(): raise SystemExit('temporary readiness credential was not removed')
receipt.write_text(json.dumps({'version':1,'task_id':task,'status':'rejected_bad_credentials','exit_code':1,'diagnostic':'authentication_failure','credential_file_removed':True},sort_keys=True)+'\n')
receipt.chmod(0o600)
PY
      fi
      if [[ "${C1_READINESS_AUTH_NEGATIVE_TEST:-0}" == 1 ]]; then
        python3 - "$root/readiness-auth-negative.json" "$id" <<'PY'
import json, pathlib, sys
path=pathlib.Path(sys.argv[1]); task=sys.argv[2]
if path.is_symlink() or not path.is_file(): raise SystemExit('missing bounded readiness authentication receipt')
try: row=json.loads(path.read_text())
except (OSError,ValueError): raise SystemExit('invalid readiness authentication receipt')
if row!={'version':1,'task_id':task,'status':'rejected_bad_credentials','exit_code':1,'diagnostic':'authentication_failure','credential_file_removed':True}:
    raise SystemExit('readiness authentication receipt mismatch')
PY
      fi
      if [[ -f "/tmp/$id/startup-intent" ]]; then
        c1_stop_startup_diagnostic "$id" "/tmp/$id" || return 1
      fi
      printf 'kafka=ready clickhouse=ready\n'
      return 0
    fi
    sleep .2
  done
  echo 'C1 service readiness timed out' >&2
  return 1
}

c1_initialize_services() {
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence dir required}
  local topic="$id.raw" alerts="$id.alerts" dlq="$id.dlq" group="$id.group"
  local kafka="$id-kafka" ch="$id-ch"
  local topicid_bin=${4:-${C1_TOPICID_BIN:-}}
  c1_task_validate "$id" || return
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  [[ -f infra/clickhouse/schema.sql && -f "$root/admin.password" && ! -L "$root/admin.password" &&
     -f "$root/processor-role.sql" && ! -L "$root/processor-role.sql" ]] || { echo 'missing C1 ClickHouse initializer, credentials, role or schema' >&2; return 2; }
  [[ -n "$topicid_bin" && -x "$topicid_bin" ]] || { echo 'missing executable topic identity client' >&2; return 2; }
  c1_validate_binary "$topicid_bin" || return
  c1_prepare_evidence_dir "$evidence" || return
  c1_wait_services "$id" "${C1_READY_SECONDS:-90}" > "$evidence/readiness.txt" || return 1
  c1_ch_client "$ch" /task/m1c/admin.password --multiquery < infra/clickhouse/schema.sql || return 1
  c1_ch_client "$ch" /task/m1c/admin.password --multiquery < "$root/processor-role.sql" || return 1
  for name in "$topic" "$alerts" "$dlq"; do
    docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 \
      --command-config /task/creds/admin.properties --create --topic "$name" \
      --partitions 1 --replication-factor 1 >/dev/null || return 1
  done
  m1b_auth_acls "$kafka" "$topic" "$alerts" "$dlq" "$group" || return 1
  # topicid uses Kafka metadata to retrieve the UUID for every registered
  # topic. The ingestor needs Describe for alerts/DLQ during this C1 registry
  # check, but no read or write access to either topic.
  c1_grant_generation_describe "$kafka" "$alerts" "$dlq" || return 1
  local generation name
  local generations=()
  for name in "$topic" "$alerts" "$dlq"; do
    generation=$(m1b_generation_as "$root" ingestor "$topicid_bin" localhost:29096 "$name" 2>>"$evidence/topic-generation-errors.txt") || return 1
    [[ "$generation" =~ ^kafka-id:[0-9a-f]{32}$ ]] || { echo 'invalid C1 broker topic generation' >&2; return 1; }
    generations+=("$name"$'\t'"$generation")
    if [[ "$name" == "$topic" ]]; then
      printf '%s\n' "$generation" > "$evidence/topic-generation.txt"
      printf '%s\n' "$generation" > "$root/topic-generation.txt"
    fi
  done
  python3 - "$id" "$root/topic-generations.json" "${generations[@]}" <<'PY'
import json,os,pathlib,sys,tempfile
task,path,*rows=sys.argv[1:]
values={}
for row in rows:
    topic,generation=row.split('\t')
    if topic in values or not generation.startswith('kafka-id:'): raise SystemExit('invalid duplicate C1 topic-generation registry row')
    values[topic]=generation
if set(values)!={task+'.raw',task+'.alerts',task+'.dlq'}: raise SystemExit('incomplete C1 topic-generation registry')
target=pathlib.Path(path); fd,tmp=tempfile.mkstemp(prefix='.topic-generations.',dir=target.parent)
with os.fdopen(fd,'w') as stream: json.dump({'version':1,'task_id':task,'topics':values},stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,target)
PY
  generation=$(<"$root/topic-generation.txt")
  [[ "$generation" =~ ^kafka-id:[0-9a-f]{32}$ ]] || { echo 'invalid C1 raw topic generation registry' >&2; return 1; }
  printf '%s\n' "$topic" > "$evidence/topic.txt"
  printf '%s\n' "$group" > "$evidence/group.txt"
  printf '%s\n' "$generation" > "$root/topic-generation.txt"
  printf '%s\n' "$topic" > "$root/topic.txt"
  printf '%s\n' "$group" > "$root/group.txt"
}

c1_grant_generation_describe() {
  local broker=$1 topic
  shift
  for topic in "$@"; do
    [[ "$topic" =~ ^m2a2-(c1-(steady|burst)|core-(c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}\.(alerts|dlq)$ ]] || {
      echo 'invalid C1 topic-generation authorization target' >&2
      return 2
    }
    m1b_auth_admin "$broker" kafka-acls --add --allow-principal User:ingestor \
      --operation Describe --topic "$topic" >/dev/null || return 1
  done
}

c1_record_runner() {
  local id=${1:?task id required} root=${2:?task root required} role=${3:?role required}
  local pid=${4:?runner pid required} status="$root/$role-runner-status.json" start tmp
  c1_task_validate "$id"
  [[ "$role" == ingestor || "$role" == processor || "$role" == sampler || "$role" == startup || "$role" == proxy ]] || return 2
  start=$(m1b_runner_starttime "$pid") || { echo "C1 $role monitor exited during registration" >&2; return 1; }
  tmp="$root/.$role-identity.json.$$"
  printf '{"task_id":"%s","role":"%s","monitor_pid":%s,"monitor_start_ticks":"%s","status_file":"%s"}\n' \
    "$id" "$role" "$pid" "$start" "$status" > "$tmp"
  chmod 0600 "$tmp"
  mv -f -- "$tmp" "$root/$role-identity.json"
  m1b_wait_runner_file "$pid" "$status" "C1 $role" "$root/$role.log" || return 1
}

c1_load_runner() {
  local id=${1:?task id required} root=${2:?task root required} role=${3:?role required}
  local identity="$root/$role-identity.json" fields pid start status command lifecycle
  c1_task_validate "$id"
  [[ "$role" == ingestor || "$role" == processor || "$role" == sampler || "$role" == startup || "$role" == proxy ]] || return 2
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" &&
     -f "$identity" && ! -L "$identity" ]] || { echo "C1 $role identity receipt missing" >&2; return 1; }
  fields=$(python3 - "$identity" "$id" "$role" "$root/$role-runner-status.json" <<'PY'
import json, pathlib, sys
path, task, role, status = map(pathlib.Path, sys.argv[1:])
try:
    row=json.loads(path.read_text())
    assert row == {'task_id':str(task),'role':str(role),'monitor_pid':row['monitor_pid'],
                   'monitor_start_ticks':row['monitor_start_ticks'],'status_file':str(status)}
    assert type(row['monitor_pid']) is int and row['monitor_pid'] > 1
    assert isinstance(row['monitor_start_ticks'],str) and row['monitor_start_ticks'].isdigit()
except (OSError, ValueError, KeyError, AssertionError, TypeError):
    raise SystemExit('invalid C1 process identity receipt')
print(f"{row['monitor_pid']}\t{row['monitor_start_ticks']}\t{row['status_file']}")
PY
) || return 1
  IFS=$'\t' read -r pid start status <<< "$fields"
  [[ "$status" == "$root/$role-runner-status.json" ]] || return 1
  lifecycle=$(python3 - "$status" "$pid" <<'PY'
import json, pathlib, sys
try:
    row=json.loads(pathlib.Path(sys.argv[1]).read_text())
    assert row.get('monitor_pid') == int(sys.argv[2])
    assert type(row.get('group_id')) is int and row['group_id'] > 1
    assert type(row.get('group_stopped')) is bool
    print('stopped' if row['group_stopped'] else f"active\t{row['group_id']}")
except (OSError, ValueError, KeyError, AssertionError, TypeError):
    raise SystemExit('invalid C1 runner lifecycle status')
PY
) || return 1
  [[ "$lifecycle" == stopped ]] && return 2
  [[ "$lifecycle" == active$'\t'* ]] || return 1
  [[ $(m1b_runner_starttime "$pid" 2>/dev/null || true) == "$start" ]] || {
    echo "C1 $role monitor identity changed; refusing process operation" >&2; return 1;
  }
  command=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
  [[ "$command" == *scripts/run_bounded.py* && "$command" == *"$status"* ]] || {
    echo "C1 $role monitor command does not match task receipt" >&2; return 1;
  }
  M1B_RUNNER_START[$pid]=$start
  M1B_RUNNER_STATUS[$pid]=$status
  M1B_RUNNERS+=("$pid")
  M1B_PROCESS_EVIDENCE_DIR=$root
  C1_LOADED_PID=$pid
}

c1_assert_runner_alive() {
  local id=${1:?task id required} root=${2:?task root required} role=${3:?role required}
  local rc=0
  c1_load_runner "$id" "$root" "$role" || rc=$?
  [[ "$rc" -eq 0 ]] || { echo "C1 $role is not verifiably active" >&2; return 1; }
  m1b_require_runner "$C1_LOADED_PID" "C1 $role"
}

c1_wait_http_ready() {
  local id=${1:?task id required} root=${2:?task root required} role=${3:?role required}
  local url=${4:?loopback readiness URL required} seconds=${5:-90} deadline body
  c1_task_validate "$id"
  [[ "$role" == ingestor || "$role" == processor ]] || return 2
  [[ "$url" == http://127.0.0.1:*/* ]] || return 2
  [[ "$seconds" =~ ^[1-9][0-9]{0,2}$ && "$seconds" -le 120 ]] || return 2
  deadline=$((SECONDS + seconds))
  while (( SECONDS < deadline )); do
    c1_assert_runner_alive "$id" "$root" "$role" || return 1
    body=$(curl --fail --silent --show-error --max-time 1 "$url" 2>/dev/null) || body=
    if python3 - "$body" <<'PY' >/dev/null 2>&1
import json,sys
try: assert json.loads(sys.argv[1]).get('status') == 'ready'
except (ValueError, AssertionError): raise SystemExit(1)
PY
    then return 0; fi
    sleep .2
  done
  echo "C1 $role readiness timed out" >&2
  return 1
}

c1_start_ingestor() {
  local id=${1:?task id required} root=${2:?task root required}
  local binary=${3:?ingestor binary required} evidence=${4:?evidence directory required}
  local topic generation status
  c1_task_validate "$id"
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  c1_validate_binary "$binary"
  [[ -f "$root/topic.txt" && -f "$root/topic-generation.txt" && -f "$root/creds/ingestor.password" ]] || {
    echo 'C1 ingestor launch prerequisites are incomplete' >&2; return 2;
  }
  topic=$(<"$root/topic.txt"); generation=$(<"$root/topic-generation.txt")
  [[ "$topic" == "$id.raw" && "$generation" =~ ^kafka-id:[0-9a-f]{32}$ ]] || return 2
  [[ -f "$root/api-keys" && -f "$root/api.header" ]] || c1_prepare_ingestor_auth "$id" "$root"
  mkdir -p "$evidence"
  status="$root/ingestor-runner-status.json"
  c1_write_launch_receipt "$id" "$root" ingestor "$binary" 420 2 128
  m1b_generation_start "$root" ingestor "$root/ingestor.log" "$status" \
    env KAFKA_BOOTSTRAP_SERVERS=localhost:29096 KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_GENERATION="$generation" \
      API_KEYS_PATH="$root/api-keys" INGESTOR_PORT=18080 INGESTOR_DRAIN_DELAY_SECONDS=1 \
    python3 scripts/run_bounded.py --timeout 420 --address-gib 2 --reserve-gib 2 --rss-mib 128 \
      --status-file "$status" -- "$binary"
  C1_INGESTOR_PID=$M1B_GENERATION_PID
  if ! c1_record_runner "$id" "$root" ingestor "$C1_INGESTOR_PID"; then
    m1b_stop_runner "$C1_INGESTOR_PID" || true
    return 1
  fi
  printf '%s\n' "$C1_INGESTOR_PID"
}

c1_start_processor() {
  local id=${1:?task id required} root=${2:?task root required}
  local binary=${3:?processor binary required} evidence=${4:?evidence directory required}
  local topic group generation password status envfile clickhouse_url=${5:-http://127.0.0.1:18126}
  local clickhouse_timeout_ms=${6:-} explicit_timeout=0 policy=${7:-fixed}
  [[ "$policy" == fixed || ( "$policy" == adaptive && ( "$id" == m2a2-core-c2b-ci.* || "$id" == m2a2-core-c4-ci.* ) ) ]] || return 2
  c1_task_validate "$id"
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  c1_validate_binary "$binary"
  [[ "$clickhouse_url" == http://127.0.0.1:18126 || "$clickhouse_url" == http://127.0.0.1:18127 ]] || return 2
  if [[ -n "$clickhouse_timeout_ms" ]]; then
    [[ "$clickhouse_timeout_ms" =~ ^[1-9][0-9]{2,5}$ && "$clickhouse_timeout_ms" -le 300000 ]] || return 2
    explicit_timeout=1
  fi
  [[ -f "$root/topic.txt" && -f "$root/group.txt" && -f "$root/topic-generation.txt" &&
     -r "$root/processor-ch.password" && -r "$root/creds/processor.password" ]] || {
    echo 'C1 processor launch prerequisites are incomplete' >&2; return 2;
  }
  topic=$(<"$root/topic.txt"); group=$(<"$root/group.txt"); generation=$(<"$root/topic-generation.txt")
  [[ "$topic" == "$id.raw" && "$group" == "$id.group" && "$generation" =~ ^kafka-id:[0-9a-f]{32}$ ]] || return 2
  password=$(<"$root/processor-ch.password")
  envfile="$root/processor.env"
  {
    printf 'CLICKHOUSE_URL=%s\nCLICKHOUSE_USER=m1c_processor\nCLICKHOUSE_PASSWORD=%s\nPROCESSOR_EVENT_LEDGER_V2=true\nPROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true\nPROCESSOR_EXPECTED_TOPIC_GENERATION=%s\nPROCESSOR_METRICS_PORT=19194\nPROCESSOR_NATIVE_STATS_INTERVAL_MS=2000\n' \
      "$clickhouse_url" "$password" "$generation"
    if [[ "$explicit_timeout" == 1 ]]; then
      printf 'PROCESSOR_CLICKHOUSE_TIMEOUT_MS=%s\n' "$clickhouse_timeout_ms"
    fi
    printf 'RUST_LOG=info\nPROCESSOR_BATCH_POLICY=%s\n' "$policy"
    printf '%s\n' PROCESSOR_BATCH_SIZE=1000 PROCESSOR_BATCH_MAX_BYTES=8388608 PROCESSOR_FLUSH_INTERVAL_MS=500
    if [[ "$policy" == adaptive ]]; then
      printf '%s\n' PROCESSOR_ADAPTIVE_MIN_RECORDS=4 PROCESSOR_ADAPTIVE_INITIAL_RECORDS=8 \
        PROCESSOR_ADAPTIVE_MAX_RECORDS=1000 PROCESSOR_ADAPTIVE_RSS_LOW_BYTES=167772160 \
        PROCESSOR_ADAPTIVE_RSS_HIGH_BYTES=230686720
    fi
  } > "$envfile"
  chmod 0600 "$envfile"
  mkdir -p "$evidence"
  status="$root/processor-runner-status.json"
  c1_write_launch_receipt "$id" "$root" processor "$binary" 420 2 384
  python3 - "$root/processor-launch.json" "$topic" "$group" "$generation" "$clickhouse_url" "$clickhouse_timeout_ms" "$policy" <<'PY'
import hashlib,json,os,pathlib,sys,tempfile
path=pathlib.Path(sys.argv[1]); topic,group,generation,url=sys.argv[2:6]
row=json.loads(path.read_bytes())
fixed={'ledger_v2':True,'trusted_writer_acl_verified':True,'expected_generation_fence':True,
       'native_statistics_interval_ms':2000,'clickhouse_max_inflight_requests':1,
       'batch_size_records':1000,'batch_max_bytes':8388608,'flush_interval_ms':500,
       'metrics_port':19194}
if url != 'http://127.0.0.1:18126': fixed['clickhouse_url']=url
if sys.argv[6] != '': fixed['clickhouse_timeout_ms']=int(sys.argv[6])
if sys.argv[7] == 'adaptive':
    fixed.update(batch_policy="adaptive", adaptive_min_records=4,
                 adaptive_initial_records=8, adaptive_max_records=1000,
                 adaptive_rss_low_bytes=167772160, adaptive_rss_high_bytes=230686720)
encoded=json.dumps(fixed,sort_keys=True,separators=(',',':')).encode()
row.update(fixed_config=fixed,fixed_config_sha256=hashlib.sha256(encoded).hexdigest(),
           task_topic=topic,task_group=group,expected_topic_generation=generation)
fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',dir=path.parent)
with os.fdopen(fd,'w') as out: json.dump(row,out,sort_keys=True);out.write('\n');out.flush();os.fsync(out.fileno())
os.chmod(tmp,0o600);os.replace(tmp,path)
PY
  m1b_generation_start "$root" processor "$root/processor.log" "$status" \
    env KAFKA_BOOTSTRAP_SERVERS=localhost:29096 KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_ALERTS="$id.alerts" \
      KAFKA_TOPIC_DLQ="$id.dlq" KAFKA_CONSUMER_GROUP="$group" \
    bash -c 'set -a; source "$1"; shift; exec python3 scripts/run_bounded.py "$@"' \
      c1-processor-env "$envfile" --timeout 420 --address-gib 2 --reserve-gib 2 --rss-mib 384 \
      --status-file "$status" -- "$binary"
  C1_PROCESSOR_PID=$M1B_GENERATION_PID
  if ! c1_record_runner "$id" "$root" processor "$C1_PROCESSOR_PID"; then
    m1b_stop_runner "$C1_PROCESSOR_PID" || true
    return 1
  fi
  printf '%s\n' "$C1_PROCESSOR_PID"
}

c1_start_sampler() {
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence directory required}
  local max_seconds=${4:-600} status runner_status
  c1_task_validate "$id"
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" && -f "$root/task-id.txt" &&
     $(<"$root/task-id.txt") == "$id" ]] || return 2
  [[ "$max_seconds" =~ ^[1-9][0-9]{0,3}$ && "$max_seconds" -le 1800 ]] || return 2
  mkdir -p "$evidence"
  status="$evidence/sampler-status.json"
  runner_status="$root/sampler-runner-status.json"
  c1_write_launch_receipt "$id" "$root" sampler "$(realpath "$(command -v python3)")" "$((max_seconds + 10))" 1 64
  python3 - "$root/sampler-launch.json" "$max_seconds" "$(realpath scripts/m2_resource_sample.py)" <<'PY'
import json,os,pathlib,sys,tempfile
path=pathlib.Path(sys.argv[1]);row=json.loads(path.read_bytes())
row['sampling_config']={'interval_seconds':1.0,'maximum_observation_seconds':int(sys.argv[2]),
                        'metrics_endpoint':'http://127.0.0.1:19194/metrics','host_resource_scope':'host-wide',
                        'sampler_source':sys.argv[3],
                        'sampler_source_sha256':__import__('hashlib').sha256(pathlib.Path(sys.argv[3]).read_bytes()).hexdigest()}
fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',dir=path.parent)
with os.fdopen(fd,'w') as out:json.dump(row,out,sort_keys=True);out.write('\n');out.flush();os.fsync(out.fileno())
os.chmod(tmp,0o600);os.replace(tmp,path)
PY
  python3 scripts/run_bounded.py --timeout "$((max_seconds + 10))" --address-gib 1 --reserve-gib 2 --rss-mib 64 \
    --status-file "$runner_status" -- python3 scripts/m2_resource_sample.py \
      --task-id-file "$root/task-id.txt" --output "$evidence/resource-samples.jsonl" \
      --stop-file "$root/sampler-stop" --status-file "$status" \
      --metrics-url http://127.0.0.1:19194/metrics --interval-seconds 1 --max-seconds "$max_seconds" \
    > "$root/sampler.log" 2>&1 &
  C1_SAMPLER_PID=$!
  m1b_register_runner "$C1_SAMPLER_PID" "$runner_status"
  if ! c1_record_runner "$id" "$root" sampler "$C1_SAMPLER_PID"; then
    m1b_stop_runner "$C1_SAMPLER_PID" || true
    return 1
  fi
  printf '%s\n' "$C1_SAMPLER_PID"
}

c1_stop_process() {
  local id=${1:?task id required} root=${2:?task root required} role=${3:?role required}
  local load_rc=0 pid
  c1_load_runner "$id" "$root" "$role" || load_rc=$?
  if [[ "$load_rc" -eq 2 ]]; then return 0; fi # already stopped, no signal issued
  [[ "$load_rc" -eq 0 ]] || return 1
  pid=$C1_LOADED_PID
  m1b_stop_runner "$pid"
}

c1_stop_clients() {
  local id=${1:?task id required} root=${2:?task root required} failed=0 role
  for role in processor ingestor proxy; do
    if [[ -f "$root/$role-identity.json" ]]; then c1_stop_process "$id" "$root" "$role" || failed=1; fi
  done
  [[ "$failed" -eq 0 ]] || { echo 'C1 client shutdown incomplete' >&2; return 1; }
}

c1_stop_sampler() {
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence directory required}
  local rc=0 pid
  c1_task_validate "$id"
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" ]] || return 2
  touch "$root/sampler-stop"
  c1_load_runner "$id" "$root" sampler || rc=$?
  if [[ "$rc" -eq 0 ]]; then
    pid=$C1_LOADED_PID
    for _ in {1..150}; do
      m1b_runner_alive "$pid" || break
      sleep .1
    done
    m1b_stop_runner "$pid" || return 1
  elif [[ "$rc" -ne 2 ]]; then return 1
  fi
  python3 - "$evidence/sampler-status.json" <<'PY'
import json, pathlib, sys
try:
    row=json.loads(pathlib.Path(sys.argv[1]).read_text())
    assert row.get('reason') == 'stop_file' and type(row.get('samples')) is int and row['samples'] > 0
except (OSError, ValueError, AssertionError):
    raise SystemExit('sampler did not retain a complete stop-file lifecycle receipt')
PY
}

# Validate every prebuilt evidence binary before the C1 service stack is started.
# Callers pass explicit paths; no PATH lookup or build is performed here.
c1_validate_evidence_binaries() {
  local topicid_bin=${1:?topicid binary required} groupoffset_bin=${2:?groupoffset binary required}
  local rawobserver_bin=${3:?rawobserver binary required} reducer_bin=${4:?reducer binary required}
  local binary
  for binary in "$topicid_bin" "$groupoffset_bin" "$rawobserver_bin" "$reducer_bin"; do
    c1_validate_binary "$binary" || return
  done
  [[ -f scripts/m1c_broker_capture.py && -f scripts/m1c_snapshot_export.py &&
     -f scripts/m1c_ch_client.sh ]] || { echo 'C1 evidence scripts are unavailable' >&2; return 2; }
}

c1_preflight_adapter() {
  # Call before creating services; resource admission remains a fresh separate gate.
  local id=${1:?task id required} evidence=${2:?evidence dir required}
  local topicid_bin=${3:?topicid binary required} groupoffset_bin=${4:?groupoffset binary required}
  local rawobserver_bin=${5:?rawobserver binary required} reducer_bin=${6:?reducer binary required}
  c1_task_validate "$id" || return
  c1_validate_evidence_binaries "$topicid_bin" "$groupoffset_bin" "$rawobserver_bin" "$reducer_bin" || return
  c1_prepare_evidence_dir "$evidence"
  (umask 077; printf '{"task_id":"%s","preflight":"binaries-and-evidence-ready","resource_admission":"not_performed"}\n' "$id" > "$evidence/evidence-prerequisites.json")
}

c1_evidence_root() {
  local id=${1:?task id required} root=${2:?task root required}
  c1_task_validate "$id" || return
  [[ "$root" == "/tmp/$id" && -d "$root" && ! -L "$root" &&
     -f "$root/task-id.txt" && $(<"$root/task-id.txt") == "$id" &&
     $(stat -c %u "$root") == "$(id -u)" ]] || {
    echo 'C1 evidence task directory is not verified task-owned storage' >&2; return 2;
  }
}

c1_prepare_evidence_dir() {
  local evidence=${1:?evidence dir required}
  [[ ! -L "$evidence" ]] || return 2
  mkdir -p "$evidence"
  [[ ! -L "$evidence" && $(stat -c %u "$evidence") == "$(id -u)" ]] || return 2
  chmod 0700 "$evidence"
  c1_validate_evidence_dir "$evidence"
}

c1_validate_evidence_dir() {
  local evidence=${1:?evidence dir required}
  [[ -d "$evidence" && ! -L "$evidence" ]] || return 2
  python3 - "$evidence" <<'PY'
import os,pathlib,sys
p=pathlib.Path(sys.argv[1])
if p.resolve(strict=True)!=pathlib.Path(os.path.abspath(p)):
    raise SystemExit('C1 evidence path contains a symlink or noncanonical component')
if p.stat().st_uid!=os.getuid() or p.stat().st_mode & 0o077:
    raise SystemExit('C1 evidence directory must be private and task-owner controlled')
PY
}

c1_write_offer_receipts() {
  local id=${1:?task id required} root=${2:?task root required} source=${3:?scheduler receipt required}
  c1_evidence_root "$id" "$root" || return
  c1_validate_evidence_dir "$(dirname "$source")" || return 2
  [[ -f "$source" && ! -L "$source" && ! -e "$root/offer-receipts.json" ]] || return 2
  python3 - "$source" "$root/offer-receipts.json" "$id" <<'PY'
import json,os,pathlib,sys,tempfile
source,target,task=map(pathlib.Path,sys.argv[1:])
try:
    row=json.loads(source.read_bytes())
    assert row.get('version')==1 and row.get('window_seconds')==80
    assert len(row.get('receipts',[]))==1600
    assert row.get('arm') in ('steady','burst')
    assert ('-'+row['arm']+'-ci.') in task.name
except (OSError,ValueError,AssertionError,TypeError,KeyError) as exc:
    raise SystemExit('invalid C1 scheduler receipt for task') from exc
if row.get('task_id') not in (None,str(task.name)):
    raise SystemExit('C1 scheduler receipt task namespace mismatch')
suffix=str(task.name).rsplit('.',1)[1]
for index,receipt in enumerate(row['receipts']):
    if receipt.get('event_id') != f'm2a2:c1:{suffix}:{index:04d}':
        raise SystemExit('C1 scheduler receipt identity mismatch')
row['task_id']=str(task.name)
fd,tmp=tempfile.mkstemp(prefix='.offer-receipts.',dir=target.parent)
with os.fdopen(fd,'wb') as stream:
    stream.write(json.dumps(row,sort_keys=True,separators=(',',':')).encode()+b'\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,target)
PY
}

c1_json_frontiers() {
  # Capture real broker topic UUIDs/log ends and the processor's exact OffsetFetch.
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence dir required}
  local topicid_bin=${4:?topicid binary required} groupoffset_bin=${5:?groupoffset binary required}
  local topic group kafka name generation end offset
  c1_evidence_root "$id" "$root" || return
  c1_validate_binary "$topicid_bin" || return
  c1_validate_binary "$groupoffset_bin" || return
  topic=$(<"$root/topic.txt"); group=$(<"$root/group.txt"); kafka="$id-kafka"
  [[ "$topic" == "$id.raw" && "$group" == "$id.group" ]] || return 2
  c1_validate_evidence_dir "$evidence" || return 2
  mkdir -p "$evidence/frontiers"
  local rows=()
  for name in "$topic" "$id.alerts" "$id.dlq"; do
    generation=$(m1b_generation_as "$root" ingestor "$topicid_bin" localhost:29096 "$name" 2>>"$evidence/frontier-errors.txt") || return 1
    [[ "$generation" =~ ^kafka-id:[0-9a-f]{32}$ ]] || { echo 'invalid observed C1 topic generation' >&2; return 1; }
    end=$(timeout --foreground --signal=TERM --kill-after=2 15s docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" \
      kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$name" 2>>"$evidence/frontier-errors.txt") || return 1
    offset='not_applicable'
    if [[ "$name" == "$topic" ]]; then
      offset=$(m1b_generation_as "$root" processor "$groupoffset_bin" localhost:29096 "$group" "$topic" 0 2>>"$evidence/frontier-errors.txt") || return 1
    fi
    rows+=("$name"$'\t'"$generation"$'\t'"$end"$'\t'"$offset")
  done
  python3 - "$id" "$topic" "$group" "$evidence/frontier-current.json" "$root/topic-generations.json" "${rows[@]}" <<'PY'
import json, os, pathlib, re, sys, tempfile, time
task, topic, group, output, registry_path, *rows = sys.argv[1:]
items=[]
for row in rows:
    parts=row.split('\t')
    if len(parts)!=4: raise SystemExit('malformed C1 frontier command result')
    name,generation,raw_end,raw_offset=parts
    if not re.fullmatch(re.escape(task)+r'\.(raw|alerts|dlq)',name) or not re.fullmatch(r'kafka-id:[0-9a-f]{32}',generation):
        raise SystemExit('C1 frontier topic or generation mismatch')
    ends=[]
    for line in raw_end.splitlines():
        fields=line.split(':')
        if len(fields)!=3 or fields[0]!=name or fields[1]!='0' or not fields[2].isdigit():
            raise SystemExit('malformed C1 broker log-end observation')
        ends.append(int(fields[2]))
    if len(ends)!=1: raise SystemExit('C1 topic does not have exactly one observed partition')
    item={'topic':name,'generation':generation,'partition':0,'log_end_next_offset':ends[0]}
    if name==topic:
        try: observed=json.loads(raw_offset)
        except ValueError as exc: raise SystemExit('malformed C1 committed-offset observation') from exc
        if (set(observed)!={'group','topic','partition','status','offset'} or
            (observed['group'],observed['topic'],observed['partition'])!=(group,topic,0) or
            observed['status'] not in ('absent','committed') or type(observed['offset']) is not int or
            (observed['status']=='absent') != (observed['offset']==-1) or observed['offset']>ends[0]):
            raise SystemExit('inconsistent C1 committed-offset observation')
        item['committed_next_offset']=observed['offset']
    items.append(item)
if {r['topic'] for r in items}!={task+'.raw',task+'.alerts',task+'.dlq'}: raise SystemExit('incomplete C1 frontier set')
registry=json.loads(pathlib.Path(registry_path).read_text())
if registry.get('version')!=1 or registry.get('task_id')!=task or registry.get('topics')!={r['topic']:r['generation'] for r in items}:
    raise SystemExit('C1 broker generation differs from registered topic incarnation')
body={'version':1,'task_id':task,'observed_unix_ns':time.time_ns(),'frontiers':items}
path=pathlib.Path(output); fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',dir=path.parent)
with os.fdopen(fd,'w') as stream: json.dump(body,stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,path)
PY
}

c1_ledger_counts() {
  local id=${1:?task id required} root=${2:?task root required} output=${3:?output path required}
  local topic query raw output_dir output_name
  c1_evidence_root "$id" "$root" || return
  output_dir=$(dirname -- "$output"); output_name=$(basename -- "$output")
  [[ "$output_name" == ledger-count-current.json || "$output_name" == ledger-count-final.json ]] || return 2
  if [[ "$output_dir" == "$root" ]]; then
    [[ ! -L "$output" ]] || return 2
  else
    c1_validate_evidence_dir "$output_dir" || return 2
    [[ ! -L "$output" ]] || return 2
  fi
  topic=$(<"$root/topic.txt"); [[ "$topic" == "$id.raw" ]] || return 2
  query="SELECT count(), uniqExact(tuple(source_topic,source_generation,source_partition,source_offset)) FROM observability.metric_event_attempts_v2 WHERE tenant_id=unhex('74656e616e742d61') AND source_topic='$topic' FORMAT TabSeparatedRaw"
  raw=$(c1_ch_client "$id-ch" /task/m1c/admin.password --query "$query" 2>"$root/ledger-query.stderr") || return 1
  python3 - "$id" "$raw" "$output" <<'PY'
import json, os, pathlib, sys, tempfile, time
task, raw, output=sys.argv[1:]
lines=raw.splitlines()
if len(lines)!=1: raise SystemExit('malformed C1 durable ledger count result')
fields=lines[0].split('\t')
if len(fields)!=2 or any(not x.isdigit() for x in fields): raise SystemExit('malformed C1 durable ledger count fields')
physical, sources=map(int,fields)
if sources>physical or physical>10000 or sources>1600: raise SystemExit('C1 durable ledger count exceeds bounded contract')
body={'version':1,'task_id':task,'observed_unix_ns':time.time_ns(),'physical_attempts':physical,'distinct_sources':sources}
path=pathlib.Path(output); fd,tmp=tempfile.mkstemp(prefix='.'+path.name+'.',dir=path.parent)
with os.fdopen(fd,'w') as stream: json.dump(body,stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,path)
PY
}

c1_wait_drain() {
  # Require the full registered 80-second observation window, then wait for the
  # real committed frontier and durable source inventory before stopping clients.
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence dir required}
  local topicid_bin=${4:?topicid binary required} groupoffset_bin=${5:?groupoffset binary required}
  local receipts=${6:?offer receipt path required} expected=${7:-1600} deadline_seconds=${8:-180}
  local start elapsed deadline sleep_for frontier ledger commit end sources physical last_reason='' drain_start_ns
  c1_evidence_root "$id" "$root" || return
  [[ "$receipts" == "$root/offer-receipts.json" && -f "$receipts" && ! -L "$receipts" &&
     "$expected" == 1600 && "$deadline_seconds" =~ ^[1-9][0-9]{0,2}$ && "$deadline_seconds" -le 180 ]] || return 2
  c1_validate_evidence_dir "$evidence" || return 2
  start=$(python3 - "$receipts" "$id" <<'PY'
import json,pathlib,sys,time
r=json.loads(pathlib.Path(sys.argv[1]).read_text())
assert r.get('version')==1 and r.get('task_id')==sys.argv[2] and r.get('window_seconds')==80
assert isinstance(r.get('start_monotonic'),(int,float)) and len(r.get('receipts',[]))==1600
assert 0 <= time.monotonic()-float(r['start_monotonic']) <= 90
assert all(isinstance(x,dict) and isinstance(x.get('event_id'),str) and
           x.get('acknowledgement') in ('acknowledged','rejected','retryable','ambiguous') and
           isinstance(x.get('scheduled_monotonic'),(int,float)) and
           isinstance(x.get('offered_monotonic'),(int,float)) for x in r['receipts'])
print(repr(float(r['start_monotonic'])))
PY
  ) || { echo 'C1 scheduled offer receipt is missing or invalid' >&2; return 1; }
  cp -- "$receipts" "$evidence/offer-receipts.json"
  python3 - "$evidence/drain-observations.jsonl" <<'PY'
import os,pathlib,sys
p=pathlib.Path(sys.argv[1]); p.open('xb').close(); os.chmod(p,0o600)
PY
  while python3 - "$start" <<'PY'
import sys,time
raise SystemExit(0 if time.monotonic()<float(sys.argv[1])+80 else 1)
PY
  do
    sleep_for=1
    sleep "$sleep_for"
  done
  deadline=$((SECONDS + deadline_seconds))
  drain_start_ns=$(python3 -c 'import time;print(time.time_ns())')
  if [[ -z "$last_reason" ]]; then
    while (( SECONDS < deadline )); do
      c1_assert_runner_alive "$id" "$root" processor || { last_reason='processor exited before drain'; break; }
      local processor_lifecycle
      processor_lifecycle=$(python3 - "$root/processor-runner-status.json" "$C1_LOADED_PID" <<'PY'
import json,pathlib,sys
r=json.loads(pathlib.Path(sys.argv[1]).read_text())
assert r.get('monitor_pid')==int(sys.argv[2]) and type(r.get('group_id')) is int and r['group_stopped'] is False
print(json.dumps({'monitor_pid':r['monitor_pid'],'group_id':r['group_id']},separators=(',',':')))
PY
      ) || { last_reason='processor lifecycle status became invalid'; break; }
      c1_json_frontiers "$id" "$root" "$evidence" "$topicid_bin" "$groupoffset_bin" || { last_reason='broker frontier observation failed'; break; }
      c1_ledger_counts "$id" "$root" "$evidence/ledger-count-current.json" || { last_reason='durable ledger observation failed'; break; }
      frontier=$(<"$evidence/frontier-current.json"); ledger=$(<"$evidence/ledger-count-current.json")
      read -r commit end < <(python3 - "$frontier" <<'PY'
import json,sys
r=json.loads(sys.argv[1]); raw=[x for x in r['frontiers'] if x['topic'].endswith('.raw')]
assert len(raw)==1 and type(raw[0].get('committed_next_offset')) is int
print(raw[0]['committed_next_offset'],raw[0]['log_end_next_offset'])
PY
      ) || { last_reason='invalid committed-frontier receipt'; break; }
      read -r physical sources < <(python3 - "$ledger" <<'PY'
import json,sys
r=json.loads(sys.argv[1]); print(r['physical_attempts'],r['distinct_sources'])
PY
      ) || { last_reason='invalid durable-ledger receipt'; break; }
      printf '{"monotonic":%.9f,"committed_next_offset":%s,"log_end_next_offset":%s,"physical_attempts":%s,"distinct_sources":%s,"processor":%s}\n' \
        "$(python3 -c 'import time;print(time.monotonic())')" "$commit" "$end" "$physical" "$sources" "$processor_lifecycle" >> "$evidence/drain-observations.jsonl"
      [[ $(stat -c %s "$evidence/drain-observations.jsonl") -le 1048576 ]] || { last_reason='drain evidence byte limit exceeded'; break; }
      if [[ "$commit" == "$end" && "$sources" -eq "$expected" && "$physical" -ge "$expected" ]]; then
        c1_stop_clients "$id" "$root" || { last_reason='task client shutdown failed after drain'; break; }
        c1_json_frontiers "$id" "$root" "$evidence" "$topicid_bin" "$groupoffset_bin" || { last_reason='final broker frontier observation failed'; break; }
        c1_ledger_counts "$id" "$root" "$evidence/ledger-count-final.json" || { last_reason='final durable ledger observation failed'; break; }
        python3 - "$evidence/frontier-current.json" "$evidence/ledger-count-final.json" "$evidence/drain-result.json" "$id" "$drain_start_ns" <<'PY' || { last_reason='final frontier or durable ledger failed verification'; break; }
import json,os,pathlib,sys,tempfile,time
front,ledger,out,task,drain_started=sys.argv[1:]
f=json.loads(pathlib.Path(front).read_text()); l=json.loads(pathlib.Path(ledger).read_text())
raw=[r for r in f['frontiers'] if r['topic']==task+'.raw']
if len(raw)!=1 or raw[0].get('committed_next_offset')!=raw[0].get('log_end_next_offset') or l.get('distinct_sources')!=1600 or l.get('physical_attempts',0)<1600:
    raise SystemExit('final C1 frontier or durable ledger does not satisfy drain')
if any(r['topic'].endswith(('.alerts','.dlq')) and r['log_end_next_offset']!=0 for r in f['frontiers']):
    raise SystemExit('unexpected C1 alert or DLQ records during fault-free calibration')
body={'version':1,'task_id':task,'drained':True,'drain_started_unix_ns':int(drain_started),'completed_unix_ns':time.time_ns(),'final_frontiers':f['frontiers'],'ledger':l}
p=pathlib.Path(out); fd,tmp=tempfile.mkstemp(prefix='.'+p.name+'.',dir=p.parent)
with os.fdopen(fd,'w') as stream: json.dump(body,stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,p)
PY
        return
      fi
      sleep 1
    done
    [[ -n "$last_reason" ]] || last_reason='bounded C1 drain deadline expired'
  fi
  python3 - "$evidence/drain-result.json" "$id" "$last_reason" <<'PY'
import json,os,pathlib,sys,tempfile,time
p=pathlib.Path(sys.argv[1]); body={'version':1,'task_id':sys.argv[2],'drained':False,'reason':sys.argv[3][:240],'recorded_unix_ns':time.time_ns()}
fd,tmp=tempfile.mkstemp(prefix='.'+p.name+'.',dir=p.parent)
with os.fdopen(fd,'w') as stream: json.dump(body,stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,p)
PY
  echo "C1 bounded drain failed: $last_reason" >&2
  return 1
}

c1_capture_evidence() {
  # Clients must already be stopped. Capture actual raw Kafka bytes first,
  # followed by the accepted two-scan quiet-point snapshot/export verifier.
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence dir required}
  local topicid_bin=${4:?topicid binary required} groupoffset_bin=${5:?groupoffset binary required}
  local rawobserver_bin=${6:?rawobserver binary required} reducer_bin=${7:?reducer binary required}
  local start_ms=${8:?window start ms required} end_ms=${9:?window end ms required}
  local source_revision=${10:?source revision required} topic
  c1_evidence_root "$id" "$root" || return
  c1_validate_evidence_binaries "$topicid_bin" "$groupoffset_bin" "$rawobserver_bin" "$reducer_bin" || return
  c1_validate_evidence_dir "$evidence" || return 2
  [[ -f "$evidence/drain-result.json" && ! -L "$evidence/drain-result.json" ]] || return 2
  python3 - "$evidence/drain-result.json" "$id" <<'PY'
import json,pathlib,sys
r=json.loads(pathlib.Path(sys.argv[1]).read_text())
if r.get('task_id')!=sys.argv[2] or r.get('drained') is not True:
    raise SystemExit('C1 evidence capture requires a successful bounded drain receipt')
PY
  [[ $? -eq 0 ]] || return 1
  [[ "$start_ms" =~ ^[0-9]{10,16}$ &&
     "$end_ms" =~ ^[0-9]{10,16}$ && "$start_ms" -lt "$end_ms" &&
     "$source_revision" =~ ^[0-9a-f]{40}$ ]] || return 2
  topic=$(<"$root/topic.txt"); [[ "$topic" == "$id.raw" ]] || return 2
  c1_capture_raw_records "$id" "$root" "$evidence" "$rawobserver_bin" > "$evidence/broker-records-validation.txt" || return 1
  c1_json_frontiers "$id" "$root" "$evidence" "$topicid_bin" "$groupoffset_bin" || return 1
  c1_bind_raw_records_to_frontier "$id" "$evidence" || return 1
  local snapshot
  snapshot=$(c1_export_snapshot "$id" "$root" "$evidence" "$topicid_bin" "$groupoffset_bin" "$start_ms" "$end_ms" "$source_revision") || return 1
  c1_run_reducer "$id" "$snapshot" "$reducer_bin" "$evidence" "$source_revision"
}

c1_capture_raw_records() {
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence dir required}
  local rawobserver_bin=${4:?rawobserver binary required} topic output
  c1_evidence_root "$id" "$root" || return
  c1_validate_binary "$rawobserver_bin" || return
  c1_validate_evidence_dir "$evidence" || return 2
  topic=$(<"$root/topic.txt"); [[ "$topic" == "$id.raw" ]] || return 2
  output="$evidence/broker-records.jsonl"
  [[ ! -e "$output" && ! -L "$output" ]] || { echo 'C1 raw broker evidence already exists' >&2; return 2; }
  # rawobserver is record/deadline bounded; this file limit also caps base64 expansion.
  # Bash reports ulimit -f in KiB here: 16384 KiB = the 16 MiB raw-evidence cap.
  (ulimit -f 16384; timeout --foreground --signal=TERM --kill-after=3 65s \
    bash -c 'source scripts/m1b_ci_kafka_auth.sh; source scripts/m1b_ci_generation_principal.sh; m1b_generation_as "$@"' \
      c1-rawobserver "$root" processor "$rawobserver_bin" localhost:29096 "$topic" 1600 > "$output" 2>"$evidence/broker-records.stderr.txt") || {
    echo 'C1 authenticated broker raw-record capture failed; partial file retained' >&2; return 1;
  }
  timeout --foreground --signal=TERM --kill-after=2 30s python3 - "$output" "$topic" "$evidence/broker-records-summary.json" <<'PY'
import base64,json,pathlib,sys
import os,tempfile
path=pathlib.Path(sys.argv[1]); topic=sys.argv[2]; size=path.stat().st_size
if size>16*1024*1024: raise SystemExit('C1 raw broker evidence exceeds 16 MiB')
seen=set(); source_bytes=0; count=0
with path.open('rb') as stream:
    for line in stream:
        if len(line)>128*1024 or not line.endswith(b'\n'): raise SystemExit('malformed or oversized raw broker row')
        try: row=json.loads(line)
        except ValueError as exc: raise SystemExit('malformed raw broker JSON row') from exc
        if set(row)!={'topic','partition','offset','payload_base64','headers_base64'} or row['topic']!=topic or row['partition']!=0 or type(row['offset']) is not int or row['offset']<0:
            raise SystemExit('raw broker record has invalid task coordinate')
        coordinate=(row['topic'],row['partition'],row['offset'])
        if coordinate in seen: raise SystemExit('duplicate raw broker coordinate')
        seen.add(coordinate)
        try:
            payload=base64.b64decode(row['payload_base64'],validate=True)
            headers=row['headers_base64']; assert isinstance(headers,dict)
            for key,value in headers.items():
                assert isinstance(key,str); base64.b64decode(value,validate=True)
        except (ValueError,TypeError,AssertionError) as exc: raise SystemExit('invalid base64 broker source or headers') from exc
        source_bytes+=len(payload); count+=1
        if source_bytes>8*1024*1024: raise SystemExit('C1 broker source bytes exceed 8 MiB')
if count!=1600: raise SystemExit(f'C1 raw broker capture count mismatch: {count}/1600')
body={'version':1,'records':count,'source_bytes':source_bytes,'evidence_bytes':size,
      'coordinates_unique':True,'topic':topic,'partition':0}
p=pathlib.Path(sys.argv[3]); fd,tmp=tempfile.mkstemp(prefix='.'+p.name+'.',dir=p.parent)
with os.fdopen(fd,'w') as stream: json.dump(body,stream,sort_keys=True); stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
os.chmod(tmp,0o600); os.replace(tmp,p)
PY
  [[ $? -eq 0 ]] || return 1
  cat "$evidence/broker-records-summary.json"
}

c1_bind_raw_records_to_frontier() {
  local id=${1:?task id required} evidence=${2:?evidence dir required}
  c1_task_validate "$id" || return
  c1_validate_evidence_dir "$evidence" || return 2
  [[ -f "$evidence/broker-records.jsonl" && ! -L "$evidence/broker-records.jsonl" &&
     -f "$evidence/frontier-current.json" && ! -L "$evidence/frontier-current.json" ]] || return 2
  python3 - "$id" "$evidence/broker-records.jsonl" "$evidence/frontier-current.json" <<'PY'
import json, pathlib, sys
task, records_path, frontier_path=sys.argv[1:]
front=json.loads(pathlib.Path(frontier_path).read_bytes())
if front.get('task_id')!=task or front.get('version')!=1:
    raise SystemExit('C1 broker frontier belongs to a different task')
raw=[row for row in front.get('frontiers',[]) if row.get('topic')==task+'.raw']
if len(raw)!=1 or raw[0].get('partition')!=0 or type(raw[0].get('log_end_next_offset')) is not int:
    raise SystemExit('C1 raw topic frontier is absent or malformed')
end=raw[0]['log_end_next_offset']
if end<0: raise SystemExit('negative C1 raw log-end offset')
with pathlib.Path(records_path).open('rb') as stream:
    for line_number,line in enumerate(stream,1):
        try: row=json.loads(line)
        except (ValueError,UnicodeError) as exc: raise SystemExit('malformed C1 broker record during frontier binding') from exc
        if (row.get('topic')!=task+'.raw' or row.get('partition')!=0 or
                type(row.get('offset')) is not int or row['offset']<0 or row['offset']>=end):
            raise SystemExit(f'C1 broker record coordinate is outside observed log end at row {line_number}')
PY
}

c1_export_snapshot() {
  local id=${1:?task id required} root=${2:?task root required} evidence=${3:?evidence dir required}
  local topicid_bin=${4:?topicid binary required} groupoffset_bin=${5:?groupoffset binary required}
  local start_ms=${6:?window start ms required} end_ms=${7:?window end ms required} source_revision=${8:?revision required}
  local topic group snapshot file_limit=2048
  c1_evidence_root "$id" "$root" || return
  c1_validate_evidence_dir "$evidence" || return 2
  c1_validate_binary "$topicid_bin" || return
  c1_validate_binary "$groupoffset_bin" || return
  [[ -f "$root/processor-runner-status.json" && ! -L "$root/processor-runner-status.json" &&
     -d "$evidence" && ! -L "$evidence" && "$start_ms" =~ ^[0-9]{10,16}$ &&
     "$end_ms" =~ ^[0-9]{10,16}$ && "$start_ms" -lt "$end_ms" && "$source_revision" =~ ^[0-9a-f]{40}$ ]] || return 2
  topic=$(<"$root/topic.txt"); group=$(<"$root/group.txt")
  [[ "$topic" == "$id.raw" && "$group" == "$id.group" ]] || return 2
  # The two scan files precede sealed chunking. Only registered C2 tasks
  # use the larger, workload-derived scan ceiling.
  if [[ "$id" == m2a2-core-c2[ab]-ci.* ]]; then
    file_limit=$(PYTHONPATH=scripts python3 -c 'from m1c_snapshot_export import CORE_C2_SCAN_BYTES; print(CORE_C2_SCAN_BYTES // 1024)') || return 1
  fi
  (ulimit -f "$file_limit" || exit; timeout --signal=TERM --kill-after=3 180s python3 scripts/m1c_broker_capture.py --task-dir "$root" --container "$id-ch" --kafka "$id-kafka" \
    --topic "$topic" --group "$group" --topicid "$topicid_bin" --groupoffset "$groupoffset_bin" \
    --processor-status "$root/processor-runner-status.json" --output "$evidence/snapshots" \
    --tenant tenant-a --start-ms "$start_ms" --end-ms "$end_ms" --source-revision "$source_revision" \
    > "$evidence/snapshot-capture.json" 2> "$evidence/snapshot-capture.stderr.txt") || { echo 'C1 sealed broker-backed snapshot capture failed; diagnostics retained' >&2; return 1; }
  snapshot=$(python3 - "$evidence/snapshot-capture.json" <<'PY'
import json,sys
r=json.load(open(sys.argv[1])); p=r.get('snapshot_dir')
assert isinstance(p,str) and p.endswith('/snapshot-'+r.get('snapshot_id',''))
print(p)
PY
  ) || return 1
  [[ "$snapshot" == "$evidence/snapshots/snapshot-"* && -d "$snapshot" && ! -L "$snapshot" ]] || return 1
  timeout --foreground --signal=TERM --kill-after=2 30s python3 scripts/m1c_snapshot_export.py verify --output "$snapshot" \
    > "$evidence/snapshot-verified.json" 2> "$evidence/snapshot-verify.stderr.txt" || return 1
  printf '%s\n' "$snapshot"
}

c1_run_reducer() {
  local id=${1:?task id required} snapshot=${2:?snapshot directory required}
  local reducer_bin=${3:?reducer binary required} evidence=${4:?evidence dir required}
  local source_revision=${5:?source revision required}
  local root="/tmp/$id"
  c1_task_validate "$id" || return
  c1_evidence_root "$id" "$root" || return
  c1_validate_binary "$reducer_bin" || return
  c1_validate_evidence_dir "$evidence" || return 2
  [[ "$snapshot" == "$evidence/snapshots/snapshot-"* && -d "$snapshot" && ! -L "$snapshot" &&
     "$source_revision" =~ ^[0-9a-f]{40}$ && ! -e "$root/rebuilds-c1" && ! -L "$root/rebuilds-c1" ]] || return 2
  (ulimit -f 8192; timeout --signal=TERM --kill-after=3 90s "$reducer_bin" --snapshot "$snapshot" \
    --output "$root/rebuilds-c1" --verifier "$PWD/scripts/m1c_snapshot_export.py" \
    --code-revision "$source_revision" > "$evidence/reducer-result-path.txt" 2> "$evidence/reducer.stderr.txt") || {
      echo 'C1 independent reducer execution failed; snapshot evidence retained' >&2; return 1;
    }
  [[ -d "$root/rebuilds-c1" && ! -L "$root/rebuilds-c1" ]] || return 1
  python3 - "$evidence" "$root/rebuilds-c1" <<'PY'
from pathlib import Path
import sys
total=0
for base in map(Path,sys.argv[1:]):
    for item in base.rglob('*'):
        if item.is_symlink(): raise SystemExit('linked C1 reducer evidence is not accepted')
        if item.is_file(): total+=item.stat().st_size
        if total>32*1024*1024: raise SystemExit('C1 capture/export evidence exceeds 32 MiB')
PY
}

c1_cleanup() {
  local id="$1" evidence="$2"
  local root="/tmp/$id" role failed=0 verify_rc=0 startup_rc=0 retention_rc=0 cap_rc=0 container_rc=0 docker_rc=0
  [[ -n "$id" && -n "$evidence" ]] || return 2
  c1_task_validate "$id" || return
  c1_prepare_evidence_dir "$evidence" || return 2
  [[ -d "$root" && ! -L "$root" && $(stat -c %u "$root") == "$(id -u)" ]] || {
    echo 'C1 primary cleanup cannot verify a missing or unowned task directory' >&2
    return 1
  }
  c1_stop_clients "$id" "$root" || failed=1
  if [[ -f "$root/sampler-identity.json" ]]; then
    c1_stop_sampler "$id" "$root" "$evidence" || failed=1
  fi
  if [[ -e "$root/startup-intent" || -L "$root/startup-intent" ]]; then
    c1_stop_startup_diagnostic "$id" "$root" || failed=1
    python3 scripts/m2a2_c1_process_cleanup.py "$root" "$evidence" "$id" --startup \
      > "$evidence/startup-process-cleanup-verification-output.txt" 2>&1 || startup_rc=$?
    c1_retain_startup_diagnostic "$id" "$root" "$evidence" || failed=1
  fi
  python3 scripts/m2a2_c1_process_cleanup.py "$root" "$evidence" "$id" \
    > "$evidence/process-cleanup-verification-output.txt" 2>&1 || verify_rc=$?
  if ((failed != 0 || verify_rc != 0 || startup_rc != 0)); then
    echo 'C1 durable host-process cleanup verification failed; preserving task resources and evidence' >&2
    return 1
  fi
  if [[ -d "$root" && ! -L "$root" ]]; then
    python3 - "$root" "$evidence" "$id" <<'PY' || retention_rc=$?
from pathlib import Path
import json, re, shutil, sys
root, evidence, task = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
secrets=[]
for path in list(root.glob('*.password')) + list((root/'creds').glob('*.password')):
    if path.is_file() and not path.is_symlink():
        value=path.read_text(errors='replace').strip()
        if value: secrets.append(value)
header=root/'api.header'
if header.is_file():
    match=re.search(r'Bearer\s+(\S+)', header.read_text(errors='replace'))
    if match: secrets.append(match.group(1))
for role in ('ingestor','processor','proxy','sampler'):
    for source in (root/f'{role}-identity.json', root/f'{role}-runner-status.json',
                   root/f'{role}-launch.json', root/f'{role}.log'):
        if source.is_file() and not source.is_symlink():
            data=source.read_bytes()
            for secret in secrets: data=data.replace(secret.encode(), b'[REDACTED]')
            data=re.sub(rb'(?i)(password\s*[=:]\s*)\S+', rb'\1[REDACTED]', data)
            if len(data) > 1_000_000: raise SystemExit(f'bounded C1 process evidence exceeded for {source.name}')
            (evidence/source.name).write_bytes(data)
for name in ('host-process-cleanup.json','host-process-registered.tsv'):
    source=root/name
    if source.is_file() and not source.is_symlink():
        data=source.read_bytes()
        if len(data) > 100_000: raise SystemExit(f'bounded C1 process evidence exceeded for {name}')
        (evidence/name).write_bytes(data)
query_error=root/'ledger-query.stderr'
if query_error.is_file() and not query_error.is_symlink():
    data=query_error.read_bytes()
    if len(data)>100_000: raise SystemExit('bounded C1 ClickHouse query diagnostics exceeded')
    (evidence/'ledger-query.stderr.txt').write_bytes(data)
rebuild=root/'rebuilds-c1'; retained=evidence/'rebuilds-c1'
if rebuild.exists():
    if rebuild.is_symlink() or not rebuild.is_dir() or retained.exists() or retained.is_symlink():
        raise SystemExit('unsafe or duplicate C1 reducer evidence path')
    size=0
    for path in rebuild.rglob('*'):
        if path.is_symlink(): raise SystemExit('linked C1 reducer output refused during retention')
        if path.is_file():
            size+=path.stat().st_size
            if size>32*1024*1024: raise SystemExit('C1 reducer evidence exceeds 32 MiB')
    shutil.copytree(rebuild,retained)
    if sum(p.stat().st_size for p in retained.rglob('*') if p.is_file())!=size:
        raise SystemExit('C1 reducer evidence retention mismatch')
PY
    if ((retention_rc != 0)); then
      echo 'C1 cleanup evidence copy failed' >&2
      [[ "$id" == m2a2-core-*-ci.* ]] || return 1
    fi
    python3 - "$evidence" >/dev/null <<'PY' || cap_rc=$?
from pathlib import Path
import sys
root=Path(sys.argv[1]); total=0
for item in root.rglob('*'):
    if item.is_symlink(): raise SystemExit('linked C1 retained evidence is not accepted')
    if item.is_file():
        total+=item.stat().st_size
        if total>32*1024*1024: raise SystemExit('C1 retained evidence exceeds 32 MiB')
print(total)
PY
    if ((cap_rc != 0)); then
      echo 'C1 evidence retention verification failed' >&2
      [[ "$id" == m2a2-core-*-ci.* ]] || return 1
    fi
  fi
  # Stop each exact task-labelled container, retain its pre/post state and
  # verify removal before the shared helper removes volumes and the task root.
  python3 scripts/m2a2_c1_container_cleanup.py "$id" "$evidence" || container_rc=$?
  if ((container_rc != 0)); then
    echo 'C1 container lifecycle or removal remains unverified' >&2
    [[ "$id" == m2a2-core-*-ci.* ]] || return 1
  fi
  if ((retention_rc != 0)); then
    # Keep the source diagnostics available if their copy failed.
    bash scripts/m1b_ci_cleanup.sh "$id" "$evidence" --keep-task-root || docker_rc=$?
  else
    bash scripts/m1b_ci_cleanup.sh "$id" "$evidence" || docker_rc=$?
  fi
  ((retention_rc == 0 && cap_rc == 0 && container_rc == 0 && docker_rc == 0))
}

c1_fallback_cleanup() {
  local id="$1" evidence="$2" root
  [[ -n "$id" && -n "$evidence" ]] || return 2
  c1_task_validate "$id" || return
  root="/tmp/$id"
  if [[ -e "$root" || -L "$root" ]]; then
    c1_cleanup "$id" "$evidence"
  else
    bash scripts/m1b_ci_cleanup.sh "$id" "$evidence"
  fi
}
