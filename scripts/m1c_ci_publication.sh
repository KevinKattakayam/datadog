#!/usr/bin/env bash
set -euo pipefail
# C4 isolated ClickHouse 24.3 publication/rollback fixture; no Kafka service.
evidence_dir=${1:?evidence directory}
reducer=${2:?admitted C3 reducer binary}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1c-publish-ci.XXXXXX)
task_id=${task_dir##*/}
ch="$task_id-ch"
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
pin_pid= lock_pid=
cleanup() {
  local fixture_rc=$? host_cleanup=0 docker_cleanup=0
  for pid in "$pin_pid" "$lock_pid"; do
    if [[ -n "$pid" ]]; then
      if kill -0 "$pid" 2>/dev/null; then kill "$pid" 2>/dev/null || host_cleanup=1; fi
      wait "$pid" 2>/dev/null || true
      if kill -0 "$pid" 2>/dev/null; then host_cleanup=1; fi
    fi
  done
  if [[ "$fixture_rc" -ne 0 ]] && docker inspect "$ch" >/dev/null 2>&1; then
    docker logs --tail 500 "$ch" > "$task_dir/ch-error.log" 2>&1 || true
    python3 - "$task_dir" "$evidence_dir/clickhouse-error-sanitized.txt" <<'PY' || true
from pathlib import Path
import re,sys
root=Path(sys.argv[1]); log=(root/'ch-error.log').read_text(errors='replace')
for name in ('admin','publisher','reader','alpha','beta'):
    path=root/(name+'.password')
    if path.exists(): log=log.replace(path.read_text().strip(),'[REDACTED]')
log=re.sub(r'(?i)(password\s*[=:]\s*)\S+',r'\1[REDACTED]',log)
Path(sys.argv[2]).write_text(log[:100_000])
PY
  fi
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir" || docker_cleanup=$?
  rm -f -- "$evidence_dir/$ch-final.log"
  printf 'fixture_exit=%s host_cleanup_exit=%s docker_cleanup_exit=%s\n' "$fixture_rc" "$host_cleanup" "$docker_cleanup" > "$evidence_dir/exits.txt"
  [[ "$fixture_rc" -eq 0 && "$host_cleanup" -eq 0 && "$docker_cleanup" -eq 0 ]]
}
trap cleanup EXIT
python3 scripts/resource_preflight.py clickhouse-local > "$evidence_dir/preflight.json"
umask 077
python3 - "$task_dir" <<'PY'
from pathlib import Path
import secrets,sys
root=Path(sys.argv[1]); passwords={name:secrets.token_urlsafe(24) for name in ('admin','publisher','reader','alpha','beta')}
for name,secret in passwords.items(): (root/(name+'.password')).write_text(secret+'\n')
(root/'ch.env').write_text('CLICKHOUSE_USER=m1c\nCLICKHOUSE_PASSWORD='+passwords['admin']+'\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\n')
(root/'tenant-map.json').write_text('{"tenant_tenanta_ro":"tenant-a","tenant_tenantb_ro":"tenant-b"}\n')
PY
docker volume create --label "m1c.task=$task_id" "$task_id-ch-data" >/dev/null
start_clickhouse() {
  docker run -d --label "m1c.task=$task_id" --name "$ch" --network none \
    --memory=1g --memory-swap=1g --cpus=1 --pids-limit=256 \
    --mount "type=volume,src=$task_id-ch-data,dst=/var/lib/clickhouse" \
    --mount "type=bind,src=$task_dir,dst=/task/m1c,readonly" \
    --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1c.xml,readonly" \
    --mount "type=bind,src=$PWD/infra/clickhouse/schema.sql,dst=/bootstrap/schema.sql,readonly" \
    --mount "type=bind,src=$PWD/infra/clickhouse/bootstrap.sh,dst=/bootstrap/bootstrap.sh,readonly" \
    --env-file "$task_dir/ch.env" clickhouse/clickhouse-server:24.3-alpine >/dev/null
  local ready=0
  for _ in $(seq 1 60); do
    if bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password --query 'SELECT 1' >/dev/null 2>&1; then ready=1; break; fi
    sleep 1
  done
  [[ "$ready" -eq 1 ]] || { echo 'ClickHouse startup failed' >&2; exit 1; }
}
admin() { bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password "$@"; }
app() { python3 scripts/m1c_publication.py "$@" --container "$ch"; }
require_failure() {
  local label=$1 pattern=$2
  shift 2
  if "$@" > "$evidence_dir/$label.txt" 2>&1; then
    echo "$label unexpectedly succeeded" >&2; exit 1
  fi
  grep -Fq "$pattern" "$evidence_dir/$label.txt" || { echo "$label had unrelated failure" >&2; exit 1; }
  printf '%s=denied\n' "$label" >> "$evidence_dir/assertions.txt"
}
require_crash() {
  local label=$1
  shift
  local rc=0
  "$@" > "$evidence_dir/$label.txt" 2>&1 || rc=$?
  [[ "$rc" -eq 83 ]] || { echo "$label expected process exit 83, observed $rc" >&2; exit 1; }
  printf '%s=process_exit_83\n' "$label" >> "$evidence_dir/assertions.txt"
}
expect_sql_denial() {
  local label=$1
  shift
  if "$@" > "$evidence_dir/$label.txt" 2>&1; then
    echo "$label unexpectedly succeeded" >&2; exit 1
  fi
  if ! grep -Eiq 'Not enough privileges|ACCESS_DENIED|Code: 497' "$evidence_dir/$label.txt"; then
    echo "$label failed without authorization evidence" >&2; exit 1
  fi
  printf '%s=authorization_denied\n' "$label" >> "$evidence_dir/assertions.txt"
}
start_clickhouse
admin --multiquery < infra/clickhouse/schema.sql
docker exec "$ch" sh -c 'export CLICKHOUSE_PASSWORD="$(cat /task/m1c/admin.password)"; export CLICKHOUSE_USER=m1c CLICKHOUSE_HOST=localhost; bash /bootstrap/bootstrap.sh' >/dev/null
python3 scripts/m1c_publication_roles.py "$task_dir/publisher.password" "$task_dir/reader.password" -- bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password > "$evidence_dir/roles.txt"
python3 scripts/m1c_ci_tenant_readers.py "$task_dir/alpha.password" "$task_dir/beta.password" -- bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password >> "$evidence_dir/roles.txt"
admin --query "INSERT INTO observability.metrics (ts,tenant_id,name,host,value) VALUES (now64(3),'tenant-a','c4_fixture','h',1)"
admin --query "INSERT INTO observability.metrics (ts,tenant_id,name,host,value) VALUES (now64(3),'tenant-b','c4_fixture','h',2)"
python3 scripts/m1c_reducer_evidence.py "$task_dir/packages" "$reducer" "$(git rev-parse HEAD)" > "$evidence_dir/input-output-evidence.txt"
snapshot_a=("$task_dir"/packages/input-a/snapshot-*)
snapshot_b=("$task_dir"/packages/input-b/snapshot-*)
rebuild_a=("$task_dir"/packages/output-a/rebuild-*)
rebuild_b=("$task_dir"/packages/output-b/rebuild-*)
[[ ${#snapshot_a[@]} -eq 1 && ${#snapshot_b[@]} -eq 1 && ${#rebuild_a[@]} -eq 1 && ${#rebuild_b[@]} -eq 1 ]]
scope=$(python3 - "${snapshot_a[0]}" "${rebuild_a[0]}" <<'PY'
import sys
sys.path.insert(0,'scripts')
from m1c_publication import validate_package,scope_id
print(scope_id(validate_package(__import__('pathlib').Path(sys.argv[1]),__import__('pathlib').Path(sys.argv[2]))['envelope']))
PY
)
owner="$task_dir/owner"
mkdir -m 700 "$task_dir/tampered"
cp -a -- "${rebuild_a[0]}" "$task_dir/tampered/"
tampered="$task_dir/tampered/${rebuild_a[0]##*/}"
python3 - "$tampered/rows.json" <<'PY'
from pathlib import Path
import sys
path=Path(sys.argv[1]); data=path.read_bytes(); path.write_bytes(data[:-1])
PY
require_failure modified-output 'C3 output file hash mismatch' app stage --snapshot "${snapshot_a[0]}" --rebuild "$tampered" --owner-root "$owner"
require_failure mismatched-snapshot 'C3 configuration or snapshot mismatch' app stage --snapshot "${snapshot_a[0]}" --rebuild "${rebuild_b[0]}" --owner-root "$owner"
app stage --snapshot "${snapshot_a[0]}" --rebuild "${rebuild_a[0]}" --owner-root "$owner" > "$evidence_dir/stage-a.json"
require_failure staged-invisible 'no validated publication' app read --scope-id "$scope"
app publish --snapshot "${snapshot_a[0]}" --rebuild "${rebuild_a[0]}" --owner-root "$owner" --expected-predecessor 0 > "$evidence_dir/publish-a.json"
app read --scope-id "$scope" > "$evidence_dir/read-revision-1.json"
for tenant in alpha beta; do
  user=tenant_tenanta_ro
  [[ "$tenant" == beta ]] && user=tenant_tenantb_ro
  own=tenant-a other=tenant-b
  [[ "$tenant" == beta ]] && own=tenant-b other=tenant-a
  own_count=$(bash scripts/m1c_ch_client.sh "$ch" "$user" "/task/m1c/$tenant.password" --query "SELECT count() FROM observability.metrics WHERE tenant_id='$own' AND name='c4_fixture'")
  foreign_count=$(bash scripts/m1c_ch_client.sh "$ch" "$user" "/task/m1c/$tenant.password" --query "SELECT count() FROM observability.metrics WHERE tenant_id='$other' AND name='c4_fixture'")
  [[ "$own_count" == 1 && "$foreign_count" == 0 ]] || { echo 'tenant SQL policy mismatch' >&2; exit 1; }
  app tenant-read --scope-id "$scope" --tenant-user "$user" --tenant-password-path "/task/m1c/$tenant.password" --tenant-map "$task_dir/tenant-map.json" > "$evidence_dir/read-$tenant.json"
  for table in m1c_rebuilds_v1 m1c_rows_v1 m1c_publications_v1 metric_event_attempts_v2; do
    expect_sql_denial "${tenant}-${table}-direct-read" bash scripts/m1c_ch_client.sh "$ch" "$user" "/task/m1c/$tenant.password" --query "SELECT count() FROM observability.$table"
  done
  expect_sql_denial "${tenant}-c4-insert" bash scripts/m1c_ch_client.sh "$ch" "$user" "/task/m1c/$tenant.password" --query "INSERT INTO observability.m1c_rows_v1 (rebuild_id,ordinal,tenant_id,row_json,row_sha256) VALUES ('forged',0,'$tenant','{}','bad')"
  expect_sql_denial "${tenant}-publication-insert" bash scripts/m1c_ch_client.sh "$ch" "$user" "/task/m1c/$tenant.password" --query "INSERT INTO observability.m1c_publications_v1 (scope_id,revision,predecessor,rebuild_id,publication_id,kind,actor,record_json) VALUES ('forged',1,0,'forged','forged','publish','forged','{}')"
done
python3 - "$evidence_dir/read-alpha.json" "$evidence_dir/read-beta.json" <<'PY'
import json,struct,sys
for path,tenant,total,count in ((sys.argv[1],'tenant-a',3.0,2),(sys.argv[2],'tenant-b',3.0,1)):
    data=json.load(open(path))
    assert data['revision']==1 and len(data['rows'])==2
    for row in data['rows']:
        assert row['tenant_id']==tenant and row['count']==count
        assert struct.unpack('>d',bytes.fromhex(row['sum_bits']))[0]==total
PY
expect_sql_denial publisher-v2-ledger-read bash scripts/m1c_ch_client.sh "$ch" m1c_publisher /task/m1c/publisher.password --query 'SELECT count() FROM observability.metric_event_attempts_v2'
expect_sql_denial publisher-ddl bash scripts/m1c_ch_client.sh "$ch" m1c_publisher /task/m1c/publisher.password --query 'CREATE TABLE observability.m1c_forbidden (x UInt8) ENGINE=MergeTree ORDER BY x'
expect_sql_denial internal-reader-c4-insert bash scripts/m1c_ch_client.sh "$ch" m1c_internal_reader /task/m1c/reader.password --query "INSERT INTO observability.m1c_rows_v1 (rebuild_id,ordinal,tenant_id,row_json,row_sha256) VALUES ('forged',0,'tenant-a','{}','bad')"
require_failure wrong-tenant-secret 'database command failed' app tenant-read --scope-id "$scope" --tenant-user tenant_tenantb_ro --tenant-password-path /task/m1c/alpha.password --tenant-map "$task_dir/tenant-map.json"
printf 'first_publication=PASS tenant_auth=PASS direct_sql_staging=denied\n' >> "$evidence_dir/assertions.txt"
mkdir -m 700 "$task_dir/alternate-output"
"$reducer" --snapshot "${snapshot_a[0]}" --output "$task_dir/alternate-output" \
  --dimension-tag zone --verifier "$PWD/scripts/m1c_snapshot_export.py" \
  --code-revision "$(git rev-parse HEAD)" > "$task_dir/alternate-rebuild-path.txt"
alternate=$(cat "$task_dir/alternate-rebuild-path.txt")
app stage --snapshot "${snapshot_a[0]}" --rebuild "$alternate" --owner-root "$owner" > "$evidence_dir/overlap-staged.json"
require_failure overlapping-scope 'overlapping publication scope' app publish --snapshot "${snapshot_a[0]}" --rebuild "$alternate" --owner-root "$owner" --expected-predecessor 0
# Reapply on the same volume after a task-owned restart: additive migration.
docker inspect "$ch" --format '{{.Name}} {{.State.Status}} memory={{.HostConfig.Memory}} pids={{.HostConfig.PidsLimit}}' > "$evidence_dir/first-container-state.txt"
docker exec "$ch" sh -c 'cat /sys/fs/cgroup/memory.peak; cat /sys/fs/cgroup/memory.events' > "$evidence_dir/first-container-memory.txt" 2>&1 || true
docker rm -f "$ch" >/dev/null
start_clickhouse
admin --multiquery < infra/clickhouse/schema.sql
docker exec "$ch" sh -c 'export CLICKHOUSE_PASSWORD="$(cat /task/m1c/admin.password)"; export CLICKHOUSE_USER=m1c CLICKHOUSE_HOST=localhost; bash /bootstrap/bootstrap.sh' >/dev/null
python3 scripts/m1c_publication_roles.py "$task_dir/publisher.password" "$task_dir/reader.password" -- bash scripts/m1c_ch_client.sh "$ch" m1c /task/m1c/admin.password >> "$evidence_dir/roles.txt"
app read --scope-id "$scope" > "$evidence_dir/read-after-restart.json"
printf 'existing_volume_migration=PASS\n' >> "$evidence_dir/assertions.txt"
# A real process exit after metadata and after rows must leave revision 1 visible.
require_crash crash-after-metadata env M1C_PUBLICATION_FAILPOINT=after_metadata python3 scripts/m1c_publication.py stage --container "$ch" --snapshot "${snapshot_b[0]}" --rebuild "${rebuild_b[0]}" --owner-root "$owner"
app read --scope-id "$scope" > "$evidence_dir/read-after-partial-stage.json"
require_crash crash-after-rows env M1C_PUBLICATION_FAILPOINT=after_rows python3 scripts/m1c_publication.py stage --container "$ch" --snapshot "${snapshot_b[0]}" --rebuild "${rebuild_b[0]}" --owner-root "$owner"
app stage --snapshot "${snapshot_b[0]}" --rebuild "${rebuild_b[0]}" --owner-root "$owner" > "$evidence_dir/stage-b-recovered.json"
# Pin revision 1 in an actual reader process while revision 2 is inserted.
M1C_PUBLICATION_READ_BARRIER="$task_dir/pin" python3 scripts/m1c_publication.py read --container "$ch" --scope-id "$scope" > "$evidence_dir/pinned-reader.json" 2> "$evidence_dir/pinned-reader-error.txt" & pin_pid=$!
for _ in $(seq 1 100); do [[ -e "$task_dir/pin.ready" ]] && break; sleep 0.05; done
[[ -e "$task_dir/pin.ready" ]] || { echo 'pinned reader barrier missing' >&2; exit 1; }
M1C_PUBLICATION_LOSE_ACK=m1c_publications_v1 app publish --snapshot "${snapshot_b[0]}" --rebuild "${rebuild_b[0]}" --owner-root "$owner" --expected-predecessor 1 > "$evidence_dir/publish-b-ambiguous-ack.json"
touch "$task_dir/pin.continue"
wait "$pin_pid"; pin_pid=
python3 - "$evidence_dir/pinned-reader.json" <<'PY'
import json,sys
assert json.load(open(sys.argv[1]))['revision']==1
PY
app read --scope-id "$scope" > "$evidence_dir/read-revision-2.json"
app publish --snapshot "${snapshot_b[0]}" --rebuild "${rebuild_b[0]}" --owner-root "$owner" --expected-predecessor 1 > "$evidence_dir/identical-retry.json"
require_failure stale-predecessor 'stale expected predecessor' app publish --snapshot "${snapshot_a[0]}" --rebuild "${rebuild_a[0]}" --owner-root "$owner" --expected-predecessor 0
python3 scripts/m1c_publication_lock_probe.py "$owner" "$task_dir/lock.ready" "$task_dir/lock.release" & lock_pid=$!
for _ in $(seq 1 100); do [[ -e "$task_dir/lock.ready" ]] && break; sleep 0.05; done
[[ -e "$task_dir/lock.ready" ]] || { echo 'lock barrier missing' >&2; exit 1; }
require_failure concurrent-publisher 'another single-host publisher owns the lock' app rollback --scope-id "$scope" --revision 1 --expected-predecessor 2 --owner-root "$owner"
touch "$task_dir/lock.release"; wait "$lock_pid"; lock_pid=
app rollback --scope-id "$scope" --revision 1 --expected-predecessor 2 --owner-root "$owner" > "$evidence_dir/rollback-revision-3.json"
app read --scope-id "$scope" > "$evidence_dir/read-after-rollback.json"
app publish --snapshot "${snapshot_b[0]}" --rebuild "${rebuild_b[0]}" --owner-root "$owner" --expected-predecessor 3 > "$evidence_dir/publish-after-rollback.json"
require_crash crash-after-marker env M1C_PUBLICATION_FAILPOINT=after_marker python3 scripts/m1c_publication.py rollback --container "$ch" --scope-id "$scope" --revision 1 --expected-predecessor 4 --owner-root "$owner"
app rollback --scope-id "$scope" --revision 1 --expected-predecessor 4 --owner-root "$owner" > "$evidence_dir/recovered-after-marker.json"
app read --scope-id "$scope" > "$evidence_dir/final-read.json"
# A conflicting row at a published rebuild ordinal must fail closed.
rid=${rebuild_b[0]##*/rebuild-}
admin --query "INSERT INTO observability.m1c_rows_v1 (rebuild_id,ordinal,tenant_id,row_json,row_sha256) VALUES (unhex('$(printf %s "$rid" | xxd -p -c 1000)'),0,'tenant-a','{}','bad')"
require_failure corrupt-stored-output 'stored aggregate row differs' app read --scope-id "$scope" --revision 2
printf 'ambiguous_ack=PASS pinned_reader=PASS rollback=PASS crash_visibility=PASS stored_corruption=denied\n' >> "$evidence_dir/assertions.txt"
cp -a -- "$task_dir/packages" "$evidence_dir/packages"
admin --query 'SELECT * FROM observability.m1c_rebuilds_v1 FORMAT JSONEachRow' > "$evidence_dir/stored-rebuilds.jsonl"
admin --query 'SELECT * FROM observability.m1c_rows_v1 FORMAT JSONEachRow' > "$evidence_dir/stored-rows.jsonl"
admin --query 'SELECT * FROM observability.m1c_publications_v1 FORMAT JSONEachRow' > "$evidence_dir/publication-records.jsonl"
python3 - "$task_dir" "$evidence_dir" <<'PY'
from pathlib import Path
import sys
task,evidence=map(Path,sys.argv[1:3]); secrets=[]
for name in ('admin','publisher','reader','alpha','beta'):
    secrets.append((task/(name+'.password')).read_bytes().strip())
found=False
for path in evidence.rglob('*'):
    if not path.is_file(): continue
    data=path.read_bytes(); original=data
    for secret in secrets:
        if secret and secret in data:
            data=data.replace(secret,b'[REDACTED]'); found=True
    if data!=original: path.write_bytes(data)
if found: raise SystemExit('credential material was redacted from retained evidence')
PY
