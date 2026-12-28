#!/usr/bin/env bash
set -euo pipefail
# Isolated, networkless ClickHouse 24.3 C2 fixture. No broker or processor claim.
evidence_dir=${1:?evidence directory required}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1c-snapshot-ci.XXXXXX)
task_id=${task_dir##*/}
container="$task_id-ch"
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
cleanup() {
  local fixture_rc=$? cleanup_rc=0
  if [[ "$fixture_rc" -ne 0 && -d "$task_dir/exports" ]]; then
    mkdir -p "$evidence_dir/failed-captures"
    if ! find "$task_dir/exports" -mindepth 2 -maxdepth 2 -name failure.json -type f -print0 |
      while IFS= read -r -d '' failure; do
        parent=${failure%/failure.json}
        cp -- "$failure" "$evidence_dir/failed-captures/${parent##*/}.json"
      done; then cleanup_rc=1; fi
  fi
  if [[ "$fixture_rc" -ne 0 ]] && docker inspect "$container" >/dev/null 2>&1; then
    docker logs --tail 500 "$container" > "$task_dir/ch-error.log" 2>&1 || true
    python3 - "$task_dir/ch-error.log" "$task_dir/admin.password" "$evidence_dir/clickhouse-error-sanitized.txt" <<'PY' || true
from pathlib import Path
import re, sys
log = Path(sys.argv[1]).read_text(errors='replace')
secret = Path(sys.argv[2]).read_text().strip() if Path(sys.argv[2]).exists() else ''
if secret:
    log = log.replace(secret, '[REDACTED]')
log = re.sub(r'(?i)(password\s*[=:]\s*)\S+', r'\1[REDACTED]', log)
Path(sys.argv[3]).write_text(log[:100_000])
PY
  fi
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir" || cleanup_rc=$?
  # ClickHouse server diagnostics may include query text. Upload only the
  # explicit bounded, sanitized assertions and task resource measurements.
  rm -f -- "$evidence_dir/$container-final.log"
  printf 'fixture_exit=%s cleanup_exit=%s\n' "$fixture_rc" "$cleanup_rc" > "$evidence_dir/exits.txt"
  if [[ "$fixture_rc" -ne 0 || "$cleanup_rc" -ne 0 ]]; then return 1; fi
}
trap cleanup EXIT
python3 scripts/resource_preflight.py clickhouse-local > "$evidence_dir/preflight.json"
umask 077
python3 - "$task_dir" <<'PY'
from pathlib import Path
import secrets, sys
root = Path(sys.argv[1])
password = secrets.token_urlsafe(24)
(root / 'admin.password').write_text(password + '\n')
(root / 'ch.env').write_text('CLICKHOUSE_USER=m1c\nCLICKHOUSE_PASSWORD=' + password +
                             '\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\n')
PY
docker volume create --label "m1c.task=$task_id" "$task_id-ch-data" >/dev/null
docker run -d --label "m1c.task=$task_id" --name "$container" --network none \
  --memory=1g --memory-swap=1g --cpus=1 --pids-limit=256 \
  --mount "type=volume,src=$task_id-ch-data,dst=/var/lib/clickhouse" \
  --mount "type=bind,src=$task_dir,dst=/task/m1c,readonly" \
  --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1c.xml,readonly" \
  --env-file "$task_dir/ch.env" clickhouse/clickhouse-server:24.3-alpine >/dev/null
client() {
  docker exec -i "$container" sh -c '
    export CLICKHOUSE_PASSWORD="$(cat /task/m1c/admin.password)"
    exec clickhouse-client --user m1c "$@"
  ' sh "$@"
}
ready=0
for _ in $(seq 1 60); do
  if client --query 'SELECT 1' >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[[ "$ready" -eq 1 ]] || { echo 'ClickHouse readiness timed out' >&2; exit 1; }
client --multiquery < infra/clickhouse/schema.sql
python3 scripts/m1c_snapshot_fixture.py seed "$task_dir"
columns='attempt_row_id,tenant_id,logical_key,identity_kind,event_id,semantic_fingerprint,payload_hash,schema_version,source_topic,source_generation,generation_known,source_partition,source_offset,event_ts_ms,ingestion_ts_ms,name,value,unit,host,tags,payload_json'
client --query "INSERT INTO observability.metric_event_attempts_v2 ($columns) FORMAT JSONEachRow" < "$task_dir/initial.jsonl"
root="$task_dir/exports"
capture() {
  python3 scripts/m1c_snapshot_export.py capture --output "$root" \
    --task-dir "$task_dir" --container "$container" \
    --password-path-in-container /task/m1c/admin.password \
    --tenant tenant-a --tenant tenant-b --start-ms 0 --end-ms 3600000 \
    --source-revision "$(git rev-parse HEAD)"
}
capture > "$task_dir/first.json"
first=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["snapshot_dir"])' "$task_dir/first.json")
python3 scripts/m1c_snapshot_export.py verify --output "$first" > "$evidence_dir/first-verification.json"
client --query "INSERT INTO observability.metric_event_attempts_v2 ($columns) FORMAT JSONEachRow" < "$task_dir/late.jsonl"
capture > "$task_dir/second.json"
second=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["snapshot_dir"])' "$task_dir/second.json")
python3 scripts/m1c_snapshot_export.py verify --output "$first" > "$evidence_dir/first-after-late-verification.json"
python3 scripts/m1c_snapshot_export.py verify --output "$second" > "$evidence_dir/second-verification.json"
python3 scripts/m1c_snapshot_fixture.py validate "$first" "$second" "$evidence_dir/reconciliation.json"
[[ "$(client --query 'SELECT count() FROM observability.metric_event_attempts_v2')" == 7 ]]
mkdir -p "$evidence_dir/sealed"
cp -a -- "$first" "$second" "$evidence_dir/sealed/"
python3 scripts/m1c_snapshot_export.py verify --output "$evidence_dir/sealed/${first##*/}" > "$evidence_dir/retained-first-verification.json"
python3 scripts/m1c_snapshot_export.py verify --output "$evidence_dir/sealed/${second##*/}" > "$evidence_dir/retained-second-verification.json"
printf 'pinned_clickhouse=24.3 physical_attempts=7 independent_oracle=PASS old_snapshot_immutable=PASS\n' > "$evidence_dir/assertions.txt"
