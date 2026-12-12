#!/usr/bin/env bash
# Called only after authenticated Kafka and ClickHouse readiness succeeds.
set -euo pipefail
kafka=${1:?Kafka container required}
ch=${2:?ClickHouse container required}
evidence=${3:?evidence directory required}
mkdir -p "$evidence"
out="$evidence/access-assertions.txt"
: > "$out"
check() {
  local label=$1 rc; shift
  if "$@" >/dev/null 2>&1; then
    printf '%s=PASS\n' "$label" >> "$out"
  else
    rc=$?
    printf '%s=FAIL exit=%s\n' "$label" "$rc" | tee -a "$out" >&2
    return 1
  fi
}

# Record identity and permission metadata, never credential contents.
docker exec "$kafka" sh -c 'printf "exec_uid=%s exec_gid=%s\n" "$(id -u)" "$(id -g)"; stat -c "credential_uid=%u credential_gid=%g credential_mode=%a" /task/creds/kafka_server_jaas.conf /task/creds/admin.properties; stat -c "data_uid=%u data_gid=%g data_mode=%a" /var/lib/kafka/data' > "$evidence/kafka-access.txt" || { echo 'kafka_metadata=FAIL' >> "$out"; exit 1; }
check kafka_uid docker exec "$kafka" sh -c 'test "$(id -u)" -eq 1000'
check kafka_gid docker exec "$kafka" sh -c 'test "$(id -g)" -eq 1000'
check kafka_jaas_read docker exec "$kafka" sh -c 'test -r /task/creds/kafka_server_jaas.conf'
check kafka_admin_read docker exec "$kafka" sh -c 'test -r /task/creds/admin.properties'
check kafka_jaas_group docker exec "$kafka" sh -c 'test "$(stat -c %g /task/creds/kafka_server_jaas.conf)" -eq 1000'
check kafka_jaas_mode docker exec "$kafka" sh -c 'test "$(stat -c %a /task/creds/kafka_server_jaas.conf)" -eq 640'
check kafka_storage_write docker exec "$kafka" sh -c 'test -w /var/lib/kafka/data'

# Docker exec may start a root shell even when entrypoint drops privileges.
# Identify the actual server by its process name; exclude the entrypoint and
# optional clickhouse-watchdog. The server UID/GID are from its /proc/status.
docker exec "$ch" sh -c '
  echo "exec_uid=$(id -u) exec_gid=$(id -g)"
  stat -c "data_uid=%u data_gid=%g data_mode=%a" /var/lib/clickhouse
  for proc in /proc/[0-9]*; do
    [ -r "$proc/comm" ] && [ -r "$proc/status" ] || continue
    comm=$(cat "$proc/comm")
    case "$comm" in clickhouse-serv*) ;; *) continue ;; esac
    uid=$(awk '\''$1 == "Uid:" {print $2}'\'' "$proc/status")
    gid=$(awk '\''$1 == "Gid:" {print $2}'\'' "$proc/status")
    printf "server_pid=%s uid=%s gid=%s comm=%s\n" "${proc##*/}" "$uid" "$gid" "$comm"
  done
' > "$evidence/clickhouse-access.txt" || { echo 'clickhouse_process_census=FAIL' >> "$out"; exit 1; }
service=$(python3 - "$evidence/clickhouse-access.txt" <<'PY'
import re, sys
lines = open(sys.argv[1]).read().splitlines()
servers = [re.fullmatch(r'server_pid=\d+ uid=(\d+) gid=(\d+) comm=clickhouse-serv\S*', line) for line in lines if line.startswith('server_pid=')]
if not servers or any(m is None for m in servers):
    sys.exit('no identifiable ClickHouse server process')
identities = {(int(m[1]), int(m[2])) for m in servers}
if len(identities) != 1 or any(uid == 0 or gid == 0 for uid, gid in identities):
    sys.exit('ClickHouse server has root or inconsistent service identity')
uid, gid = identities.pop()
print(f'{uid}:{gid}')
PY
) || { echo 'clickhouse_server_nonroot=FAIL' >> "$out"; exit 1; }
echo 'clickhouse_server_nonroot=PASS' >> "$out"
check clickhouse_service_storage_write docker exec --user "$service" "$ch" sh -c 'test -w /var/lib/clickhouse'

# This tests the running server's authenticated storage path, beyond directory
# permissions. The table lives only in this disposable container/volume.
client=(docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only)
check clickhouse_authenticated_create "${client[@]}" --query 'CREATE TABLE m1b_smoke_probe (id UInt8) ENGINE = MergeTree ORDER BY id'
check clickhouse_authenticated_insert "${client[@]}" --query 'INSERT INTO m1b_smoke_probe VALUES (1)'
if "${client[@]}" --query 'SELECT id FROM m1b_smoke_probe' > "$evidence/clickhouse-read.txt" 2>/dev/null && [ "$(tr -d '\r\n' < "$evidence/clickhouse-read.txt")" = 1 ]; then
  echo 'clickhouse_authenticated_read=PASS' >> "$out"
else
  echo 'clickhouse_authenticated_read=FAIL' | tee -a "$out" >&2
  exit 1
fi
check clickhouse_authenticated_drop "${client[@]}" --query 'DROP TABLE m1b_smoke_probe'
