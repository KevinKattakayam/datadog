#!/usr/bin/env bash
set -euo pipefail
source scripts/m1b_ci_kafka_auth.sh

evidence_dir=${1:?evidence directory required}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1b-smoke-ci.XXXXXX)
task_id=${task_dir##*/}
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
kafka="$task_id-kafka"
ch="$task_id-ch"
network="$task_id-net"
cleanup() {
  local prior=$? result=0
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir" || result=1
  if [ "$result" -eq 0 ]; then
    for resource in "$kafka" "$ch"; do
      if [ -n "$(docker ps -aq --filter "name=^/${resource}$" --filter "label=m1b.task=$task_id")" ]; then result=1; fi
    done
    for resource in "$task_id-kafka-data" "$task_id-ch-data"; do
      if docker volume inspect "$resource" >/dev/null 2>&1; then result=1; fi
    done
    if docker network inspect "$network" >/dev/null 2>&1; then result=1; fi
  fi
  printf 'fixture_exit=%s cleanup_exit=%s\n' "$prior" "$result" > "$evidence_dir/outcome.txt"
  [ "$result" -eq 0 ] || { echo 'task-owned cleanup failed' >&2; exit 1; }
  exit "$prior"
}
trap cleanup EXIT

python3 scripts/resource_preflight.py m1b-ack-small > "$evidence_dir/preflight.json"
docker network create --label "m1b.task=$task_id" "$network" >/dev/null
docker volume create --label "m1b.task=$task_id" "$task_id-ch-data" >/dev/null
m1b_auth_prepare "$task_dir"
docker run -d --label "m1b.task=$task_id" --name "$ch" --network "$network" --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 --mount "type=volume,src=$task_id-ch-data,dst=/var/lib/clickhouse" --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1b.xml,readonly" -e CLICKHOUSE_USER=m1b -e CLICKHOUSE_PASSWORD=m1b_local_only -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.3-alpine >/dev/null
m1b_auth_start_broker "$kafka" "$network" "$task_dir" 29096 29096
m1b_wait_ready "$kafka" "$ch" "$evidence_dir/readiness.txt"

docker exec "$kafka" sh -c 'test "$(id -u)" -eq 1000 && test "$(id -g)" -eq 1000 && test -r /task/creds/kafka_server_jaas.conf && test -r /task/creds/admin.properties && test "$(stat -c %g /task/creds/kafka_server_jaas.conf)" -eq 1000 && test "$(stat -c %a /task/creds/kafka_server_jaas.conf)" -eq 640 && test -w /var/lib/kafka/data' \
  > "$evidence_dir/kafka-access.txt" 2>&1
docker exec "$ch" sh -c 'test "$(id -u)" -ne 0 && test -w /var/lib/clickhouse' \
  > "$evidence_dir/clickhouse-access.txt" 2>&1
docker exec "$kafka" stat -c '%u:%g %a' /task/creds/kafka_server_jaas.conf /task/creds/admin.properties \
  > "$evidence_dir/credential-metadata.txt"
grep -q '^' "$evidence_dir/readiness.txt"
echo 'authenticated non-root readiness and writable task volumes verified' > "$evidence_dir/assertions.txt"
