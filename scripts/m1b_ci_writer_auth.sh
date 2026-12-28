#!/usr/bin/env bash
source scripts/m1b_ci_kafka_auth.sh
set -euo pipefail
# Task-owned SASL/PLAIN + StandardAuthorizer broker gate. Local loopback only;
# production must use TLS. Secret material stays in the disposable directory.
fixture_bin=${1:?path to prebuilt Kafka fixture producer}
evidence_dir=${2:?evidence directory}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1b-auth-ci.XXXXXX)
task_id=$(basename "$task_dir")
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
kafka="$task_id-kafka"
network="$task_id-net"
topic="$task_id.raw"
alerts="$task_id.alerts"
dlq="$task_id.dlq"
group="$task_id.processor"
cleanup() {
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir"

}
trap cleanup EXIT
python3 scripts/resource_preflight.py m1b-ack-small > "$evidence_dir/preflight.json"
m1b_auth_prepare "$task_dir"
docker network create --label "m1b.task=$task_id" "$network" >/dev/null

m1b_auth_start_broker "$kafka" "$network" "$task_dir" 29096 29096
m1b_wait_kafka "$kafka" "$evidence_dir/readiness.txt"
for item in "$topic" "$alerts" "$dlq"; do
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --create --topic "$item" --partitions 1 --replication-factor 1
done
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-acls --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --add --allow-principal User:ingestor --operation Write --operation Describe --topic "$topic" > "$evidence_dir/acl-ingestor.txt"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-acls --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --add --allow-principal User:ingestor --operation IdempotentWrite --cluster > "$evidence_dir/acl-idempotent.txt"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-acls --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --add --allow-principal User:processor --operation Read --operation Describe --topic "$topic" > "$evidence_dir/acl-processor-read.txt"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-acls --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --add --allow-principal User:processor --operation Read --group "$group" > "$evidence_dir/acl-processor-group.txt"
for item in "$alerts" "$dlq"; do
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-acls --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --add --allow-principal User:processor --operation Write --operation Describe --topic "$item" >> "$evidence_dir/acl-processor-write.txt"
done
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-acls --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --add --allow-principal User:processor --operation IdempotentWrite --cluster >> "$evidence_dir/acl-idempotent.txt"
printf '%s\n' '{"name":"forged","value":1,"timestamp":1797002712,"host":"untrusted"}' > "$evidence_dir/unauthorized-source.json"
export KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT KAFKA_SASL_MECHANISM=PLAIN KAFKA_SASL_PASSWORD_FILE="$task_dir/creds/ingestor.password" KAFKA_SASL_USERNAME=ingestor
"$fixture_bin" localhost:29096 "$topic" < "$evidence_dir/unauthorized-source.json" > "$evidence_dir/authorized-produce.txt" 2>&1
grep -q acknowledged "$evidence_dir/authorized-produce.txt"
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" timeout 20 kafka-console-consumer --bootstrap-server localhost:9092 --consumer.config /task/creds/processor.properties --topic "$topic" --group "$group" --from-beginning --max-messages 1 > "$evidence_dir/authorized-consume.txt"
python3 - "$evidence_dir/unauthorized-source.json" "$evidence_dir/authorized-consume.txt" <<'PY'
import pathlib, sys
source = pathlib.Path(sys.argv[1]).read_bytes()
consumed = pathlib.Path(sys.argv[2]).read_bytes()
assert source.endswith(b'\n') and source.count(b'\n') == 1
# The pinned console consumer adds one line delimiter to the single record.
assert consumed == source + b'\n', 'authorized Kafka payload differs beyond one console delimiter'
PY
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$topic" > "$evidence_dir/frontier-after-authorized.txt"
export KAFKA_SASL_PASSWORD_FILE="$task_dir/creds/outsider.password" KAFKA_SASL_USERNAME=outsider
set +e
"$fixture_bin" localhost:29096 "$topic" < "$evidence_dir/unauthorized-source.json" > "$evidence_dir/unauthorized-produce.txt" 2>&1
rc=$?
set -e
printf 'unauthorized_produce_exit=%s\n' "$rc" > "$evidence_dir/outcome.txt"
if [ "$rc" -eq 0 ]; then
  echo 'FAIL: unauthorized principal appended to raw topic' | tee -a "$evidence_dir/outcome.txt" >&2
  exit 1
fi
# An authentication/authorization error must be observed, not a timeout.
grep -Ei 'authorization|authentication|sasl' "$evidence_dir/unauthorized-produce.txt" >/dev/null || { echo 'BLOCKED: produce failed for an unrelated reason' >&2; exit 1; }
set +e
(unset KAFKA_SECURITY_PROTOCOL KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD_FILE; "$fixture_bin" localhost:29096 "$topic" < "$evidence_dir/unauthorized-source.json") > "$evidence_dir/anonymous-produce.txt" 2>&1
anonymous_rc=$?
set -e
[ "$anonymous_rc" -ne 0 ] || { echo 'FAIL: anonymous writer appended to raw topic' >&2; exit 1; }
export KAFKA_SASL_PASSWORD_FILE="$task_dir/creds/processor.password" KAFKA_SASL_USERNAME=processor
set +e
"$fixture_bin" localhost:29096 "$topic" < "$evidence_dir/unauthorized-source.json" > "$evidence_dir/processor-forbidden-raw-write.txt" 2>&1
processor_write_rc=$?
set -e
[ "$processor_write_rc" -ne 0 ] && grep -Ei 'authorization|authentication|sasl' "$evidence_dir/processor-forbidden-raw-write.txt" >/dev/null || { echo 'FAIL: processor can write raw topic' >&2; exit 1; }
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$topic" > "$evidence_dir/frontier-after-denied.txt"
cmp "$evidence_dir/frontier-after-authorized.txt" "$evidence_dir/frontier-after-denied.txt"
set +e
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/ingestor.properties --delete --topic "$topic" > "$evidence_dir/forbidden-delete.txt" 2>&1
delete_rc=$?
docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/ingestor.properties --create --topic "$topic.surprise" --partitions 1 --replication-factor 1 > "$evidence_dir/forbidden-create.txt" 2>&1
create_rc=$?
set -e
printf 'forbidden_delete_exit=%s\nforbidden_create_exit=%s\n' "$delete_rc" "$create_rc" >> "$evidence_dir/outcome.txt"
[ "$delete_rc" -ne 0 ] && [ "$create_rc" -ne 0 ] || { echo 'FAIL: application principal can administer topics' >&2; exit 1; }
grep -Ei 'authorization|not authorized' "$evidence_dir/forbidden-delete.txt" >/dev/null
grep -Ei 'authorization|not authorized' "$evidence_dir/forbidden-create.txt" >/dev/null
echo 'PASS: ingestor write and processor read; outsider and processor raw writes denied; application topic administration denied' | tee -a "$evidence_dir/outcome.txt"
