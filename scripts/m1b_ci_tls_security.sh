#!/usr/bin/env bash
source scripts/m1b_ci_kafka_auth.sh
source scripts/m1b_ci_processes.sh
set -euo pipefail
# Focused, task-owned SASL_SSL security gate; current production binaries only.
processor_bin=${1:?processor binary}
ingestor_bin=${2:?ingestor binary}
topicid_bin=${3:?topicid binary}
fixture_bin=${4:?Kafka producer fixture binary}
groupoffset_bin=${5:?groupoffset binary}
evidence_dir=${6:?evidence directory}
mkdir -p "$evidence_dir"
task_dir=$(mktemp -d /tmp/m1b-auth-ci.XXXXXX)
task_id=${task_dir##*/}
printf '%s\n' "$task_id" > "$evidence_dir/task-id.txt"
network="$task_id-net" kafka="$task_id-kafka" ch="$task_id-ch"
topic="$task_id.raw" alerts="$task_id.alerts" dlq="$task_id.dlq" group="$task_id.group"
kafka_port=29096 ch_port=18126
ingestor_pid= processor_pid=
cleanup() {
  local rc=$?
  m1b_cleanup_processes || rc=1
  # Readiness diagnostics can contain broker startup logs on failure. Scrub
  # every generated secret before any artifact step can read this directory.
  if [[ -d "$task_dir" ]]; then
    python3 scripts/m1b_ci_sanitize.py "$task_dir" "$evidence_dir" || rc=1
  fi
  bash scripts/m1b_ci_cleanup.sh "$task_id" "$evidence_dir" || rc=1
  # Task server logs can include access-management SQL or TLS configuration.
  # Assertion files and resource states are the retained public evidence.
  rm -f -- "$evidence_dir/$kafka-final.log" "$evidence_dir/$ch-final.log"
  return "$rc"
}
trap cleanup EXIT
python3 scripts/resource_preflight.py m1b-distributed-small > "$evidence_dir/preflight.json"
m1b_auth_prepare "$task_dir"
bash scripts/m1b_ci_tls_cert.sh "$task_dir" "$evidence_dir"
sudo -n chgrp -- 1000 "$task_dir/broker-tls" "$task_dir/broker-tls/server.p12" "$task_dir/broker-tls/keystore.password" "$task_dir/broker-tls/ca.crt"
docker network create --label "m1b.task=$task_id" "$network" >/dev/null
docker volume create --label "m1b.task=$task_id" "$task_id-kafka-data" >/dev/null
docker volume create --label "m1b.task=$task_id" "$task_id-ch-data" >/dev/null
docker run -d --label "m1b.task=$task_id" --name "$ch" --network "$network" \
  --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 -p "127.0.0.1:$ch_port:8123" \
  --mount "type=volume,src=$task_id-ch-data,dst=/var/lib/clickhouse" \
  --mount "type=bind,src=$PWD/infra/clickhouse/tests/limited-threads.xml,dst=/etc/clickhouse-server/config.d/m1b.xml,readonly" \
  -e CLICKHOUSE_USER=m1b -e CLICKHOUSE_PASSWORD=m1b_local_only \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.3-alpine >/dev/null
docker run -d --label "m1b.task=$task_id" --name "$kafka" --hostname "$kafka" --network "$network" \
  --memory=1g --memory-swap=1g --cpus=1 --pids-limit=256 -p "127.0.0.1:$kafka_port:29092" \
  --mount "type=volume,src=$task_id-kafka-data,dst=/var/lib/kafka/data" \
  --mount "type=bind,src=$task_dir/creds,dst=/task/creds,readonly" \
  --mount "type=bind,src=$task_dir/broker-tls,dst=/etc/kafka/secrets,readonly" \
  -e KAFKA_OPTS=-Djava.security.auth.login.config=/task/creds/kafka_server_jaas.conf \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=SASL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,SASL_SSL://0.0.0.0:29092 \
  -e "KAFKA_ADVERTISED_LISTENERS=SASL://$kafka:9092,SASL_SSL://localhost:$kafka_port" \
  -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@$kafka:9093" \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SASL:SASL_PLAINTEXT,SASL_SSL:SASL_SSL \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=SASL -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN \
  -e KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL=PLAIN \
  -e KAFKA_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_SSL_KEYSTORE_FILENAME=server.p12 \
  -e KAFKA_SSL_KEY_CREDENTIALS=keystore.password -e KAFKA_SSL_KEYSTORE_CREDENTIALS=keystore.password \
  -e KAFKA_SSL_CLIENT_AUTH=none \
  -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
  -e KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=false \
  -e 'KAFKA_SUPER_USERS=User:admin;User:broker;User:ANONYMOUS' \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
  -e KAFKA_HEAP_OPTS='-Xms256M -Xmx256M' -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
  confluentinc/cp-kafka:7.6.0 >/dev/null
m1b_wait_ready "$kafka" "$ch" "$evidence_dir/readiness.txt"
docker exec -i "$ch" clickhouse-client --user m1b --password m1b_local_only --multiquery < infra/clickhouse/schema.sql
for t in "$topic" "$alerts" "$dlq"; do
  m1b_auth_admin "$kafka" kafka-topics --create --topic "$t" --partitions 1 --replication-factor 1
done
m1b_auth_acls "$kafka" "$topic" "$alerts" "$dlq" "$group"
printf '%s:tenant-a\n' "$(printf %s m1b-local-test-key | sha256sum | cut -d' ' -f1)" > "$task_dir/keys"
python3 - "$evidence_dir/input.json" <<'PY'
import json,pathlib,sys,time
pathlib.Path(sys.argv[1]).write_text(json.dumps({'schema_version':2,'name':'m1b.tls','value':3,
 'unit':'count','tags':{'scope':'tls'},'timestamp':int(time.time()),'host':'tls-host',
 'tenant_id':'forged','event_id':'event:tls'},separators=(',',':'))+'\n')
PY
tls_as() (
  local principal=$1; shift
  export KAFKA_SECURITY_PROTOCOL=SASL_SSL KAFKA_SASL_MECHANISM=PLAIN
  export KAFKA_SASL_USERNAME="$principal" KAFKA_SASL_PASSWORD_FILE="$task_dir/creds/$principal.password"
  export KAFKA_TLS_CA_FILE="$task_dir/tls/ca.crt"
  exec "$@"
)
tls_start() {
  local principal=$1 log=$2 status=$3; shift 3
  (
    export KAFKA_SECURITY_PROTOCOL=SASL_SSL KAFKA_SASL_MECHANISM=PLAIN
    export KAFKA_SASL_USERNAME="$principal" KAFKA_SASL_PASSWORD_FILE="$task_dir/creds/$principal.password"
    export KAFKA_TLS_CA_FILE="$task_dir/tls/ca.crt"
    exec "$@"
  ) > "$log" 2>&1 &
  TLS_PID=$!
  m1b_register_runner "$TLS_PID" "$status"
}
generation=$(tls_as ingestor "$topicid_bin" "localhost:$kafka_port" "$topic")
[[ "$generation" =~ ^kafka-id:[0-9a-f]{32}$ ]] || { echo 'invalid TLS broker UUID' >&2; exit 1; }
printf '%s\n' "$generation" > "$evidence_dir/topic-id.txt"
tls_start ingestor "$evidence_dir/ingestor.txt" "$evidence_dir/ingestor-status.json" \
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_GENERATION=broker-id \
  API_KEYS_PATH="$task_dir/keys" INGESTOR_PORT=18080 INGESTOR_DRAIN_DELAY_SECONDS=1 \
  python3 scripts/run_bounded.py --timeout 180 --address-gib 2 --reserve-gib 2 --rss-mib 128 \
  --status-file "$evidence_dir/ingestor-status.json" -- "$ingestor_bin"
ingestor_pid=$TLS_PID
for _ in $(seq 1 100); do
  m1b_require_runner "$ingestor_pid" ingestor
  if curl -fsS --max-time 1 http://127.0.0.1:18080/ready >/dev/null 2>&1; then break; fi
  sleep .1
done
curl -fsS --max-time 1 http://127.0.0.1:18080/ready >/dev/null
curl -sS --max-time 10 -o "$evidence_dir/http-response.txt" -w '%{http_code}' \
  -H 'Authorization: Bearer m1b-local-test-key' -H 'Content-Type: application/json' \
  --data-binary @"$evidence_dir/input.json" http://127.0.0.1:18080/ingest > "$evidence_dir/http-code.txt"
[[ $(cat "$evidence_dir/http-code.txt") == 202 ]]
tls_start processor "$evidence_dir/processor.txt" "$evidence_dir/processor-status.json" \
  env KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" KAFKA_TOPIC_RAW="$topic" \
  KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group" \
  CLICKHOUSE_URL="http://127.0.0.1:$ch_port" CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only \
  PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true \
  PROCESSOR_EXPECTED_TOPIC_GENERATION="$generation" PROCESSOR_BATCH_SIZE=1 PROCESSOR_FLUSH_INTERVAL_MS=200 \
  PROCESSOR_METRICS_PORT=19194 RUST_LOG=info \
  python3 scripts/run_bounded.py --timeout 150 --address-gib 2 --reserve-gib 2 --rss-mib 384 \
  --status-file "$evidence_dir/processor-status.json" -- "$processor_bin"
processor_pid=$TLS_PID
m1b_wait_runner_file "$processor_pid" "$evidence_dir/processor-status.json" processor "$evidence_dir/processor.txt"
tls_as processor python3 scripts/m1b_ci_tls_offset_wait.py \
  --evidence "$evidence_dir/offset-attempts.jsonl" --output "$evidence_dir/offset-valid.json" \
  --monitor-pid "$processor_pid" --monitor-start "${M1B_RUNNER_START[$processor_pid]}" \
  --status "$evidence_dir/processor-status.json" --group "$group" --topic "$topic" \
  --partition 0 --expected 1 --deadline 50 -- \
  "$groupoffset_bin" "localhost:$kafka_port" "$group" "$topic" 0
m1b_auth_admin "$kafka" kafka-get-offsets --topic "$topic" > "$evidence_dir/end-valid.txt"
python3 scripts/m1b_ci_offset_evidence.py "$evidence_dir" valid "$group" "$topic" 1 1
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,source_topic,source_generation,source_partition,source_offset,event_id,payload_hash,payload_json FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic' FORMAT JSONEachRow" > "$evidence_dir/attempts.jsonl"
docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only --query "SELECT tenant_id,logical_key,source_records,physical_writes,canonical_payload_json FROM observability.metric_events_canonical_v2 WHERE tenant_id='tenant-a' FORMAT JSONEachRow" > "$evidence_dir/canonical.jsonl"
python3 scripts/m1b_ci_tls_oracle.py "$evidence_dir" "$topic" "$generation" > "$evidence_dir/reconciliation.txt"
m1b_stop_runner "$processor_pid"; processor_pid=
m1b_stop_runner "$ingestor_pid"; ingestor_pid=
# A failed client is only security evidence when the broker and ledger remain
# at their independently observed positive-control frontiers.
assert_unchanged() {
  local label=$1 count output frontier
  tls_as processor python3 scripts/m1b_ci_tls_offset_wait.py \
    --evidence "$evidence_dir/negative-offset-attempts.jsonl" \
    --output "$evidence_dir/offset-negative-$label.json" \
    --monitor-pid 0 --monitor-start none --status /dev/null \
    --group "$group" --topic "$topic" --partition 0 --expected 1 --deadline 20 -- \
    "$groupoffset_bin" "localhost:$kafka_port" "$group" "$topic" 0
  m1b_auth_admin "$kafka" kafka-get-offsets --topic "$topic" > "$evidence_dir/end-negative-$label.txt"
  [[ $(cat "$evidence_dir/end-negative-$label.txt") == "$topic:0:1" ]] || { echo "raw frontier changed during $label" >&2; return 1; }
  count=$(docker exec "$ch" clickhouse-client --user m1b --password m1b_local_only \
    --query "SELECT count() FROM observability.metric_event_attempts_v2 WHERE source_topic='$topic'")
  [[ "$count" == 1 ]] || { echo "ledger changed during $label" >&2; return 1; }
  for output in "$alerts" "$dlq"; do
    frontier=$(m1b_auth_admin "$kafka" kafka-get-offsets --topic "$output")
    [[ "$frontier" == "$output:0:0" ]] || { echo "output frontier changed during $label" >&2; return 1; }
  done
  printf '%s raw_end=1 committed=1 ledger_attempts=1 alerts_end=0 dlq_end=0\n' "$label" >> "$evidence_dir/negative-frontiers.txt"
}
# Exercise both actual client implementations with bad TLS/auth configuration.
probe() {
  local label=$1 binary=$2 bootstrap=$3 protocol=$4 ca=$5 principal=$6 password_file=$7
  local rc
  set +e
  env KAFKA_SECURITY_PROTOCOL="$protocol" KAFKA_SASL_MECHANISM=PLAIN \
    KAFKA_SASL_USERNAME="$principal" KAFKA_SASL_PASSWORD_FILE="$password_file" KAFKA_TLS_CA_FILE="$ca" \
    KAFKA_BOOTSTRAP_SERVERS="$bootstrap" KAFKA_TOPIC_RAW="$topic" KAFKA_TOPIC_GENERATION=broker-id \
    API_KEYS_PATH="$task_dir/keys" INGESTOR_PORT=18080 \
    KAFKA_TOPIC_ALERTS="$alerts" KAFKA_TOPIC_DLQ="$dlq" KAFKA_CONSUMER_GROUP="$group" \
    PROCESSOR_EVENT_LEDGER_V2=true PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED=true \
    PROCESSOR_EXPECTED_TOPIC_GENERATION="$generation" CLICKHOUSE_URL="http://127.0.0.1:$ch_port" \
    CLICKHOUSE_USER=m1b CLICKHOUSE_PASSWORD=m1b_local_only \
    python3 scripts/run_bounded.py --timeout 15 --address-gib 2 --reserve-gib 2 --rss-mib 384 \
    --status-file "$evidence_dir/probe-$label.json" -- "$binary" > "$evidence_dir/probe-$label.txt" 2>&1
  rc=$?
  set -e
  python3 scripts/m1b_ci_tls_probe.py "$label" "$evidence_dir/probe-$label.txt" \
    "$evidence_dir/probe-$label.json" "$rc" "$evidence_dir/negative-verdicts.jsonl"
  assert_unchanged "$label"
  printf '%s rejected exit=%s\n' "$label" "$rc" >> "$evidence_dir/assertions.txt"
}
printf 'trusted TLS ingestion and processing passed\n' > "$evidence_dir/assertions.txt"
printf 'incorrect-test-password\n' > "$task_dir/creds/wrong.password"
probe go-untrusted-ca "$ingestor_bin" "localhost:$kafka_port" SASL_SSL "$task_dir/tls/untrusted.crt" ingestor "$task_dir/creds/ingestor.password"
probe rust-untrusted-ca "$processor_bin" "localhost:$kafka_port" SASL_SSL "$task_dir/tls/untrusted.crt" processor "$task_dir/creds/processor.password"
probe go-wrong-host "$ingestor_bin" "127.0.0.1:$kafka_port" SASL_SSL "$task_dir/tls/ca.crt" ingestor "$task_dir/creds/ingestor.password"
probe rust-wrong-host "$processor_bin" "127.0.0.1:$kafka_port" SASL_SSL "$task_dir/tls/ca.crt" processor "$task_dir/creds/processor.password"
probe go-wrong-password "$ingestor_bin" "localhost:$kafka_port" SASL_SSL "$task_dir/tls/ca.crt" ingestor "$task_dir/creds/wrong.password"
probe rust-wrong-password "$processor_bin" "localhost:$kafka_port" SASL_SSL "$task_dir/tls/ca.crt" processor "$task_dir/creds/wrong.password"
probe go-missing-password "$ingestor_bin" "localhost:$kafka_port" SASL_SSL "$task_dir/tls/ca.crt" ingestor "$task_dir/creds/missing.password"
probe rust-missing-password "$processor_bin" "localhost:$kafka_port" SASL_SSL "$task_dir/tls/ca.crt" processor "$task_dir/creds/missing.password"
probe rust-plaintext-config "$processor_bin" "localhost:$kafka_port" PLAINTEXT '' processor "$task_dir/creds/processor.password"
# Use the real Go ingestor with a static generation to force a network probe.
# The protected host listener must never accept PLAINTEXT after a TLS failure.
set +e
env -u KAFKA_TOPIC_GENERATION KAFKA_SECURITY_PROTOCOL=PLAINTEXT KAFKA_BOOTSTRAP_SERVERS="localhost:$kafka_port" \
  KAFKA_TOPIC_RAW="$topic" API_KEYS_PATH="$task_dir/keys" \
  python3 scripts/run_bounded.py --timeout 15 --address-gib 2 --reserve-gib 2 --rss-mib 128 \
  --status-file "$evidence_dir/probe-go-plaintext-network.json" -- "$ingestor_bin" > "$evidence_dir/probe-go-plaintext-network.txt" 2>&1
plain_rc=$?
set -e
python3 scripts/m1b_ci_tls_probe.py go-plaintext-network "$evidence_dir/probe-go-plaintext-network.txt" \
  "$evidence_dir/probe-go-plaintext-network.json" "$plain_rc" "$evidence_dir/negative-verdicts.jsonl"
assert_unchanged go-plaintext-network
printf 'go-plaintext rejected exit=%s\n' "$plain_rc" >> "$evidence_dir/assertions.txt"
# Protected-topic ACL probes use the same Go Kafka client security options.
for principal in processor outsider; do
  set +e
  tls_as "$principal" timeout 25s "$fixture_bin" "localhost:$kafka_port" "$topic" \
    < "$evidence_dir/input.json" > "$evidence_dir/$principal-raw-write.txt" 2>&1
  denied_rc=$?
  set -e
  [[ "$denied_rc" -ne 0 && "$denied_rc" -ne 124 ]] || { echo "$principal raw-write denial unverified" >&2; exit 1; }
  grep -Ei 'authorization|not authorized' "$evidence_dir/$principal-raw-write.txt" >/dev/null || {
    echo "$principal raw-write authorization diagnostic absent" >&2; exit 1;
  }
  printf 'principal=%s operation=raw_write result=authorization_denied diagnostic=verified\n' "$principal" >> "$evidence_dir/acl-outcomes.txt"
done
assert_unchanged raw-writer-acls
for output in "$alerts" "$dlq"; do
  tls_as processor timeout 25s "$fixture_bin" "localhost:$kafka_port" "$output" \
    < "$evidence_dir/input.json" > "$evidence_dir/authorized-${output##*.}.txt" 2>&1
  set +e
  tls_as ingestor timeout 25s "$fixture_bin" "localhost:$kafka_port" "$output" \
    < "$evidence_dir/input.json" > "$evidence_dir/forbidden-ingestor-${output##*.}.txt" 2>&1
  denied_rc=$?
  set -e
  [[ "$denied_rc" -ne 0 && "$denied_rc" -ne 124 ]] || { echo 'ingestor output-topic denial unverified' >&2; exit 1; }
  grep -Ei 'authorization|not authorized' "$evidence_dir/forbidden-ingestor-${output##*.}.txt" >/dev/null
  printf 'principal=ingestor operation=write topic=%s result=authorization_denied diagnostic=verified\n' "$output" >> "$evidence_dir/acl-outcomes.txt"
  m1b_auth_admin "$kafka" kafka-get-offsets --topic "$output" > "$evidence_dir/${output##*.}-end.txt"
  [[ $(cat "$evidence_dir/${output##*.}-end.txt") == "$output:0:1" ]] || { echo "authorized $output publication missing" >&2; exit 1; }
  grep -E '^acknowledged partition=0 offset=0$' "$evidence_dir/authorized-${output##*.}.txt" >/dev/null || {
    echo "authorized $output acknowledgement missing" >&2; exit 1;
  }
  printf 'principal=processor operation=write topic=%s result=acknowledged partition=0 offset=0 frontier=1\n' "$output" >> "$evidence_dir/acl-outcomes.txt"
done
set +e
tls_as ingestor timeout 25s "$groupoffset_bin" "localhost:$kafka_port" "$group" "$topic" 0 > "$evidence_dir/forbidden-group-read.txt" 2>&1
denied_rc=$?
set -e
[[ "$denied_rc" -ne 0 && "$denied_rc" -ne 124 ]] || { echo 'ingestor group-read denial unverified' >&2; exit 1; }
grep -Ei 'authorization|not authorized' "$evidence_dir/forbidden-group-read.txt" >/dev/null
printf 'principal=ingestor operation=consumer_group_access result=authorization_denied diagnostic=verified\n' >> "$evidence_dir/acl-outcomes.txt"
for principal in ingestor processor; do
  for action in create delete; do
    target=$topic
    extra=()
    if [[ "$action" == create ]]; then target="$topic.surprise"; extra=(--partitions 1 --replication-factor 1); fi
    set +e
    timeout 25s docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics \
      --bootstrap-server localhost:9092 --command-config "/task/creds/$principal.properties" \
      "--$action" --topic "$target" "${extra[@]}" > "$evidence_dir/forbidden-$principal-$action.txt" 2>&1
    denied_rc=$?
    set -e
    [[ "$denied_rc" -ne 0 && "$denied_rc" -ne 124 ]] || { echo "$principal $action denial unverified" >&2; exit 1; }
    grep -Ei 'authorization|not authorized' "$evidence_dir/forbidden-$principal-$action.txt" >/dev/null
    printf 'principal=%s operation=topic_%s topic=%s result=authorization_denied diagnostic=verified\n' \
      "$principal" "$action" "$target" >> "$evidence_dir/acl-outcomes.txt"
  done
done
tls_as processor "$groupoffset_bin" "localhost:$kafka_port" "$group" "$topic" 0 > "$evidence_dir/offset-final.json"
m1b_auth_admin "$kafka" kafka-get-offsets --topic "$topic" > "$evidence_dir/end-final.txt"
python3 scripts/m1b_ci_offset_evidence.py "$evidence_dir" final "$group" "$topic" 1 1
python3 - "$task_dir" "$evidence_dir" <<'PY'
import pathlib,sys
root,evidence=map(pathlib.Path,sys.argv[1:])
secrets=[p.read_bytes().strip() for p in (root/'creds').glob('*.password')]
secrets.append((root/'tls/keystore.password').read_bytes().strip())
for path in evidence.rglob('*'):
    if not path.is_file(): continue
    data=path.read_bytes()
    assert b'PRIVATE KEY' not in data, path.name
    assert all(secret not in data for secret in secrets if secret), path.name
PY
printf 'PASS TLS, production clients, exact ledger and ACL denial\n' >> "$evidence_dir/assertions.txt"
