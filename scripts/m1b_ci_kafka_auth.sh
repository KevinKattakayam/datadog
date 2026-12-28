#!/usr/bin/env bash
# Sourced by task-owned distributed fixtures. SASL/PLAIN is confined to their
# loopback Docker network. Production deployment must use SASL_SSL.
m1b_auth_prepare() {
  local root=$1
  local task_id=${root##*/} file
  [[ "$root" == "/tmp/$task_id" && ( "$task_id" =~ ^m1b-(offset|stale|rebalance|generation|compat|auth|smoke)-ci\.[A-Za-z0-9]{6}$ || "$task_id" =~ ^m1c-c5-ci\.[A-Za-z0-9]{6}$ || "$task_id" =~ ^m2a2-(s0|s1)-ci\.[A-Za-z0-9]{6}$ || "$task_id" =~ ^m2a2-c1-(steady|burst)-ci\.[A-Za-z0-9]{6}$ || "$task_id" =~ ^m2a2-core-(c2a|c2b|c3|c4)-ci\.[A-Za-z0-9]{6}$ ) && -d "$root" && ! -L "$root" ]] || { echo 'invalid task credential root' >&2; return 2; }
  [[ $(stat -c %u "$root") == "$(id -u)" ]] || { echo 'task root is not owned by the current user' >&2; return 2; }
  umask 077
  mkdir -m 0700 "$root/creds" || return 1
  [[ ! -L "$root/creds" && $(stat -c %u "$root/creds") == "$(id -u)" ]] || { echo 'invalid task credential directory' >&2; return 2; }
  chmod 0711 "$root"
  python3 - "$root/creds" <<'PY' || return 1
import pathlib, secrets, sys
root = pathlib.Path(sys.argv[1])
passwords = {name: secrets.token_urlsafe(24) for name in ('broker', 'admin', 'ingestor', 'processor', 'outsider')}
for name, password in passwords.items():
    (root / (name + '.password')).write_text(password)
server = 'KafkaServer {\n org.apache.kafka.common.security.plain.PlainLoginModule required\n username="broker" password="' + passwords['broker'] + '"\n'
server += ''.join(' user_' + name + '="' + password + '"\n' for name, password in passwords.items())
(root / 'kafka_server_jaas.conf').write_text(server + ';\n};\n')
for name, password in passwords.items():
    (root / (name + '.properties')).write_text('security.protocol=SASL_PLAINTEXT\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="' + name + '" password="' + password + '";\n')
PY
  # The pinned broker runs with GID 1000. Keep host-user ownership and grant
  # only that group read access to this validated task's explicit files.
  local files=("$root/creds")
  for file in "$root/creds"/*; do
    [[ -f "$file" && ! -L "$file" && $(stat -c %u "$file") == "$(id -u)" ]] || { echo 'invalid task credential file' >&2; return 2; }
    files+=("$file")
  done
  # Owners who belong to the broker group can assign it without privilege.
  # Keep the directory private until ownership has been verified.
  chgrp -- 1000 "${files[@]}" 2>/dev/null ||
    sudo -n chgrp -- 1000 "${files[@]}" ||
    { echo 'task credential group assignment failed' >&2; return 1; }
  for file in "${files[@]}"; do
    [[ $(stat -c %u:%g "$file") == "$(id -u):1000" ]] || { echo 'credential ownership verification failed' >&2; return 1; }
  done
  chmod 0640 "${files[@]:1}" && chmod 0750 "$root/creds"
}

m1b_auth_start_broker() {
  local broker=$1 network=$2 root=$3 host_port=$4 advertised_port=$5
  local owner_label=${6:-m1b.task}
  [[ "$owner_label" == m1b.task || ( "$owner_label" == m1c.task && "${root##*/}" =~ ^(m1c-c5|m2a2-(s0|s1)|m2a2-c1-(steady|burst)|m2a2-core-(c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}$ ) ]] || return 2
  local -a c1_threads=()
  case ${7:-} in
    '') ;;
    c1-one-cpu)
      [[ "$owner_label" == m1c.task && "${root##*/}" =~ ^m2a2-(c1-(steady|burst)|core-(c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}$ && "$broker" == "${root##*/}-kafka" ]] || return 2
      # Two client listeners share one capped CPU in this single-partition fixture.
      c1_threads=(-e KAFKA_NUM_NETWORK_THREADS=1 -e KAFKA_NUM_IO_THREADS=2)
      ;;
    *) return 2 ;;
  esac
  local volume="${broker%-kafka}-kafka-data"
  docker volume create --label "$owner_label=${broker%-kafka}" "$volume" >/dev/null
  docker run -d --label "$owner_label=${broker%-kafka}" --name "$broker" --hostname "$broker" --network "$network" --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 -p "127.0.0.1:${host_port}:29092" --mount "type=volume,src=$volume,dst=/var/lib/kafka/data" --mount "type=bind,src=$root/creds,dst=/task/creds,readonly" -e KAFKA_OPTS=-Djava.security.auth.login.config=/task/creds/kafka_server_jaas.conf -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=SASL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,SASL_HOST://0.0.0.0:29092 -e KAFKA_ADVERTISED_LISTENERS="SASL://$broker:9092,SASL_HOST://localhost:$advertised_port" -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@$broker:9093" -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SASL:SASL_PLAINTEXT,SASL_HOST:SASL_PLAINTEXT -e KAFKA_INTER_BROKER_LISTENER_NAME=SASL -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN -e KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL=PLAIN -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer -e KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=false -e 'KAFKA_SUPER_USERS=User:admin;User:broker;User:ANONYMOUS' -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false -e KAFKA_HEAP_OPTS='-Xms256M -Xmx256M' "${c1_threads[@]}" -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk confluentinc/cp-kafka:7.6.0 >/dev/null
}

m1b_auth_admin() {
  local broker=$1; shift
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$broker" "$@" --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties
}

m1b_auth_acls() {
  local broker=$1 raw=$2 alerts=$3 dlq=$4 group=$5
  m1b_auth_admin "$broker" kafka-acls --add --allow-principal User:ingestor --operation Write --operation Describe --topic "$raw" >/dev/null
  m1b_auth_admin "$broker" kafka-acls --add --allow-principal User:ingestor --operation IdempotentWrite --cluster >/dev/null
  m1b_auth_admin "$broker" kafka-acls --add --allow-principal User:processor --operation Read --operation Describe --topic "$raw" >/dev/null
  m1b_auth_admin "$broker" kafka-acls --add --allow-principal User:processor --operation Read --resource-pattern-type prefixed --group "$group" >/dev/null
  for t in "$alerts" "$dlq"; do
    m1b_auth_admin "$broker" kafka-acls --add --allow-principal User:processor --operation Write --operation Describe --topic "$t" >/dev/null
  done
  m1b_auth_admin "$broker" kafka-acls --add --allow-principal User:processor --operation IdempotentWrite --cluster >/dev/null
}

m1b_auth_client() {
  local root=$1 principal=$2
  export KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT KAFKA_SASL_MECHANISM=PLAIN
  export KAFKA_SASL_USERNAME="$principal" KAFKA_SASL_PASSWORD_FILE="$root/creds/$principal.password"
}


m1b_wait_ready() {
  local kafka=$1 clickhouse=$2 evidence=$3
  local ready=0
  for _ in $(seq 1 60); do
    local ks cs
    ks=$(docker inspect -f '{{.State.Status}}' "$kafka" 2>/dev/null || true)
    cs=$(docker inspect -f '{{.State.Status}}' "$clickhouse" 2>/dev/null || true)
    if [[ "$ks" != running || "$cs" != running ]]; then
      echo "service exited before readiness kafka=$ks clickhouse=$cs" | tee -a "$evidence" >&2
      docker logs --tail 200 "$kafka" >> "$evidence" 2>&1 || true
      docker logs --tail 200 "$clickhouse" >> "$evidence" 2>&1 || true
      return 1
    fi
    if docker exec "$clickhouse" clickhouse-client --user m1b --password m1b_local_only --query 'SELECT 1' >/dev/null 2>&1 && docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --list >/dev/null 2>&1; then
      echo ready >> "$evidence"; return 0
    fi
    sleep 1
  done
  echo 'Kafka/ClickHouse readiness timed out' | tee -a "$evidence" >&2
  docker logs --tail 200 "$kafka" >> "$evidence" 2>&1 || true
  docker logs --tail 200 "$clickhouse" >> "$evidence" 2>&1 || true
  return 1
}

m1b_wait_kafka() {
  local kafka=$1 evidence=$2
  for _ in $(seq 1 60); do
    local state
    state=$(docker inspect -f '{{.State.Status}}' "$kafka" 2>/dev/null || true)
    if [[ "$state" != running ]]; then
      echo "Kafka exited before readiness: $state" | tee -a "$evidence" >&2
      docker logs --tail 200 "$kafka" >> "$evidence" 2>&1 || true
      return 1
    fi
    if docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-topics --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --list >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo 'Kafka readiness timed out' | tee -a "$evidence" >&2
  docker logs --tail 200 "$kafka" >> "$evidence" 2>&1 || true
  return 1
}
