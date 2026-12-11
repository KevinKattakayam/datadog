#!/usr/bin/env bash
# Sourced by task-owned distributed fixtures. SASL/PLAIN is confined to their
# loopback Docker network. Production deployment must use SASL_SSL.
m1b_auth_prepare() {
  local root=$1
  umask 077
  python3 - "$root" <<'PY'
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
}

m1b_auth_start_broker() {
  local broker=$1 network=$2 root=$3 host_port=$4 advertised_port=$5
  docker run -d --name "$broker" --hostname "$broker" --network "$network" --memory=768m --memory-swap=768m --cpus=1 --pids-limit=256 -p "127.0.0.1:${host_port}:29092" --mount "type=bind,src=$root/kafka,dst=/var/lib/kafka/data" --mount "type=bind,src=$root,dst=/task,readonly" -e KAFKA_OPTS=-Djava.security.auth.login.config=/task/kafka_server_jaas.conf -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=SASL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,SASL_HOST://0.0.0.0:29092 -e KAFKA_ADVERTISED_LISTENERS="SASL://$broker:9092,SASL_HOST://localhost:$advertised_port" -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@$broker:9093" -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SASL:SASL_PLAINTEXT,SASL_HOST:SASL_PLAINTEXT -e KAFKA_INTER_BROKER_LISTENER_NAME=SASL -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN -e KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL=PLAIN -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer -e KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=false -e 'KAFKA_SUPER_USERS=User:admin;User:broker;User:ANONYMOUS' -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false -e KAFKA_HEAP_OPTS='-Xms256M -Xmx256M' -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk confluentinc/cp-kafka:7.6.0 >/dev/null
}

m1b_auth_admin() {
  local broker=$1; shift
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$broker" "$@" --bootstrap-server localhost:9092 --command-config /task/admin.properties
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
  export KAFKA_SASL_USERNAME="$principal" KAFKA_SASL_PASSWORD_FILE="$root/$principal.password"
}
