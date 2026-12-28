#!/bin/bash
set -e
echo "Initializing ClickHouse observability database and least-privilege users..."
clickhouse-client --query "CREATE DATABASE IF NOT EXISTS observability"

# Create identities before the schema. bootstrap.sh grants only the writer's
# required tables after they exist; a database-wide grant is not acceptable.
clickhouse-client --query "CREATE USER IF NOT EXISTS processor IDENTIFIED WITH plaintext_password BY 'processor_dev'"

clickhouse-client --query "CREATE USER IF NOT EXISTS grafana_ro IDENTIFIED WITH plaintext_password BY 'grafana_dev'"
# Bootstrap grants only the legacy dashboard tables after schema creation.
# A database-wide grant would also expose the V2 event ledger and conflicts.

echo "Database 'observability' and role-separated users ready."
