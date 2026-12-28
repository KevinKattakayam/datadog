#!/usr/bin/env bash
set -euo pipefail
container=${1:?container}
principal=${2:?principal}
password_path=${3:?password path}
shift 3
[[ "$container" =~ ^(m1c-(publish|c5)|m2a2-(s0|s1))-ci\.[A-Za-z0-9]{6}-ch$ ]] || exit 2
[[ "$principal" =~ ^(m1c|m1c_publisher|m1c_internal_reader|tenant_[a-z][a-z0-9_]{0,31}_ro)$ ]] || exit 2
[[ "$password_path" == /task/m1c/*.password ]] || exit 2
exec docker exec -i "$container" sh -c '
  export CLICKHOUSE_PASSWORD="$(cat "$1")"
  principal="$2"
  shift 2
  exec clickhouse-client --user "$principal" "$@"
' sh "$password_path" "$principal" "$@"
