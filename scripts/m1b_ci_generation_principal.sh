#!/usr/bin/env bash
# Run one generation-fixture command with its own file-backed Kafka identity.
# The subshell prevents a producer credential from leaking into later observers.
m1b_generation_as() (
  local root=$1 principal=$2
  shift 2
  case "$principal" in
    ingestor|processor) ;;
    *) echo "invalid generation fixture principal" >&2; return 2 ;;
  esac
  m1b_auth_client "$root" "$principal"
  exec "$@"
)
