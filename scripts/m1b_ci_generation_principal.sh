#!/usr/bin/env bash
# Run one generation-fixture command with its own file-backed Kafka identity.
# The subshell prevents a producer credential from leaking into later observers.
m1b_generation_check_principal() {
  local root=$1 principal=$2
  case "$principal" in
    ingestor|processor) ;;
    *) echo "invalid generation fixture principal" >&2; return 2 ;;
  esac
  [[ -f "$root/creds/$principal.password" && -r "$root/creds/$principal.password" ]] || {
    echo "generation fixture credential file unavailable for $principal" >&2; return 1;
  }
}

m1b_generation_as() (
  local root=$1 principal=$2
  shift 2
  m1b_generation_check_principal "$root" "$principal" || return
  m1b_auth_client "$root" "$principal"
  exec "$@"
)

# Background the subshell itself, then exec the monitor in that PID. Calling
# m1b_generation_as as a background function creates an extra shell PID.
m1b_generation_start() {
  local root=$1 principal=$2 log=$3 status=$4
  shift 4
  m1b_generation_check_principal "$root" "$principal" || return
  (
    m1b_auth_client "$root" "$principal"
    exec "$@"
  ) > "$log" 2>&1 &
  M1B_GENERATION_PID=$!
  m1b_register_runner "$M1B_GENERATION_PID" "$status"
}
