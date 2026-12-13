#!/usr/bin/env bash
# Sourced by task-owned fixtures. Every background service is a direct child
# run_bounded monitor, which owns and reaps its private process group.
declare -gA M1B_RUNNER_START=()
declare -gA M1B_RUNNER_STATUS=()
declare -ga M1B_RUNNERS=()
declare -g M1B_PROCESS_EVIDENCE_DIR=

m1b_runner_starttime() {
  local pid=$1
  [[ "$pid" =~ ^[0-9]+$ && -r "/proc/$pid/stat" ]] || return 1
  awk '{print $22}' "/proc/$pid/stat"
}

m1b_register_runner() {
  local pid=$1 status=$2 start evidence_dir
  # An immediate bind failure can exit between '&' and registration. Keep it
  # registered so cleanup still verifies the monitor's final group status.
  start=$(m1b_runner_starttime "$pid") || start=exited
  M1B_RUNNER_START[$pid]=$start
  M1B_RUNNER_STATUS[$pid]=$status
  M1B_RUNNERS+=("$pid")
  evidence_dir=${status%/*}
  if [[ -n "$M1B_PROCESS_EVIDENCE_DIR" && "$M1B_PROCESS_EVIDENCE_DIR" != "$evidence_dir" ]]; then
    echo 'runner evidence directories differ' >&2; return 1
  fi
  M1B_PROCESS_EVIDENCE_DIR=$evidence_dir
  printf '%s\t%s\n' "$pid" "$status" >> "$evidence_dir/host-process-registered.tsv"
}

m1b_runner_alive() {
  local pid=$1 start=${M1B_RUNNER_START[$1]:-}
  [[ -n "$start" && $(m1b_runner_starttime "$pid" 2>/dev/null) == "$start" ]] &&
    [[ $(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null) != Z ]] && kill -0 "$pid" 2>/dev/null
}

m1b_require_runner() {
  local pid=$1 label=$2
  m1b_runner_alive "$pid" || { echo "$label exited before readiness; inspect its task log" >&2; return 1; }
}

m1b_wait_runner_file() {
  local pid=$1 file=$2 label=$3
  for _ in {1..100}; do
    m1b_require_runner "$pid" "$label" || return 1
    [[ -s "$file" ]] && return 0
    sleep .1
  done
  echo "$label did not create its readiness marker: $file" >&2
  return 1
}

m1b_wait_runner_port() {
  local pid=$1 port=$2 label=$3
  for _ in {1..100}; do
    m1b_require_runner "$pid" "$label" || return 1
    if python3 - "$port" <<'PY'
import socket, sys
with socket.socket() as sock:
    sock.settimeout(.1)
    sys.exit(sock.connect_ex(('127.0.0.1', int(sys.argv[1]))) != 0)
PY
    then return 0; fi
    sleep .1
  done
  echo "$label did not bind loopback port $port" >&2
  return 1
}

m1b_stop_runner() {
  local pid=${1:-} start now status
  [[ -n "$pid" ]] || return 0
  start=${M1B_RUNNER_START[$pid]:-}
  [[ -n "$start" ]] || { echo "unregistered runner $pid" >&2; return 1; }
  now=$(m1b_runner_starttime "$pid" 2>/dev/null) || now=
  if [[ -n "$now" && "$now" != "$start" ]]; then
    echo "runner $pid identity changed; refusing signal" >&2; return 1
  fi
  if [[ -n "$now" ]]; then
    kill -TERM "$pid" 2>/dev/null || true
    for _ in {1..100}; do
      m1b_runner_alive "$pid" || break
      sleep .1
    done
    if m1b_runner_alive "$pid"; then
      echo "runner $pid did not terminate its process group" >&2
      return 1
    fi
  fi
  wait "$pid" 2>/dev/null || true
  status=${M1B_RUNNER_STATUS[$pid]}
  if ! python3 - "$status" "$pid" <<'PY'
import json, sys
data=json.load(open(sys.argv[1]))
assert data['monitor_pid']==int(sys.argv[2]) and data['group_stopped'] is True
PY
  then
    echo "runner $pid did not confirm task process-group cleanup: $status" >&2
    return 1
  fi
  unset "M1B_RUNNER_START[$pid]"
  unset "M1B_RUNNER_STATUS[$pid]"
}

m1b_cleanup_processes() {
  local i pid failed=0 verified=false
  for ((i=${#M1B_RUNNERS[@]}-1; i>=0; i--)); do
    pid=${M1B_RUNNERS[i]}
    [[ -n ${M1B_RUNNER_START[$pid]:-} ]] || continue
    m1b_stop_runner "$pid" || failed=1
  done
  ((failed == 0)) && verified=true
  if [[ -n "$M1B_PROCESS_EVIDENCE_DIR" ]]; then
    printf '{"registered_count":%d,"verified":%s}\n' "${#M1B_RUNNERS[@]}" "$verified" > "$M1B_PROCESS_EVIDENCE_DIR/host-process-cleanup.json" || failed=1
  fi
  ((failed == 0)) || { echo 'task process cleanup incomplete' >&2; return 1; }
}
