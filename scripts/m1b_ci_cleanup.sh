#!/usr/bin/env bash
set -euo pipefail
# Idempotent cleanup restricted to task labels and validated generated names.
evidence_dir=${2:?usage: m1b_ci_cleanup.sh TASK_ID EVIDENCE_DIR}
id=${1:?task id required}
id_pattern_core='m2a2-core-(c2a|c2b|c3|c4)'
[[ "$id" =~ ^m1b-(offset|stale|rebalance|generation|compat|auth|smoke)-ci\.[A-Za-z0-9]{6}$ || "$id" =~ ^m1c-(snapshot|publish|c5)-ci\.[A-Za-z0-9]{6}$ || "$id" =~ ^m2a2-(s0|s1)-ci\.[A-Za-z0-9]{6}$ || "$id" =~ ^m2a2-c1-(steady|burst)-ci\.[A-Za-z0-9]{6}$ || "$id" =~ ^${id_pattern_core}-ci\.[A-Za-z0-9]{6}$ ]] || { echo 'invalid task ID' >&2; exit 2; }
label=m1b.task
keep_root=false
if (( $# != 2 )); then
  [[ $# == 3 && "$3" == --keep-task-root && "$id" =~ ^${id_pattern_core}-ci\.[A-Za-z0-9]{6}$ ]] || exit 2
  keep_root=true
fi
[[ "$id" == m1c-*-ci.* ]] && label=m1c.task
[[ "$id" == m2a2-*-ci.* ]] && label=m1c.task
mkdir -p "$evidence_dir"
failed=0
for suffix in kafka ch; do
  name="$id-$suffix"
  if ! exists=$(docker ps -aq --filter "name=^/${name}$" --filter "label=$label=$id"); then
    echo "cannot list task containers for $id" >&2; failed=1; continue
  fi
  if [ -n "$exists" ]; then
    docker inspect "$name" --format '{{.Name}} {{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}} memory={{.HostConfig.Memory}} pids={{.HostConfig.PidsLimit}}' > "$evidence_dir/$name-final-state.txt" || failed=1
    docker exec "$name" sh -c 'cat /sys/fs/cgroup/memory.peak; cat /sys/fs/cgroup/memory.events; cat /sys/fs/cgroup/memory.swap.current' > "$evidence_dir/$name-final-memory.txt" 2>&1 || true
    docker logs --tail 500 "$name" > "$evidence_dir/$name-final.log" || failed=1
    docker rm -f "$name" >/dev/null || failed=1
  fi
done
for suffix in kafka-data ch-data; do
  volume="$id-$suffix"
  if docker volume inspect "$volume" >/dev/null 2>&1; then
    owner=$(docker volume inspect -f "{{ index .Labels \"$label\" }}" "$volume") || { failed=1; continue; }
    [ "$owner" = "$id" ] || { echo "refusing unowned volume $volume" >&2; failed=1; continue; }
    docker volume rm "$volume" >/dev/null || failed=1
  fi
done
network="$id-net"
if docker network inspect "$network" >/dev/null 2>&1; then
  if labels=$(docker network inspect -f "{{ index .Labels \"$label\" }}" "$network") && [ "$labels" = "$id" ]; then
    docker network rm "$network" >/dev/null || failed=1
  else
    echo "refusing unverified network $network" >&2; failed=1
  fi
fi
if ! $keep_root && { [ -e "/tmp/$id" ] || [ -L "/tmp/$id" ]; }; then
  if [ -L "/tmp/$id" ] || [ "$(stat -c %u "/tmp/$id")" != "$(id -u)" ]; then
    echo "refusing unowned task directory /tmp/$id" >&2; failed=1
  else
    rm -rf -- "/tmp/$id" || failed=1
  fi
fi
[ "$failed" -eq 0 ] || { echo "cleanup incomplete for $id; see retained evidence" >&2; exit 1; }
