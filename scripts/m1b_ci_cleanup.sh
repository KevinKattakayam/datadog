#!/usr/bin/env bash
set -euo pipefail
# Idempotent cleanup after a timed-out fixture; only a validated task ID.
evidence_dir=${1:?scenario evidence directory}
file="$evidence_dir/task-id.txt"
[ -f "$file" ] || exit 0
id=$(cat "$file")
[[ "$id" =~ ^m1b-(offset|stale|rebalance|generation|compat|auth)-ci\.[A-Za-z0-9]{6}$ ]] || { echo 'invalid task ID' >&2; exit 2; }
for name in "$id-kafka" "$id-ch"; do
  # Full inspect includes container environment values; retain only state and
  # enforced resource limits in CI artifacts.
  docker inspect "$name" --format '{{.Name}} {{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}} memory={{.HostConfig.Memory}} memory_swap={{.HostConfig.MemorySwap}} nano_cpus={{.HostConfig.NanoCpus}} pids={{.HostConfig.PidsLimit}}' > "$evidence_dir/$name-final-state.txt" 2>&1 || true
  docker logs --tail 500 "$name" > "$evidence_dir/$name-final.log" 2>&1 || true
  docker stop "$name" >/dev/null 2>&1 || true
  docker rm "$name" >/dev/null 2>&1 || true
done
docker network rm "$id-net" >/dev/null 2>&1 || true
rm -rf -- "/tmp/$id"
