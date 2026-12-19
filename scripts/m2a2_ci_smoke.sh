#!/usr/bin/env bash
# Sourced only after the accepted C5 infrastructure/function setup. This path
# never runs the C5 seven-coordinate experiment or changes its oracle.
[[ "${M2A2_SMOKE_MODE:-}" == s0 || "${M2A2_SMOKE_MODE:-}" == s1 ]] || exit 2
mode=$M2A2_SMOKE_MODE
printf 'mode=%s seed=m2a2-smoke-v1 batch=16 flush_ms=200 statistics_ms=10000 clickhouse_timeout_ms=30000 hold_ms=%s\n' \
  "$mode" "$([[ "$mode" == s1 ]] && echo 22000 || echo 0)" > "$evidence_dir/smoke-config.txt"
export M2A2_BATCH_SIZE=16
python3 scripts/m2a2_smoke_fixture.py "$mode" "${task_id##*.}" \
  "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["timestamp"])' "$task_dir/window.json")" \
  "$evidence_dir/smoke-manifest.json"
start_ingestor smoke
if [[ "$mode" == s0 ]]; then
  start_processor smoke
  active_started=$(date +%s)
  date +%s%N > "$evidence_dir/active-start-unix-ns.txt"
fi
python3 scripts/m2a2_smoke_fixture.py "$mode" "${task_id##*.}" \
  "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["timestamp"])' "$task_dir/window.json")" \
  "$evidence_dir/smoke-manifest.json" --submit --header "$task_dir/api-a.header" \
  --receipts "$evidence_dir/receipts.json"
date +%s%N > "$evidence_dir/staged-finished-unix-ns.txt"
stop_ingestor
if [[ "$mode" == s1 ]]; then
  proxy_status="$task_dir/hold-proxy-status.json"
  python3 scripts/run_bounded.py --timeout 60 --address-gib 1 --reserve-gib 2 --rss-mib 64 \
    --status-file "$proxy_status" -- python3 scripts/m2a2_response_hold.py \
    --listen-port 18127 --upstream-port 18126 --hold-seconds 22 \
    --evidence "$evidence_dir/hold.jsonl" --ready-file "$task_dir/hold-ready.json" \
    > "$evidence_dir/hold-proxy.txt" 2>&1 &
  proxy_pid=$!
  m1b_register_runner "$proxy_pid" "$proxy_status"
  m1b_wait_runner_port "$proxy_pid" 18127 'smoke hold proxy'
  export M2A2_CLICKHOUSE_URL=http://127.0.0.1:18127
  start_processor smoke
  date +%s%N > "$evidence_dir/active-start-unix-ns.txt"
  m1b_wait_runner_file "$proxy_pid" "$task_dir/hold-ready.json" 'selected ledger response' "$evidence_dir/hold-proxy.txt"
  offset > "$evidence_dir/hold-frontier.json"
  python3 - "$evidence_dir/hold-frontier.json" <<'PY'
import json,sys
row=json.load(open(sys.argv[1]))
assert row['status'] == 'absent' or (row['status'] == 'committed' and row['offset'] <= 0)
PY
fi
expected=$(python3 - "$evidence_dir/receipts.json" <<'PY'
import json,sys
records=json.load(open(sys.argv[1]))['receipts']
assert records and all(r['outcome']=='acknowledged' for r in records)
print(len(records))
PY
)
rounds=600
[[ "$mode" != s0 ]] || rounds=450
for _ in $(seq 1 "$rounds"); do
  m1b_require_runner "$processor_pid" 'smoke processor'
  committed=$(offset)
  observed_end=$(end)
  if python3 - "$committed" "$observed_end" "$topic" "$expected" <<'PY' >/dev/null 2>&1; then break; fi
import json,sys
row=json.loads(sys.argv[1]); parts=sys.argv[2].strip().split(':')
assert len(parts)==3 and parts[0]==sys.argv[3] and parts[1]=='0'
assert int(parts[2]) >= int(sys.argv[4])
assert row['status']=='committed' and row['offset']==int(parts[2])
PY
  sleep .2
done
offset > "$evidence_dir/offset-final.json"
end > "$evidence_dir/end-final.txt"
python3 - "$evidence_dir/offset-final.json" "$evidence_dir/end-final.txt" "$topic" "$expected" <<'PY'
import json,sys
r=json.load(open(sys.argv[1])); t,p,e=open(sys.argv[2]).read().strip().split(':')
assert (t,p)==(sys.argv[3],'0') and int(e)>=int(sys.argv[4])
assert r['status']=='committed' and r['offset']==int(e)
PY
if [[ "$mode" == s0 ]]; then
  while (( $(date +%s) - active_started < 22 )); do
    m1b_require_runner "$processor_pid" 'S0 statistics observation'
    sleep .5
  done
  (( $(date +%s) - active_started <= 35 )) || { echo 'S0 active observation exceeded cap' >&2; exit 1; }
fi
stop_processor
if [[ "$mode" == s1 ]]; then m1b_stop_runner "$proxy_pid"; fi
capture smoke
reduce smoke
snapshot=$(snapshot_dir smoke)
rebuild=$(cat "$evidence_dir/rebuild-smoke-path.txt")
m1b_generation_as "$task_dir" processor "$rawobserver_bin" localhost:29096 "$topic" "$expected" > "$evidence_dir/broker-sources.jsonl"
dlq_end=$(docker exec -e KAFKA_HEAP_OPTS=-Xmx128M "$kafka" kafka-get-offsets --bootstrap-server localhost:9092 --command-config /task/creds/admin.properties --topic "$dlq")
python3 - "$dlq_end" "$dlq" "$evidence_dir/dlq-end.json" <<'PY'
import json,sys
topic,partition,offset=sys.argv[1].strip().split(':')
assert topic==sys.argv[2] and partition=='0'
open(sys.argv[3],'w').write(json.dumps({'topic':topic,'partition':0,'offset':int(offset)})+'\n')
PY
python3 scripts/m2a2_smoke_oracle.py "$evidence_dir" "$snapshot" "$rebuild" "$topic" "$id" > "$evidence_dir/assertions.json"
mkdir -p "$evidence_dir/sealed"
cp -a -- "$snapshot" "$rebuild" "$evidence_dir/sealed/"
# This marks completion of the fixture's independent oracle and sealed
# evidence. It is intentionally distinct from staged-finished (submission
# staging) and from sampler-status. The workflow stops the sampler only after
# this script and its cleanup trap return.
date +%s%N > "$evidence_dir/../fixture-finished-unix-ns.txt"
