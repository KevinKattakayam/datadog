# M1B run 11 process-lifecycle correction — 2026-12-13

Starting revision: `d8455b6127d87769a126541761ffd24e77f61340` on `validation/m1b-ci`. Run `49144026453` artifact findings and SHA-256 verification were supplied by the user; no hosted artifacts were downloaded locally. Seven distributed scenarios passed; generation failed at first processor shutdown, then compatibility encountered the leaked ingestor on port 18080.

## Root cause and identity evidence

The old backgrounded subshell function placed an outer shell between `$!` and `run_bounded.py`. A local bounded substitute reproduced `registered_pid=5`, `monitor_pid=6`, `group_stopped=false` while active; it later exited naturally with `group_stopped=true`. This was a PID mismatch, not a Kafka or application correctness failure.

After the direct-subshell launch correction, a bounded loopback substitute produced `registered_pid=62583`, `monitor_pid=62583`, `port=33595`, exit 0, `group_stopped=true`, and immediate bind reuse of port 33595. `host-process-cleanup.json` reported `registered_count=1, verified=true`. The expanded executable test also launched ingestor and processor substitutes sequentially on the same port, checked their distinct file-backed principals, verified both monitor identities and final group cleanup, and confirmed an unrelated test-owned process remained alive until explicitly stopped by the test.

## Validation

- `python3 scripts/resource_preflight.py static`: exit 0 immediately before the final lightweight suite; raw output in `static-preflight.json`.
- `python3 -m unittest -v scripts/test_m1b_ci_lifecycle.py scripts/test_m1b_process_lifecycle.py scripts/test_m1b_ci_oracles.py`: exit 0, **33 passed** (29 prior plus four lifecycle/gate cases). A missing monitor executable produced unverified cleanup. A failed host cleanup prevented the next-fixture sentinel; a scenario failure with verified cleanup was allowed, and a skipped pre-initialization scenario was classified separately.
- `bash -n scripts/m1b_ci_generation.sh scripts/m1b_ci_generation_principal.sh scripts/m1b_ci_processes.sh`: exit 0.
- `/usr/bin/python3` PyYAML parse of `.github/workflows/m1b-distributed-manual.yml`: exit 0; nine acceptance scenarios and nine host-cleanup gates retained.
- `git diff --check`: exit 0.
- All 25 `bench/results` SHA-256 entries matched `docs/v2/evidence/tracked-inventory.json`.

`python3 scripts/resource_preflight.py m1b-distributed-small` exited **2**. The raw report in `distributed-preflight.json` records 2,916,880,384 bytes effective headroom, below the profile's memory-plus-reserve requirement, and Docker socket permission denial (`container inventory unavailable`). No local Kafka, ClickHouse, generation or compatibility workload started. The corrected distributed path remains unverified until a separately authorized admitted hosted run and raw artifact review. The V2 ledger flag remains disabled.
