# M2A-2 C1-3 local oracle validation

Source revision before this work: `f5921dba4ec007855e1aab8045fed545f6d7d46b` on `development/m2-resource-adaptive`. Existing working-tree changes were retained. No Docker, Kafka, ClickHouse, hosted workflow, build, or distributed workload was started.

## Admission

`static-preflight.json` is a sanitized summary of the actual
`python3 scripts/resource_preflight.py static` output. It preserves the
admission result and exit code, incremental estimate, reserve, effective
headroom (4,393,238,528 bytes), occupied swap, workspace/temporary disk
availability, CPU affinity/load, and admission reasons. Absolute paths,
cgroup/session identifiers, full memory details, and process-list data were
removed. The final recorded admission was **ADMITTED**, exit `0`, and ran
immediately before the final C1 regression execution. An earlier static
admission also exited `0` before initial checks. No production workload
profile was requested.

## Executed checks

| Command | Result |
| --- | --- |
| `python3 -m unittest discover -s scripts -p 'test_m2a2_c1*.py'` | PASS, 71 tests, 0 failures, 0 skips. Includes the 48 existing focused C1 tests and synthetic full-size 1,600-identity oracle coverage. |
| `python3 -m unittest scripts.test_m1c_reference scripts.test_m1c_snapshot_export scripts.test_m1c_broker_capture scripts.test_m1c_publication` | PASS, 35 tests. |
| `python3 -m unittest scripts.test_m2a2_smoke` | PASS, 10 passed, 1 skipped. |
| `python3 -m py_compile` on the C1 oracle, C1 tests/fixture/schedule, and M1C reference/publication/snapshot/capture modules | PASS. |
| `bash -n scripts/m2a2_c1_infra.sh scripts/m1b_ci_cleanup.sh scripts/m1b_ci_kafka_auth.sh` | PASS. |
| Local Markdown target check on the two C1 docs | PASS. |
| Changed-file whitespace/final-newline check and `git diff --check` | PASS. |
| `bench/results/` comparison with `docs/v2/evidence/tracked-inventory.json` | PASS, all 25 paths, sizes, and SHA-256 digests match. |

One exploratory host-regression invocation included the nonexistent module `scripts.test_m2a2_smoke_oracle`; that invocation exited 1 during test-module import after 35 tests had passed. It was corrected to the checked-in `scripts.test_m2a2_smoke` module, which passed with the one pre-existing skip shown above. No test case failed.

## Scope and limits

The oracle regression inputs are synthetic test data. They verify the independent report logic and do not count as C1 runtime evidence. Actual distributed execution remains unvalidated: local production workload admission had previously been denied, and required prebuilt binaries are unavailable. This work does not make C1 feasible, accept calibration, or accept M2A-2. Hosted broker-backed evidence and raw-artifact review remain required.
