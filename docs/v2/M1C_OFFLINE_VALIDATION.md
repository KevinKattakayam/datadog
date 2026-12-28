# M1C Phase 1 hosted offline validation candidate

Status: **C1 accepted for revision `62fec0ea8c143ac3b14c59461d460bc71e621328`**. Hosted run [49244053786](https://github.com/KevinKattakayam/datadog/actions/runs/49244053786), artifact ID `16730398656`, developer-supplied independently verified archive SHA-256 `36ac19918ec1c2fbc10243a068e40b5f5e0589041f36c30414004659876f2f0b`. The archive bytes were not available for fresh local inspection in this C2 work session. Reported gates: static admission, Python compilation, 16/16 oracle tests, 8/8 representative assertions, 25/25 benchmark files and four independently recalculated semantic checksums. This accepts the offline reference for that revision; it does not establish a real ClickHouse snapshot or publication visibility.

## Scope and trigger

`.github/workflows/m1c-offline-validation.yml` runs on a push to **only** `development/m1c-replay-safe-rollups`, on the existing standard `ubuntu-24.04` runner. It has read-only repository permission, no secrets, no toolchain installation, no Docker and no service workloads. The repository's existing CI workflow triggers on `master`; M1B distributed and security workflows trigger on their own validation branches. Preparing this local file does not trigger any run.

The hosted gates, in order, are:

1. Record exact Git revision, Python version, workflow copy, source SHA-256 and commands.
2. Run unchanged `python3 scripts/resource_preflight.py static`; denial skips executable checks and fails the final matrix.
3. Compile-check the oracle, its tests and the synthetic evidence exporter with `python3 -m py_compile`, directing bytecode cache to the runner's temporary directory.
4. Execute `python3 -m unittest -v scripts/test_m1c_reference.py`. Require a zero process exit, the explicit `Ran 16 tests` line and an exact `OK` line; failures and skips cannot qualify.
5. Generate four bounded synthetic result files with `python3 scripts/m1c_offline_evidence.py m1c-offline-artifacts/representative`; require eight explicit assertions. The files expose canonical/conflict identities, physical and source counts, aggregate rows and semantic checksums, without private runtime data.
6. Independently compare the exact set of 25 `bench/results/` paths, byte lengths and SHA-256 values to `docs/v2/evidence/tracked-inventory.json`.
7. Require every gate outcome to be `success`. The final matrix fails on a mandatory failure or skip. Upload explicit bounded artifacts on success **or failure**.

Each executable step writes its command exit status and prints retained output to the job log. The test and representative-evidence steps also retain their acceptance-assertion gate exits. The benchmark report includes every historical path, actual byte count, actual SHA-256 and match result. The artifact upload includes the admission result and final outcome matrix even after an earlier gate fails, subject to the checkout and upload service being available. Retention is seven days.

## Review before C1 acceptance

For the exact hosted revision, verify artifact integrity and compare `revision.txt` with the workflow commit. Read `preflight.json`, `python-compile-exit.txt`, `tests.txt`, `tests-exit.txt`, `tests-gate-exit.txt`, `representative/assertions.txt`, all four representative JSON results, `benchmark-integrity.json` and `outcomes.txt`. Confirm baseline count 3/sum 6/min 1/max 3/average 2; repeated physical attempt count 1→2 with one source and unchanged semantic checksum; and a later conflict that removes the identity while retaining the prior as-of result. Require 16/16 tests, eight/eight representative assertions, 25/25 benchmark hashes, and every outcome `success`. A green job without these artifacts is insufficient.

The preparation itself did not authorize a push or run; the separately reported hosted run above supplied C1 acceptance evidence. C2 still requires the controlled writer quiet point, exact export/source membership, two-scan seal and pinned ClickHouse execution described in `M1C_ARCHITECTURE_CONTRACT.md`. The offline fixture's `sealed: true` field is a test declaration, not proof that a database was frozen.
