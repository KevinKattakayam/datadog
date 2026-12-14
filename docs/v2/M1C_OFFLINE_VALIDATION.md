# M1C Phase 1 hosted offline validation candidate

Status: **workflow prepared locally; no hosted run or executable result**. The M1B hosted distributed and security revisions remain accepted independently. This workflow exercises only the M1C standard-library reference oracle and synthetic evidence. It does not establish a real ClickHouse snapshot, publisher visibility, deployed ACLs or Phase 2 readiness by itself.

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

No remote publication or run is authorized by this preparation. After accepted C1 evidence, C2 still requires the controlled writer quiet point, exact export/source membership, two-scan seal and pinned ClickHouse execution described in `M1C_ARCHITECTURE_CONTRACT.md`. The offline fixture's `sealed: true` field is a test declaration, not proof that a database was frozen.
