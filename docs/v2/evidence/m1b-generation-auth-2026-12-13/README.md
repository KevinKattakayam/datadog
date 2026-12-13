# Generation fixture credential correction — 2026-12-13

Starting revision: `d8a6676ab493bd1c345d2d12966980f8c938eb5f` on `validation/m1b-ci`. The user supplied independently verified artifacts for GitHub Actions run `49008658758`, attempt 2: eight distributed scenarios passed, while the forged raw-topic producer failed with `TOPIC_AUTHORIZATION_FAILED`. No hosted artifact was downloaded or reexecuted locally.

Confirmed cause: `m1b_ci_generation.sh` previously exported the processor principal for authenticated OffsetFetch and then inherited it for the forged producer. The broker correctly denied that principal raw-topic Write. The fixture now scopes ingestor identity to raw publication and topic-ID queries, and processor identity to processor launches and group-offset queries. The forged payload is checked against the captured authorized ledger row before publication. No ACL or production application code changed.

Local environment: 8 GiB host; Python 3.12; loopback access for process lifecycle regressions. `python3 scripts/resource_preflight.py static` exited 0 immediately before the final lightweight suite; full output is `static-preflight.json`.

Validation:

- `python3 -m unittest -v scripts/test_m1b_ci_lifecycle.py scripts/test_m1b_process_lifecycle.py scripts/test_m1b_ci_oracles.py`: exit 0, **29 passed** (22 existing lifecycle and seven oracle cases). Includes behavioral credential transitions, producer-failure propagation and forged-payload preservation.
- `bash -n scripts/m1b_ci_generation.sh scripts/m1b_ci_generation_principal.sh`: exit 0.
- `/usr/bin/python3` PyYAML parsing of `.github/workflows/m1b-distributed-manual.yml`: exit 0, two jobs. Structural check: nine scenario gates and cleanup steps retained.
- `git diff --check`: exit 0.
- SHA-256 comparison of all 25 `bench/results` files with `docs/v2/evidence/tracked-inventory.json`: exit 0, zero mismatches.

No Docker or compilation workload ran locally. The final forged-header case and overall nine-scenario acceptance remain **unverified for this correction revision** until a separately authorized hosted run and exact artifact review. The V2 ledger flag remains disabled.
