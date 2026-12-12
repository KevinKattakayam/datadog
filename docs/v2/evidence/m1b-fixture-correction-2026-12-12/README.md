# M1B distributed fixture correction — 2026-12-12

Starting revision: `e6b250e1550cc528475030f823db5ebd7a673b7e` on `validation/m1b-ci`. Target run: `49002886323`. The run's artifact inspection and six passing scenario results were supplied by the user; no artifact download or hosted workload was repeated locally.

Environment: local 8 GiB host, Python 3.12, loopback socket access used for the existing process lifecycle tests. `python3 scripts/resource_preflight.py static` exited 0 immediately before the lightweight suite; its full output is `static-preflight.json`.

Validation commands and outcomes:

- `python3 -m unittest -v scripts/test_m1b_ci_lifecycle.py scripts/test_m1b_process_lifecycle.py scripts/test_m1b_ci_oracles.py`: exit 0, **27 passed** (22 existing plus 5 oracle tests). The expanded suite covers structured rebalance events and fresh Unix-second HTTP inputs.
- `bash -n scripts/m1b_ci_rebalance.sh scripts/m1b_ci_generation.sh scripts/m1b_ci_compat.sh`: exit 0.
- `python3 -c 'import yaml; ... yaml.safe_load(...) ...'` for `.github/workflows/m1b-distributed-manual.yml`: exit 0, two jobs parsed.
- `git diff --check`: exit 0.
- SHA-256 comparison of all 25 `bench/results` files against `docs/v2/evidence/tracked-inventory.json`: exit 0, zero mismatches.

No Go/Rust compilation, container fixture, distributed scenario, push, deployment or ledger activation was performed. The three corrected scenario gates remain unverified for this revision until a separately authorized hosted run and raw artifact review.
