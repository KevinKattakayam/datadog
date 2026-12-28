# M1B CI correction evidence — 2026-12-12

Candidate inspected: `0d266385ffd6fab69b1045ee4993a3efe189271c` on `validation/m1b-ci`.

Run `48961253179` public artifact metadata was retrieved with `curl` from the GitHub REST API (exit 0), saved in `github-artifact-metadata.json`. It matches the supplied two artifact IDs, SHA-256 digest fields, and head revision. The distributed ZIP retrieval returned HTTP 401, `Requires authentication`; the CLI's configured token is invalid. Neither ZIP was downloaded or independently hashed. The reported six passes and three scenario failures are user-supplied run findings, not locally reexecuted outcomes.

Local host: 8 GiB RAM, Asia/Kolkata; no Docker workload started. `python3 scripts/resource_preflight.py static` exited **2** with 3,691,925,504 bytes effective headroom and the reason `more than 1 GiB swap already occupied`. The unchanged gate denied lightweight executable tests and compilation; no Go or Rust test or distributed fixture was run. No admission retry was made.

Read-only integrity checks: all 25 `bench/results` files match `docs/v2/evidence/tracked-inventory.json` SHA-256 entries. `git diff --check` exited 0 before commit. The correction is a candidate until a separately admitted hosted run executes all nine scenarios and its raw artifacts are reviewed. The ledger flag remains disabled.
