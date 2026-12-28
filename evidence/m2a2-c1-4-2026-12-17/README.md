# M2A-2 C1-4 local regression evidence

Candidate revision: `f5921dba4ec007855e1aab8045fed545f6d7d46b` (working tree contains preserved uncommitted C1 changes).

## Admission

`python3 scripts/resource_preflight.py static` exited 0 and admitted the
static-check profile. The receipt summary is in `static-preflight.json`; the
full host inventory was returned by the command in this session.

## Executed checks

- `python3 scripts/test_m2a2_c1_measure.py -v`: 11 passed. This includes full-size
  1,600-identity steady and burst evidence evaluated through `evaluate_arm`, a
  full matched pair evaluated through `compare_pair` and the actual arm/pair
  CLIs, deterministic serialized report checks, plus mutation regressions.
- Existing C1 regressions (`test_m2a2_c1_fixture.py`, `test_m2a2_c1_schedule.py`,
  `test_m2a2_c1_infra.py`, `test_m2a2_c1_evidence_infra.py`,
  `test_m2a2_c1_oracle.py`, `test_m2a2_c1_production_adapter.py`): 71 passed.
- Relevant host regressions for M1C reference, snapshot, publication, read,
  broker capture, M2 resource sampler and M2 smoke: 75 passed, one skipped
(`test_response_hold_preserves_upstream_reply`, local loopback listener blocked
by sandbox).
- `scripts/test_m1c_reducer.py` was excluded from the passing regression run:
  its class setup requires the unavailable compiled reducer binary.
- Python compilation of changed Python sources passed.
- `bash -n` for the affected C1/M1B shell helpers passed.
- Relative documentation links in the new measurement document: 0 checked,
  0 broken. The document has no relative links.
- `git diff --check` passed.
- `python3 scripts/m1c_benchmark_integrity.py` reported 25/25.

The initial attempt to include `test_m1c_reducer.py` in the combined host run
reported the expected missing `M1C_REDUCER_BIN` setup error. No compiled
reducer, Docker, Kafka or ClickHouse workload was run.

## End-to-end synthetic coverage

The reusable test builder extends the accepted C1 oracle synthetic fixture with
admission, process/sampler lifecycle, 81 one-second resource samples, genuine
native generations, ClickHouse counters, launch/config digests, bounded-runner
receipts, container cgroup receipts, drain frontiers and cleanup evidence. Each
package is marked `synthetic-test-data.json`. Both arm reports are `PASS`; the
pair CLI report is `FEASIBLE` and keeps `overall_m2a2_acceptance` at
`NOT_ACCEPTED`.

Negative mutations cover stale/repeated statistics, missing samples/window,
unverified identity and verified disappearance, timestamp ordering, zero
amplification denominators, overlapping categories/shared cgroup scope,
invalid duration counters, insufficient burst queue stimulus, quiet-window
offers, incorrect offer counts, late sends, acknowledgement and durable
membership mismatches, incomplete populations, resource events, cleanup and
evidence-cap failure, correctness INCOMPLETE/FAIL, missing/malformed evidence,
BLOCKED admission and failure precedence. Pair mutations cover semantic and
payload mismatch, binary/source/config/sampler/harness/topic-generation
mismatch and missing admission. Negative expected outcomes and reason presence
are asserted.

## Production compatibility and limitations

Inputs were traced to the adapter’s retained outcome, admission, offer,
launch/identity, runner log, cleanup, container-final-state/cgroup, sampler,
and drain receipts. The processor launch receipt’s topic, group and expected
topic generation are checked against the independent correctness frontier.
Sampler source and harness digests bind the code actually used; units and clock
domains are checked by the evaluator. Regression review corrected acceptance
of the real `oom_kill` cgroup event key, cross-checks final drain
membership/frontiers against the independent oracle, and makes pair comparison
safe when an arm report has no nested measurement data. No unavailable
measurements were synthesized into production paths.

Synthetic PASS/FEASIBLE results validate evaluator behavior only. Actual
distributed execution, hosted artifact review, and prebuilt production
component compatibility remain unvalidated. M2A-2 remains **NOT ACCEPTED**.

## C1-5 hosted workflow preparation and local validation

The dedicated workflow candidate is `.github/workflows/m2a2-c1-calibration.yml`.
Its scope, workload order, resource estimate, deadlines, evidence budget,
cleanup and review limitations are in `docs/v2/M2A2_C1_HOSTED_VALIDATION.md`.
It is restricted to push/manual execution on
`validation/m2a2-c1-calibration`; it has not been published, dispatched, or
run. No local Docker, Kafka or ClickHouse workload was started.

The final fresh local `python3 scripts/resource_preflight.py static` passed
(exit 0; effective headroom 4,401,025,024 bytes). The C1-5 receipt is a
sanitized summary of the actual static admission observations. It preserves
the admission result and exit code, incremental estimate, reserve, exact
effective headroom (4,401,025,024 bytes), occupied swap, workspace/temporary
disk availability, CPU affinity/load, and reasons. Absolute paths,
cgroup/session identifiers, full memory details, and process lists are
excluded. The JSON receipt and exit code are retained alongside this record in
`c1-5-static-preflight.json` and `c1-5-static-preflight.exit`. It records the
static profile admission only and is not workload admission.

The combined available host regression run covered 215 unique cases. Its first
sandboxed attempt reported 205 passes, nine loopback-bind errors in
`test_m1b_process_lifecycle.py`, and one sandbox skip in the S0/S1 response-hold
test. The required socket-dependent subset was rerun with sandbox restrictions
lifted: `test_m1b_process_lifecycle.py` and `test_m2a2_smoke.py` passed 25/25,
including all nine former bind errors and the former skip. Across the combined
run and focused rerun, the unique suite therefore passed 215/215 with no
remaining failures or skips. This includes 82 C1 regressions and the selected
M1B/M1C, sampler, S0/S1 smoke, and Docker-admission host suites. The
compiled-binary `scripts/test_m1c_reducer.py` integration suite was not run
locally because the reducer binary is unavailable; the hosted candidate builds
that binary before invoking the suite.

The seven C1 modules were also rerun together after workflow preparation:
`test_m2a2_c1_fixture`, `test_m2a2_c1_schedule`, `test_m2a2_c1_infra`,
`test_m2a2_c1_evidence_infra`, `test_m2a2_c1_production_adapter`,
`test_m2a2_c1_oracle`, and `test_m2a2_c1_measure`: **82/82 passed**.

Python compilation passed for the C1 evaluator/adapter, changed resource
sampler/preflight and affected tests. Bash syntax passed for the changed C1,
M1B and C5/S0/S1 helpers. Workflow YAML parsed; branch, permissions,
concurrency, timeout, final-gate and always-upload assertions passed, and all
11 embedded shell blocks passed `bash -n`. Seven relative documentation links
were checked with zero broken links. `git diff --check` and a whitespace and
credential scan over all 36 candidate paths passed. The 36 candidate files
total 592,193 bytes; the two dated C1 evidence directories total 24,094 bytes,
with no C1 evidence file exceeding 32 MiB. Historical benchmark
integrity remained 25/25; its machine-readable report is
`c1-5-benchmark-integrity.json`.

The workspace also contains old Git-ignored build outputs (`bin/ingestor` and
`processor/target/` files last modified in October/April 2026). They are not
part of the candidate, were not executed or changed, and are not uploaded by
the workflow. No tracked or untracked historical `bench/results` path changed.

The consolidated review found one concrete production adapter integration
defect: the service initializer required the topic identity executable via
`C1_TOPICID_BIN`, but the production adapter invokes helpers in isolated
subprocesses and did not propagate that variable. The adapter now passes the
absolute configured topic identity executable as the helper's fourth argument;
the infrastructure accepts that explicit argument while retaining the
environment fallback used by existing helper tests. Its regression passed in
the host suite. This corrects only the C1-5 integration path; it does not
constitute runtime validation.

Full Go/Rust builds and unit suites, the actual reducer integration suite,
distributed C5/S0/S1 compatibility runs, fresh per-arm C1 admission and the
steady/burst runtime pair remain hosted-only prerequisites. The workflow is a
candidate, not evidence that these gates pass. Overall M2A-2 remains
**NOT ACCEPTED**.
