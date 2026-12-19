# M2A-2 C1 hosted validation

## Accepted C1 feasibility calibration — run 50463410604

Run [50463410604](https://github.com/KevinKattakayam/datadog/actions/runs/50463410604), source `fcc6f552acb8fa9b4bed3ad6284cf41c41cc25a0`, artifact `17300267351`, is **FEASIBLE for the registered C1 calibration only**. The downloaded archive was retained at `/home/kevin/Downloads/m2a2-c1-calibration-50463410604-1.zip`, verified against SHA-256 `1046cc94b33683305a4e16c82c9dfcd60e777181decd6e123c5fd56994902027`, and extracted without modifying the archive to `/tmp/c1-run-50463410604-artifact/`.

Both arms offered and received HTTP acknowledgements for all 1,600 registered identities. Independent correctness, per-arm measurement, cleanup and the matched-pair evaluator passed; final calibration outcome was FEASIBLE with no rejection reasons. The run is one feasibility pair and contributes zero of the three formal repetitions required for a budget characterization. Overall M2A-2 remains **NOT ACCEPTED**.

| Measure | Steady | Burst |
| --- | ---: | ---: |
| Acknowledged offers | 1,600 / 1,600 | 1,600 / 1,600 |
| First request duration | 161.260 ms | 149.388 ms |
| Maximum sender lateness | 111.318 ms | 124.444 ms |
| Acknowledgement latency p50 / p95 | 1.926 / 3.011 ms | 1.597 / 2.549 ms |
| Consumer native generations | 39 distinct | 40 distinct |
| Consumer queue peak | 407 bytes / 1 record | 0 bytes / 0 records |
| Valid consumer zero observations | 66 | 80 |
| Native active / quiet windows covered | n/a | active 0, 2, 4, 6; quiet 1, 3, 5, 7 |
| Qualifying one-second samples | 79 / 80; maximum gap 1.010 s | 79 / 80; maximum gap 1.010 s |
| Process-group CPU during observation | 1.16 CPU-seconds | 0.89 CPU-seconds |
| Sampled processor RSS peak | 20,615,168 bytes | 20,566,016 bytes |
| Kafka memory peak / limit | 449,372,160 / 805,306,368 bytes | 472,363,008 / 805,306,368 bytes |
| ClickHouse memory peak / limit | 343,486,464 / 805,306,368 bytes | 256,528,384 / 805,306,368 bytes |
| ClickHouse request mean / peak concurrency | 50.59 ms / 1 | 52.10 ms / 1 |

Both runs had 79 qualifying process/cgroup samples, zero limit events, no OOM kill, zero ClickHouse request failures/timeouts, and verified container removal. The Kafka and ClickHouse service containers were each capped at 768 MiB with 256 PIDs; the cgroup scope was shared with the sampler. Overall retained evidence measured 22,450,952 bytes against a 201,326,592-byte workflow cap; the ZIP is 4,272,373 bytes. The sampler interval was one second; processor native Kafka statistics were configured at 2,000 ms.

The retained Prometheus samples report `processor_native_queue_callback_delay_seconds` as zero for every valid observation in both arms (85 steady and 86 burst metric samples). The implementation stores this delay at whole-second resolution, so these observations mean generation and callback receipt fell in the same reported second; they do not bound subsecond callback cost. The run does not separately measure callback execution CPU time. Process-group CPU, request latency, RSS and owned-memory observations show no obvious measurement failure, but one pair cannot establish that the 2-second statistics cadence has negligible overhead or isolate its causal cost. Any overhead conclusion is descriptive, not a matched instrumentation-on/off comparison.

Burst queue observations were valid zeros. They satisfy the revised occupancy measurement rule and do not establish positive queue pressure, prove the queue never grew between snapshots, or demonstrate saturation. The successful matched pair closes only C1 feasibility calibration; it is not a formal repeated baseline and does not select production resource budgets.

Earlier failed and inconclusive C1 results below remain unchanged historical records.

---

## Historical C1 candidate record

Status: **hosted attempt 50083963339 completed the steady workload with 1,600
acknowledged identities and a 1,600/1,600 committed/log-end frontier, then the
independent correctness oracle rejected the production broker envelope. The
original hosted correctness result was FAIL and burst was not started. A
corrected local replay of the retained, unchanged steady evidence now passes
correctness, while measurement evaluation is INCONCLUSIVE because the retained
artifact lacks `host-process-cleanup.json`. This is a retrospective source
correction and evidence check, not a new hosted success. Calibration feasibility
is not established; M2A-2 remains NOT ACCEPTED.**
The candidate workflow is `.github/workflows/m2a2-c1-calibration.yml` and is
restricted to `validation/m2a2-c1-calibration`. A workflow dispatch from any
other ref is skipped by the job-level ref guard. It has no pull request, main,
master, or development-branch trigger. The fixed concurrency group prevents
overlapping runs, and cancellation does not replace a run already in progress.

## Production broker-envelope mismatch: run 50083963339

Hosted run [50083963339](https://github.com/KevinKattakayam/datadog/actions/runs/50083963339)
passed admission, 240 host tests, Go/Rust/reducer tests, production builds, C5,
and S0/S1. Its steady arm completed all 1,600 offers and acknowledgements, and
the observed committed-next/log-end frontier was 1,600/1,600. The independent
oracle then returned correctness `FAIL` because its exact Kafka field set did
not include the two fields emitted by production `PrepareEnvelope`:
`identity_kind` and `ingested_at_ms`. The adapter records `identity_kind` as
`client` for ID-bearing scalar-v2 events and records the boundary attempt time
as integer Unix milliseconds. That field is excluded from semantic hashing,
but it remains part of the exact broker envelope.

The oracle now requires the exact production scalar-v2 field set and JSON types,
requires `identity_kind="client"`, and checks each integer `ingested_at_ms`
against that identity's offered/acknowledged monotonic interval bridged to Unix
time by the fixture's bracketed clock anchor and its measured uncertainty. It
continues to independently recompute semantic hashes, verify the trusted
tenant and source-generation header, reject duplicate JSON keys and unknown or
missing fields, and compare original broker bytes with physical ledger payload
bytes. Synthetic steady and burst fixtures now emit this production-shaped
envelope and matching ledger bytes.

Replaying the retained original steady evidence exposed one additional exact
receipt mismatch: both the drain's ledger receipt and `ledger-count-final.json`
contain `observed_unix_ns`. The oracle now requires and cross-checks that
timestamp between drain start/completion, the final count receipt, and the
observed frontier. This is a separate evidence-contract correction; it does
not change membership or correctness expectations.

The corrected oracle was run against the retained artifact without modifying
it and returned correctness `PASS` across all ten invariants, including exact
1,600 broker membership, durable/canonical membership, snapshot integrity,
hour/day aggregates, and reducer provenance/results. The measurement evaluator
initially exposed a separate provenance inventory mismatch: the actual
registered fixture digest inventory includes
`scripts/m2a2_c1_workflow_gate.py`, but the measurement evaluator's required
inventory omitted it. That exact required digest was added without weakening
digest verification. Re-evaluation then reached the retained lifecycle checks
and returned `INCONCLUSIVE` because the original artifact lacks required
`host-process-cleanup.json`; no measurement `PASS` is claimed. The original
hosted oracle failure and stopped pair remain the run's outcome; this replay
does not start burst or retroactively make the hosted calibration feasible.

## First hosted attempt and correction

Hosted run `50048118436` (job `154287282652`) verified static admission and
passed the 215 host regressions, ingestor Go tests, reducer Go tests, Rust tests
(74 passed, 2 ignored), benchmark integrity, and fallback cleanup. The SDK Go
suite failed before production builds because the workflow ran
`(cd sdk && go test -p 1 -count=1 ./...)`, while the module is at `sdk/go/go.mod`.
Consequently production builds and both distributed calibration arms were
skipped and the final calibration outcome was `BLOCKED`. The correction changes
that command to `(cd sdk/go && go test -p 1 -count=1 ./...)` and adds a small
workflow-path regression asserting every Go test/build command starts in a
directory containing its module. This correction has not been pushed or run on
GitHub; local checks do not validate a hosted rerun.

The next hosted attempt, run `50051047259` (commit
`be6941f683804aae5499fd2aefaef4c6b25490cd`), passed static admission and all
216 host tests, including the SDK module-path regression. The host gate then
failed because it still required the exact summary `Ran 215 tests`; the added
regression made the real count 216. The run correctly ended `BLOCKED`, and the
Go/Rust unit suites, builds, compatibility fixtures, and C1 arms were skipped.
Its retained artifact confirms `host_tests=0`, the 216-test `OK` summary,
benchmark and cleanup success, and the workflow-level `BLOCKED` outcome.

The following hosted attempt, run `50057438650` (commit
`3ffb6594bc9ad78587e5a5de0e523dda89a48cca`), passed compilation, shell syntax,
and all 224 host tests, but the test gate failed. Several tests print diagnostics
to stdout before unittest writes the standalone `ok` result to stderr. Because
the workflow merged both streams, the parser interpreted sampler JSON,
`M1C_READ_DISABLED`, and TLS-oracle output as test result text. The run was
classified `BLOCKED`; Go/Rust suites, builds, compatibility fixtures, and C1
arms were skipped. Its retained 20,672-byte artifact recorded `host_tests=0`,
`test_gate=1`, and the `BLOCKED` outcome.

The corrected `scripts/m2a2_c1_test_gate.py` now parses each test identity as a
stateful record and accepts only a complete standalone unittest result marker
for that active test. It rejects missing, duplicated, malformed, failing,
errored, skipped, or unexpected-success results; enforces one valid summary,
exact result/summary count equality, required module coverage, a successful
test-process exit, the minimum of 216 host tests or 8 reducer integration tests,
and a final unskipped `OK`. The workflow now captures unittest's stderr result
stream separately from stdout diagnostics for both suites, while retaining both
files. The same parser handles the previously merged verbose log format.

Run `50061003985` (commit `00f751049bf8b0c123e9ad4d1578e09295321314`) passed
232 host tests, Go unit suites, the eight-case reducer integration suite,
74 Rust tests (2 ignored), and all Go production builds. The production build
gate then failed at a redundant reducer copy: the source
`$GITHUB_WORKSPACE/c1-build/reducer` and destination `c1-build/reducer` were the
same file, so `cp` exited 1 under `set -e`. This occurred before the Rust
production build. C5, S0/S1, and both C1 arms were skipped, and the final
outcome was `BLOCKED`.

The correction reuses the reducer binary produced by the prior unit step and
checks it with `test -x "$GITHUB_WORKSPACE/c1-build/reducer"`, without copying
or rebuilding it. It also checks the Cargo output and all six final production
binaries are executable before SHA-256 recording. Targeted workflow regressions
bind the reducer build path to its reuse check and downstream fixture paths,
assert there is no same-path copy, and exercise failure when the reducer binary
is missing. Go output paths, Rust output path, checksum recording, and C5,
S0/S1, and C1 consumer paths were reviewed against the workflow commands and
checked-in targets. No other concrete path or sequencing defect was found.

Local targeted verification after this correction passed: fresh static
admission (exit 0); workflow path and binary reuse regressions (4/4); Python
compilation; workflow YAML validation; all 11 embedded shell blocks via
`bash -n`; documentation links; `git diff --check`; and historical benchmark
integrity (25/25). No local production build or Docker, Kafka, or ClickHouse
execution was attempted. A hosted rerun and independent review of retained
evidence remain required.

## Hosted execution order

1. Checkout the exact candidate revision without persisted checkout credentials;
   record the workflow, commit, toolchain versions, harness digests, manifest
   configuration digest, and a static resource-admission receipt.
2. Run all C1 host suites, relevant retained M1B/M1C tests, M2A-1 sampler tests,
   S0/S1 smoke tests, Docker admission diagnostic tests, and Python/Bash syntax
   gates. The hosted socket-dependent lifecycle cases run without the local
   sandbox restriction.
3. Under fresh `go` admission, run complete ingestor, Go SDK, and reducer unit
   suites; build the reducer; and run its actual eight-case reducer integration
   suite. Under fresh `rust-full` admission, run the complete locked processor
   suite. Re-admit before the production Go and Rust builds. Retain SHA-256
   digests of the reducer, processor, ingestor, topic identity, group offset,
   and raw observer binaries. The fixture receives only these built binaries.
4. Run the accepted C5 authenticated Kafka/ClickHouse broker, capture, snapshot,
   reducer, reconciliation, and task-owned cleanup fixture in a separate
   compatibility directory. Then run S0 and S1, sequentially, with their
   established smoke oracle and evidence-cap checks and with the live M2
   sampler. These fixtures are compatibility evidence, separate from C1.
5. Generate one run suffix and event timestamp and run the C1 steady arm first.
   The production adapter performs its own fresh `m2a2-c1` admission before
   task creation. Run the independent C1 correctness oracle and arm measurement
   evaluator on retained evidence. Verify cleanup receipts and absence of the
   task directory, labeled containers, network, and volumes before attempting
   the burst arm. Any unsafe or unverified cleanup stops the pair.
6. Run burst with the same semantic event identities and timestamp, a distinct
   task namespace, and its own fresh admission. Reconcile and measure it, then
   run the actual matched-pair CLI. Only its independently computed `FEASIBLE`
   result passes the calibration gate. Correctness completion alone is not a
   calibration result, and calibration FEASIBLE leaves overall M2A-2
   `NOT_ACCEPTED`.
7. Verify all 25 historical benchmark files and hashes, run task-scoped
   fallback cleanup even after failure, cancellation, or admission denial,
   validate evidence-size budgets, apply the final mandatory-outcome gate, and
   upload bounded evidence even when an earlier step fails.

The production build commands are single-job and admission-gated:

```sh
(cd tools/m1c-reducer && go build -p 1 -o "$GITHUB_WORKSPACE/c1-build/reducer" .)
(cd ingestor && go build -p 1 -o ../c1-build/ingestor ./cmd/server && \
  go build -p 1 -o ../c1-build/topicid ./cmd/topicid && \
  go build -p 1 -o ../c1-build/groupoffset ./cmd/groupoffset && \
  go build -p 1 -o ../c1-build/rawobserver ./cmd/rawobserver)
(cd processor && CARGO_BUILD_JOBS=1 cargo build --locked -j 1)
```

The full Go suites run as `(cd ingestor && go test -p 1 -count=1 ./...)`,
`(cd sdk/go && go test -p 1 -count=1 ./...)`, and
`(cd tools/m1c-reducer && go test -p 1 -count=1 ./...)`. The processor suite is
`(cd processor && cargo test --locked -j 1 -- --test-threads=1)`.

```sh
M1C_REDUCER_BIN="$GITHUB_WORKSPACE/c1-build/reducer" \
  python3 -m unittest -v scripts/test_m1c_reducer.py
```

## Admission, service bounds, and deadlines

The registered C1 admission profile estimates a 2.75 GiB incremental peak and
requires 4.75 GiB effective memory headroom including the unchanged 2 GiB
reserve; its 5 GiB incremental disk estimate requires 7 GiB free including
the disk reserve. The estimate counts the simultaneous 768 MiB Kafka and
768 MiB ClickHouse service ceilings, 384 MiB processor, 128 MiB ingestor and
64 MiB sampler process-group
cancellation ceilings, and 0.6875 GiB for concurrent capture/export/reducer,
client, and daemon overhead. This is a planning envelope, not a measured
guarantee. The standard hosted runner is not presumed to meet it: each arm
must pass the existing independent Docker-aware profile with its original
occupied-swap and cgroup checks. Admission denial is retained and classified
`BLOCKED`; it never starts that arm. No profile or service limit is relaxed.

Kafka and ClickHouse retain the C1 hard memory, swap, CPU, PID and image
contracts. Existing bounded-runner address-space and process-group RSS
cancellation controls remain in force. The job timeout is 270 minutes, with
separate 20-minute host, 55-minute Go/Rust/reducer, 35-minute production build,
20-minute C5, 25-minute S0/S1, 65-minute C1-pair and 10-minute cleanup
deadlines. Each C1 arm is separately bounded to 900 seconds; its registered
sampler, readiness and drain deadlines remain controlled by the adapter,
including the 180-second drain cap.

## Registered workload and outcome gates

Each arm remains exactly 1,600 identities, one authenticated tenant and one
partition, with matched deterministic payloads. Steady is 20 offers/s across
80 seconds. Burst is four 10-second windows at 40 offers/s beginning at
seconds 0, 20, 40, and 60. Both use a common 80-second observation window, a
250 ms sender-lateness threshold, and the unchanged 10-second native-statistics
interval. The production adapter retains 8 MiB decoded source, 16 MiB raw
broker, 32 MiB per-arm retained evidence, and 180-second drain caps. The
independent oracle and measurement evaluator bind the fixture, manifest,
source revision, binary/harness/configuration digests, lifecycle identities,
observed broker frontiers, snapshots, reducer outputs, samples and cleanup.

The aggregate retained artifact budget is 192 MiB: 32 MiB per C1 arm, 32 MiB
for C5, 20 MiB for S0, 60 MiB for S1, and 16 MiB for metadata, test/build logs,
and wrapper diagnostics. Every category and the combined tree is checked;
required evidence is never silently truncated. The artifact excludes built
binaries, credentials, private keys, and unrelated host data. Artifact upload
uses `always()` and a 14-day retention period; the report retains failed,
incomplete, and blocked evidence within the same caps.

The pair evaluator owns `FEASIBLE`, `INCONCLUSIVE`, `BLOCKED`, and `FAIL` with
its existing precedence: contradictory evidence, correctness/resource/cleanup
failure or cap violation is `FAIL`; documented pre-execution admission denial
is `BLOCKED`; otherwise valid missing stimulus or measurement coverage is
`INCONCLUSIVE`; only two correctness-PASS, measurement-PASS, fully matched,
cleaned arms with verified stimulus produce `FEASIBLE`. The workflow writes
`metadata/hosted-candidate-outcome.json` with the pair result, prerequisite
statuses and explicit workflow-level reason. The final gate succeeds only
when every prerequisite and compatibility step passes, the actual pair report
says `FEASIBLE`, and overall M2A-2 remains `NOT_ACCEPTED`. A required
pre-calibration gate failure is reported as `BLOCKED`; a runtime failure or
integrity violation retains `FAIL` precedence, and cleanup or benchmark
integrity failures are `FAIL`.

## Required review before publication

Local checks may validate YAML structure, shell syntax, host regressions,
documentation links, whitespace, and historical benchmark hashes, but do not
prove runner admission or distributed compatibility. Review the complete
artifact from the isolated hosted run before any feasibility claim. A real
broker-backed execution, artifact review, prebuilt-binary provenance, actual
runner admission, and verified cleanup remain outstanding until that run.
This workflow is not the final measurement/repetition workflow and cannot
establish baseline acceptance, capacity, production budgets, adaptive
thresholds, V2 activation, or overall M2A-2 acceptance.

## First C1 distributed startup failure and correction candidate

Hosted run `50076755517` ([run](https://github.com/KevinKattakayam/datadog/actions/runs/50076755517), commit
`83e122c806a098ce5fa658d28bf65074cd882709`) passed host regressions, Go/Rust
units, reducer integration, production builds, C5 compatibility, and S0/S1
compatibility. C1 steady startup failed and the burst arm was not run. The
retained `c1/steady/topic-generation-errors.txt` reports
`TOPIC_AUTHORIZATION_FAILED`; `fixture-output.txt` shows a `TypeError` while
serializing `outcome.json`, followed by the same failure in the fallback
writer. The absent outcome then caused the workflow to abort while reading it
and the final evaluator misleadingly attempted a pair with an empty burst
package. The final run classification was `FAIL`, not acceptance.

Source tracing confirms the authorization path: C1 invokes
`m1b_generation_as ... ingestor ... topicid ...` for raw, alerts, and DLQ.
`topicid` requests Kafka topic metadata to retrieve each topic UUID; the
authenticated client identity is `User:ingestor`. The existing task ACL gives
that principal `Write` and `Describe` on raw, while alerts/DLQ `Describe` is
granted only to `User:processor`. This missing alerts/DLQ `Describe` grant is
the cause of the retained authorization error. The local correction adds only
task-named C1 alerts/DLQ `Describe` ACLs for ingestor during C1 initialization;
it grants no alerts/DLQ read or write permission and does not change shared
M1B, C5, or S0/S1 ACL behavior. A controlled-command regression checks both
topic ACLs and rejects any non-C1 target.

`ProductionAdapter.write_outcome` included the manifest configuration `Path`
as a key in `harness_sha256`; sorting mixed `Path` and string keys raised the
reported `TypeError`. The fallback serialized the same dictionary and failed
identically. The correction uses stable repository-relative string keys,
retains real SHA-256 values, adds the workflow-gate digest, and writes a small
explicit JSON-safe failure receipt if full outcome retention fails. Real
`ProductionAdapter` regressions use an actual `Path` manifest configuration
for both completion and failure paths.

The workflow correction records the actual fixture process exit code, failed
stage, bounded error text, internal cleanup result, and fallback cleanup
status in `arm-execution.json`. Missing or malformed outcomes become explicit
failures. Failed startup or cleanup stops the arm loop, so burst is not
started; pair evaluation requires both arms to have matching manifests,
completed fixtures, correctness and measurement reports, zero command exit
statuses, and verified cleanup. The original fixture error remains available
even when pair evaluation is suppressed. Helper diagnostics are bounded and
common inline secret assignments are redacted. Existing per-arm 32 MiB and
total 192 MiB evidence checks remain unchanged.

Local validation completed for the correction candidate: static admission
passed with the 2 GiB reserve intact; all 140 relevant C1/M1B/M1C/S0/S1 host
regressions passed with one pre-existing sandbox-blocked socket test skipped.
The added real-adapter and outcome-gate focused set passed 14/14 after the
full suite. Python compilation passed for the five changed/new Python files,
workflow YAML parsed, all 11 embedded shell blocks and the affected C1 helper
passed `bash -n`, updated relative documentation links passed, `git diff
--check` passed, and historical benchmark integrity remained 25/25. One
initial run of the 138-test set found a fixture-directory naming error in a
new negative test; that test setup was corrected and the complete set then
passed. No Docker, Kafka, or ClickHouse workload was run locally. Hosted run
`50076755517` did not produce a completed C1 arm or matched-pair result; fresh
hosted execution and retained-artifact review remain required.

## Missing host-process cleanup evidence: run 50093022107

Hosted run `50093022107` ([run](https://github.com/KevinKattakayam/datadog/actions/runs/50093022107)) passed its prerequisites and compatibility gates. The steady arm acknowledged all 1,600 registered identities, and the independent correctness oracle passed. The measurement evaluator returned `INCONCLUSIVE` because `host-process-cleanup.json` was absent; burst and pair evaluation were suppressed, and M2A-2 remained `NOT_ACCEPTED`.

Inspection of the retained artifact confirmed that `host-process-registered.tsv` and the ingestor, processor, and sampler identity and runner-status records existed, with each runner reporting its process group stopped. The cleanup receipt did not exist. The lifecycle sequence explains the gap: the fixture invokes infrastructure helpers in separate Bash processes, so `M1B_RUNNERS` and `M1B_PROCESS_EVIDENCE_DIR` do not persist. Drain stopped the ingestor and processor, and a separate helper stopped the sampler. Final cleanup ran in a fresh shell. `c1_load_runner` treated the registered runners as already stopped without restoring the cleanup function's in-memory runner list or evidence directory. Consequently `m1b_cleanup_processes` returned successfully without writing its receipt, while the C1 wrapper reported cleanup `PASS` and removed the task directory.

The correction adds `scripts/m2a2_c1_process_cleanup.py`. Final C1 cleanup now verifies the durable registration list against each launched role's process identity and runner-status record, checks the recorded monitor PID start time against `/proc`, and confirms no live members remain in each registered process group. Already-stopped processes are reported distinctly as `already_stopped_verified`; missing, changed, contradictory, or unobservable identity/termination evidence fails closed. The verifier atomically retains a versioned receipt and copies the identity, status, and registration evidence before task-directory cleanup. C1 cleanup preserves task resources if verification or evidence retention fails. A separate idempotent workflow fallback handles the case where primary cleanup already removed the task directory.

The measurement evaluator now requires the exact three registered roles and independently binds the cleanup receipt to retained registration, identity, and termination evidence. A missing receipt or contradiction is a `FAIL`; genuine missing measurement coverage remains `INCONCLUSIVE`. Regression coverage exercises helper-separated client and sampler shutdown, final cleanup in a new shell, successful multi-process verification, missing and contradictory records, changed PID/start time, live groups, malformed evidence, retention failure, and idempotent cleanup. Full-size synthetic measurement packages use the actual verifier to create their receipt; synthetic evidence remains test-only.

No Docker, Kafka, or ClickHouse workload was run locally. The C1 helper integration exercises task-owned process groups and evidence handling without distributed services. Hosted distributed execution must rerun on the dedicated validation branch; this correction candidate itself has no hosted runtime evidence yet.

Local validation for this correction passed static resource admission (0.25 GiB estimated incremental peak; 2 GiB reserve), the focused C1 process/infra/fixture/adapter/oracle/measurement suite (86/86), sampler and evidence infrastructure regressions (34/34), and four focused M1B process cleanup compatibility tests (4/4). Python compilation, the C1 infrastructure Bash syntax check, workflow YAML parsing, all 11 embedded workflow Bash syntax checks, updated documentation links, `git diff --check`, and historical benchmark integrity (25/25) passed. Socket-dependent M1B lifecycle cases were not included in the final targeted set; the sandbox denies socket creation. No distributed services or Docker were launched.

## C1 cleanup integration failure: run 50107494877

Hosted run `50107494877` ([run](https://github.com/KevinKattakayam/datadog/actions/runs/50107494877), commit `d97bd9b92fecc9523d434f9d180a344b7cccd571`) failed the host regression gate after 259 tests ran. The three failing cases were `test_actual_ingestor_and_processor_launch_binding_readiness_and_cleanup`, `test_immediate_client_exit_is_detected_and_cleaned`, and `test_real_sampler_start_identity_stop_receipt_and_interrupted_cleanup`. All surfaced `C1 durable host-process cleanup verification failed; preserving task resources and evidence`. Go/Rust tests, production builds, compatibility fixtures, and calibration were skipped; benchmark integrity and fallback cleanup passed. The hosted result was `BLOCKED`, and M2A-2 remains `NOT_ACCEPTED`.

The artifact does not contain the underlying verifier reports. The test harness's `harness()` used `TemporaryDirectory`; it returned from the context (deleting the evidence directory) before unittest printed the assertion failure. The assertions retained only the wrapper error, not `process-cleanup-verification-output.txt` or `host-process-cleanup.json`. This confirms why the exact per-process rejection reason cannot be recovered from that run. It does not establish that `/proc` scanning, PID reuse, reaping, or any particular lifecycle condition caused the failures.

## Hosted cleanup-verifier rejection: run 50122943231

Hosted run [50122943231](https://github.com/KevinKattakayam/datadog/actions/runs/50122943231)
ran 261 host tests and failed the same three real C1 process-cleanup
integrations. The retained failure bundles identify the exact verifier reason:
`process table contains an unreadable identity`. For each rejected role, its
durable runner status said `group_stopped=true` and the registered monitor PID
was absent. The verifier could not reach its group-member result because its
old `_active_group_members` implementation required every numeric `/proc` row
to be readable. A transient disappearance or an unrelated inaccessible row
therefore blocked verification, even though the row might have had no relation
to the registered task group. A missing `/proc/PID/stat` is treated as a normal
transient disappearance; other unreadable or malformed rows were not.

The verifier now combines all existing task-owned evidence—complete role
registration, launch and identity receipts, exact monitor PID/start-time check,
trusted runner-status binding, and `group_stopped=true`—with a kernel probe of
the recorded PGID. Only `killpg(group_id, 0)` returning `ESRCH` establishes
current group absence. Success is never treated as proof: a visible live member
is reported as such, while an existing but un-attributable group is rejected
as possible PGID reuse. `EPERM`, other probe errors, a monitor that is present
or unreaped, missing/contradictory receipts, and evidence-retention errors all
remain failures. When the PGID is absent, unrelated `/proc` churn is not part
of the acceptance decision. The `run_bounded.py` monitor's `WNOWAIT` behavior
keeps the child session-leader PID reserved while it terminates group members;
the durable `group_stopped` receipt records that cleanup observation. The
independent post-stop probe occurs after the registered monitor has been
reaped, and confirms that the PGID no longer exists.

This proof is intentionally conservative around numeric PGID reuse: if a group
with that number exists at verification time, the report fails even when its
members cannot be attributed. It does not use `killpg` to signal any process.
The check is about the registered process group and does not claim to find a
process that deliberately escaped its session. New regressions cover unrelated
malformed/transient proc rows, confirmed absence, a visible live member,
permission denial, PGID reuse ambiguity, changed monitor identity, zombie
monitor state, registration/status contradictions, and evidence-retention
failure. The three end-to-end lifecycle integrations continue to launch and
stop real task-owned processes. Hosted rerun is required to confirm behavior
on the GitHub runner; no distributed C1 execution occurred in run 50122943231.

At the diagnostic-only revision, `scripts/test_m2a2_c1_infra.py` kept each harness temporary directory alive through unittest teardown. If an assertion failed, teardown copied an allowlisted set of cleanup reports, registration, launch, identity, and runner-status records before removing the temporary directory. In hosted runs the destination was `c1-artifacts/tests/c1-cleanup-failures/<test-name>-<digest>/harness-NNN/`, inside the workflow's `c1-artifacts/` upload path. Test and harness names were isolated, and an existing bundle was never overwritten. The capture redacted credential-like fields, excluded credential files and process logs, rejected symlinks, and capped source data at 500 KiB per failed harness. This retained artifact evidence enabled the verifier correction documented above; the diagnostic-only change itself did not alter production verification criteria.

After run `50107494877`, local follow-up validation passed: the focused C1 cleanup/infrastructure/fixture/measurement set (49/49), the three formerly failing integration cases rerun individually (3/3), sampler and evidence-infrastructure tests plus selected M1B lifecycle compatibility tests (38/38), and static admission (0.25 GiB estimate, 2 GiB reserve). The artifact-plumbing revision then passed all C1 infrastructure tests (22/22), including the three original integration cases and failure-report upload-path, redaction, cap, and collision checks. Python compilation, Bash syntax, YAML parsing, the workflow artifact-upload contract, all 11 embedded shell checks, documentation links, `git diff --check`, and historical benchmark integrity (25/25) passed. The hosted failure remains unclassified below the shared cleanup-verification error because its detailed reports were deleted by the previous harness; the local runs did not reproduce it. This diagnostic plumbing preserves those reports in the next hosted artifact without changing production cleanup behavior.

## Kafka startup diagnostic integration after run 50126490756

Run [50126490756](https://github.com/KevinKattakayam/datadog/actions/runs/50126490756) failed before C1 offers during Kafka startup. Docker reported exit 137 and `OOMKilled=true` under the unchanged 768 MiB memory and 256 PID limits. Kafka logged `pthread_create(EAGAIN)` and an inability to create a native thread. The initial limiting counter remains unknown because the historical cgroup memory and PID counters were unavailable after container removal.

The C1 service helper now launches a task-owned startup sampler before creating Kafka and waits for its first observation. It samples the exact task-labelled container and host cgroup every 200 ms for at most 120 seconds, independently of processor records. `kafka-startup-samples.jsonl` and `kafka-startup-status.json` record explicit observed, partial and unavailable states and preserve the last valid observation. They are separate from the registered workload sampler. The diagnostic has its own durable `startup-*` launch, identity, runner status, registration and cleanup receipts, leaving the existing three workload process roles unchanged. Readiness stops it and independently verifies monitor identity and process-group absence before workload activity; failed or interrupted startup uses the same verification in C1 cleanup. Evidence is copied before task removal and remains subject to the 32 MiB per-arm cap. The sampling file has a 1,000,000-byte cap. Focused local sampler, verifier, infrastructure, fixture and measurement regressions passed 88/88; Python compilation, Bash syntax and git whitespace checks passed, and historical benchmark integrity remained 25/25. This implementation has host-only lifecycle validation; a future hosted run must establish actual counter coverage and distinguish observed memory from PID pressure. Sampling may miss a short transient between observations.

Final review bound cgroup reads to the immutable Docker container ID in the host cgroup path and required Docker's reported init PID in `cgroup.procs`. A missing, changed or outside-root cgroup is recorded as unavailable; no unrelated cgroup is read. A created container with no PID remains pending, while an exited container records Docker's exit and OOM state. Valid zero counters remain distinct from missing or malformed files. The sampler rejects container replacement, records first and last valid observations and a coverage state, and stops on a 1,000,000-byte output cap. No Docker environment or credential fields enter retained observations.

The hosted workflow writes each arm to `c1-artifacts/c1/<arm>/`, enforces 32 MiB per arm and 192 MiB total, and uploads `c1-artifacts/` under `if: always()`. C1 cleanup copies samples, sampler status, registration, launch, identity and runner receipts before deleting the task directory; its separate startup verification report is retained in the same arm directory. The shared task cleanup records Kafka's final Docker exit code and `OOMKilled` state there before container removal. Local regressions exercise successful, failed and interrupted startup evidence retention and the workflow upload path. The final host suite passed 123/123, with one additional last-valid-counter regression passing separately. Nine M1B socket-dependent tests could not run in the local sandbox (`socket.socket`: `PermissionError: Operation not permitted`); five other M1B lifecycle cases passed in the 123-test suite. YAML parsing, all 11 embedded shell syntax checks, Python compilation, Bash syntax, documentation local-link checks, git whitespace checks and benchmark integrity (25/25) passed. Hosted behavior and actual cgroup counter coverage remain unverified for this revision.

## Run 50320164504: sender deadline and cleanup-state evidence

[Run 50320164504](https://github.com/KevinKattakayam/datadog/actions/runs/50320164504) passed 282 host tests, Go/Rust and reducer gates, production builds, C5, S0/S1, Kafka startup and task-owned process cleanup. Kafka startup retained 87 observations over 18.78 seconds, 86 with valid counters. Observed memory peaked at 677,142,528 of 805,306,368 bytes, PIDs at 180 of 256, with no observed OOM or PID-limit event increments. The prior native-thread failure did not recur; its initial mechanism remains unresolved.

The first C1 failure was a sender offer more than 250 ms late. The fixture retained no complete offer receipt, so independent correctness was INCOMPLETE and burst was suppressed. The artifact has no per-request offer timing, so it cannot attribute lateness to synchronous HTTP latency, scheduling, host CPU contention or blocking I/O. Sequential sending remains registered; no concurrency or threshold change is justified by this evidence. The scheduler now retains a distinct, size-bounded `partial-offer-receipts.json` on a missed deadline or sender exception. It records actual attempted and completed counts, completed offer timing and response dispositions, the last completed receipt, the first missed deadline, in-flight ambiguity, unfinished registered IDs and an error category. It never substitutes this file for the required complete 1,600-offer receipt.

Separately, the measurement evaluator rejected the old Docker `final-state.txt` because shared cleanup inspected a still-running container before `docker rm -f`, while the evaluator required an exited state. C1 now uses a task-specific cleanup helper. It binds each container to the exact task name, label and immutable Docker ID; retains the last live cgroup memory read; records the observed running state, bounded `docker stop`, terminal inspect, and `docker rm`; then verifies both name-filtered absence and failed post-removal inspect. `*-cleanup.json` and `*-last-live-memory.txt` are retained in the arm artifact before the task directory is removed. The evaluator requires the same ID and limits before and after stop, a genuine exited state with expected deliberate-stop exit 0 or 143, `OOMKilled=false`, verified removal, and valid memory evidence. A live, replaced, OOM-killed, unexpectedly exited, unverified or incompletely evidenced container cannot establish measurement PASS. The last live memory read is explicitly a pre-stop observation; shutdown-only cgroup events may be unavailable after exit. C5 and S0/S1 retain their accepted shared cleanup path.

All C1 Docker exec, stop, terminal inspect and remove operations after the initial task-bound inspect use the immutable container ID. A new container with the same name cannot be signalled or removed through a name race. Cleanup remains fail-closed if the original ID disappears or the name is reoccupied. No container runtime configuration or resource cap changed.

Local static admission passed. Focused C1 sender, fixture, production-adapter, independent oracle, measurement, infrastructure, startup sampler, process-cleanup, Docker-admission and workflow-path regressions passed 161/161. The new container helper uses synthetic Docker command responses; no local container was started. Python compilation, Bash syntax, workflow YAML parsing, all 11 embedded shell checks, local documentation links, git whitespace checks and historical benchmark integrity (25/25) passed. The hosted run remains the required check for actual Docker stop exit semantics, last-live cgroup capture and whether future offer timing satisfies the unchanged 250 ms bound.

After the immutable-ID command correction, affected container-cleanup, measurement and C1 infrastructure regressions passed 46/46. This local result does not establish the hosted sender cause or a successful distributed calibration.

## Run 50329558915: C1 Kafka startup memory pressure

[Run 50329558915](https://github.com/KevinKattakayam/datadog/actions/runs/50329558915) passed host regressions, Go/Rust/reducer gates, production builds, C5 and S0/S1. The steady arm failed before readiness and before any offers. The retained Kafka cleanup receipt binds the original container ID to exit code 137 and `OOMKilled=true` under the unchanged 805,306,368-byte memory and swap cap, 256-PID cap and one-CPU allocation. The startup sampler retained 106 observations over 24.94 seconds, 103 with valid counters. Its last valid observation recorded `memory.peak=789135360` bytes and `pids.current=224`; the first valid observation recorded 4,874,240 bytes and 2 PIDs. Memory OOM and PID-max event counters remained zero through the last valid observation, about one second before the exited-container observation. The final OOM kill is confirmed by Docker, while the initial failed allocation and any counter changes after the last valid cgroup read remain unobserved. This run's artifact did not retain Kafka stderr, so it cannot attribute the first failure to a specific JVM component. The previous run 50320164504 started under the same limits, peaking at 677,142,528 bytes and 180 PIDs.

The container cgroup includes the 256 MiB broker Java heap, JVM native and class/code memory, thread stacks, Kafka buffers and any short-lived `kafka-topics` readiness client. The available evidence cannot apportion the 789 MiB peak among them. The C1 fixture has one partition, two client listeners and one CPU; [Kafka 3.6 defaults](https://kafka.apache.org/36/configuration/broker-configs/) to eight request I/O threads and three network threads per client listener. C1 now selects a validated, task-specific broker profile with `KAFKA_NUM_IO_THREADS=2` and `KAFKA_NUM_NETWORK_THREADS=1`. This is estimated to avoid six I/O and four network worker threads relative to those defaults; resident-memory savings and successful startup are **not** established locally. [Confluent's 7.6 Docker property mapping](https://docs.confluent.io/platform/7.6/installation/docker/config-reference.html) supports these two environment variables. No JVM flag was added, so there is no unverified JVM-option compatibility assumption. The broker heap remains `-Xms256M -Xmx256M`; memory, swap, CPU and PID limits, authentication, topics, ACLs, C1 schedules and evidence caps are unchanged. The shared helper rejects this profile for C5, S0/S1 and M1B callers, which retain their previous command construction.

Static admission passed. Local command-construction regressions verify the pinned `confluentinc/cp-kafka:7.6.0` image, exact C1 worker settings, unchanged heap and container caps, and unchanged C5/S0/S1 commands. The affected C1 infrastructure, fixture, startup sampler, cleanup, sender, measurement and workflow-path suites passed 109/109; Docker-admission and production-adapter tests passed 17/17, and five selected M1B lifecycle tests passed. Nine other M1B socket-dependent tests failed before lifecycle execution because this local sandbox denies `socket.socket()` with `PermissionError`. Python compilation, Bash syntax, workflow YAML parsing, all 11 embedded shell checks, local documentation links, git whitespace checks and historical benchmark integrity (25/25) passed. These are host-only checks; a controlled hosted run is required to observe actual thread count, JVM-visible processor count, memory use, Kafka readiness, sender timing and the full correctness and measurement gates. The previous run's startup failure keeps correctness incomplete and M2A-2 NOT_ACCEPTED.

## Run 50335464651: readiness client removal and retained startup logs

[Run 50320164504](https://github.com/KevinKattakayam/datadog/actions/runs/50320164504) started Kafka and recorded a 677,142,528-byte memory peak and 180-PID peak, then failed the sender lateness bound. [Run 50329558915](https://github.com/KevinKattakayam/datadog/actions/runs/50329558915) failed Kafka startup, with Docker confirming exit 137 and `OOMKilled=true`; peak memory was 789,135,360 bytes and 224 PIDs. [Run 50335464651](https://github.com/KevinKattakayam/datadog/actions/runs/50335464651) also failed startup with exit 137 and `OOMKilled=true`, peaking at 790,364,160 bytes and 233 PIDs. Its sampler recorded 139 valid counter observations of 141 over about 31.10 seconds. These observations confirm OOM termination in the latter two runs. They do not establish that an initial allocation failure caused either exit; no retained stderr or contemporaneous failing counter proves that mechanism.

Source review confirmed that the C1 readiness loop launched `kafka-topics --list` through `docker exec` inside the capped broker, which starts an additional JVM. Its memory or PID contribution was not measured. C1 now builds `ingestor/cmd/kafkaready`, a host-side franz-go utility using the existing PLAIN SASL security loader and the task-owned `creds/admin.password` file. It rejects non-C1 task identities, noncanonical task roots, symlinked or incorrectly owned credential paths, and credentials other than the task's `admin` principal. The published `localhost:29096` listener must complete Kafka protocol negotiation and SASL authentication, then return metadata with exactly the expected single broker as controller and a syntactically valid broker address. The request explicitly carries an empty topic array, allowing readiness before topic initialization without requesting all topics. The utility bounds each connection/request and total operation to three seconds, closes the client, emits only fixed diagnostic categories, and never prints protocol error text or password contents. Hosted C1 startup also performs a bounded bad-password negative check using a separately created task-scoped credential file. The real admin credential is never modified; the temporary file is removed in a `finally` path and the receipt records that removal before the startup sampler stops. If interrupted before removal, the task fails closed on the stale file and cleanup removes the task directory. The existing C1 90-second readiness deadline retries the bounded operation; ClickHouse readiness remains unchanged. Topic creation, ACL setup, topic-ID generation checks, startup sampling and readiness deadlines are otherwise preserved. The probe source and binary digest enter hosted provenance.

Kafka stdout/stderr retention now uses the immutable container ID first observed by the startup sampler, or resolves the task-labelled container once by name if it failed before the sampler observed an ID, then rechecks that immutable ID, exact name and task label. It captures at most the last 200 log records and 1,000,000 bytes, with five-second identity inspection and eight-second log-capture bounds, redacts task password values and quoted or unquoted password assignments, and records capture status or failure explicitly. It retains logs on successful startup and failure. The startup sampler remains host-side and uses its existing 200 ms cgroup observation path; no JVM diagnostics or process-table polling were added. Existing C1 topic creation, ACL grants and other Kafka administration still invoke in-container Kafka CLI commands after readiness. Those separate administrative JVMs were documented but not changed here.

Fresh local validation: `static` admission passed; Go admission exited 2 for insufficient memory including the 2 GiB reserve, so Go tests/builds were not run. The final focused C1 host command passed **196/196** infrastructure, adapter, workflow-path, fixture, schedule, oracle, measurement, process/container cleanup, startup-sampler and Docker-admission tests. Nine of 41 selected M1B lifecycle tests could not execute because this sandbox denies `socket.socket()`; the hosted workflow includes those modules and the full ingestor Go suite, including the new readiness tests. Python compilation, shell syntax, workflow YAML plus all 11 embedded shell blocks, documentation links, `git diff --check`, and historical benchmark integrity (25/25) passed. No Docker, Kafka or ClickHouse workload was launched locally. Real Kafka bad-password rejection, protocol timeout, startup log capture, OOM behavior and actual resource savings remain hosted observations. This implementation does not prove the readiness JVM caused prior OOMs or that startup will now succeed; M2A-2 remains **NOT_ACCEPTED** pending a controlled hosted run and independent artifact review.

## Run 50435250248: hosted Go gate blocked calibration

[Run 50435250248](https://github.com/KevinKattakayam/datadog/actions/runs/50435250248) built the Go test packages but failed two new `kafkaready` tests. `TestReadyConnectionRefusalAndRequestTimeout` expected `request_timeout` but received `connection_refused` with franz-go's “broker closed the connection immediately during api versions negotiation” diagnostic. The fixture closed its socket after a fixed 400 ms sleep, allowing a busy runner to observe premature closure. The fixture now holds the connection open until the client closes it after the deadline. The production classifier also now uses the completed context to identify timeout or cancellation and distinguishes a premature broker close from genuine `ECONNREFUSED`; it does not treat arbitrary network errors as timeouts. `TestValidateRejectsWrongTaskAndUnsafeCredentialPath` expected `wrong_task_identity` for a valid task ID paired with a different task's root, but strict path binding correctly returned `unsafe_credential_path` before reading an identity file. Separate cases now cover invalid task syntax, mismatched root, contradictory identity in the correct root, and a symlinked credential without relaxing validation.

The hosted 297-test host gate, static admission, benchmark integrity and evidence-size gate passed. The full Go gate failed, so production builds, C5 and S0/S1 compatibility, Kafka readiness, and C1 calibration did not run. The retained artifact is `/tmp/c1-run-50435250248-artifact/`. No new Kafka resource, sender, correctness or matched-pair observation exists from this run. Fresh local static admission passed; Go admission again exited 2 for insufficient memory including the 2 GiB reserve. Go compilation and focused timing repetitions remain pending the next hosted gate.

## Run 50437407329: measurement inventory mismatch

[Run 50437407329](https://github.com/KevinKattakayam/datadog/actions/runs/50437407329) passed the 297-test host gate, full Go/Rust/reducer suites, production builds, C5 and S0/S1 compatibility. In the steady arm, authenticated Kafka metadata readiness passed, the invalid password was rejected and its disposable credential was removed. Kafka startup sampling observed a 294,289,408-byte memory peak and 75 PIDs, with zero recorded limit events and no OOM kill; bounded startup logs were retained. All 1,600 steady offers were acknowledged, maximum sender lateness was approximately 94.96 ms, independent correctness passed, and cleanup passed. The measurement evaluator failed before resource measurement because its exact harness inventory omitted `ingestor/cmd/kafkaready/main.go`, although the production recorder included that digest. Burst and matched-pair evaluation were suppressed.

The independent evaluator now explicitly requires that readiness source digest, and the synthetic measurement fixture includes it. Tests compare the real production recorder's inventory against the evaluator and synthetic inventory, and reject missing, stale and unexpected entries while retaining the workflow-gate digest check. A corrected re-evaluation of the original steady artifact, with output written separately to `/tmp/c1-run-50437407329-steady-reevaluated.json`, passed the inventory check but classified the locally copied evidence **INCONCLUSIVE**: the recorded absolute hosted-runner sampler source path is unavailable on this host for instrumentation digest verification. No historical evidence was rewritten. The next hosted execution must establish the full measurement outcome; the earlier correctness pass alone does not do so. M2A-2 remains **NOT_ACCEPTED**.

## Approved prospective C1 native queue protocol after run 50439648422

[Run 50439648422](https://github.com/KevinKattakayam/datadog/actions/runs/50439648422) passed all prerequisite gates. Steady completed 1,600/1,600 acknowledged offers, correctness, measurement and cleanup PASS. Burst completed 1,600/1,600 acknowledged offers, correctness and cleanup PASS, but measurement INCONCLUSIVE because no positive fresh consumer-native queue byte value appeared during an active window. The matched pair was suppressed. The original artifact remains at `/tmp/c1-run-50439648422-artifact/`.

The burst report has 70 fresh consumer scrapes in the 80-second window representing seven distinct 10-second native generations; four generations fall in active burst windows. All 70 consumer queue byte and record readings were zero. The 10-second native cadence can miss shorter queue occupancy between generations. The same run measured 39,072 bytes of current logical payload at peak, 301,243 bytes of batch-owned peak estimate and 186,992 bytes of flush-clone peak estimate; these categories cannot substitute for native queue occupancy. Its drain ended at committed-next/log-end 1,600/1,600. Kafka startup peaks were 310,149,120 bytes and 75 PIDs in burst, and 295,092,224 bytes and 75 PIDs in steady, without observed memory/PID limit events or OOM kills.

The original fixed-policy design explicitly requires positive fetch-queue bytes for **S1**. Its C1 row instead asks to “Compare aligned logical/owned/native/RSS/CPU traces, batch/flush activity and backlog drain.” The C1 evaluator introduced a positive native queue condition in `a652bbc`. Under approved prospective revision `c1-native-coverage-v3`, C1 uses a fixed 2,000 ms consumer statistics interval and requires one distinct, valid, fresh generation timestamp in **each** of the four active and four quiet half-open 10-second windows. A generation produced in the final quiet window may be scraped within two seconds after the 80-second observation boundary, using the same task-owned processor identity and valid process/cgroup and metric checks. Repeated scrapes of one generation cannot fill another window. Valid zero bytes/records count as observed zero, not missing evidence or positive pressure. The exact config bytes and digest bind the protocol revision to each manifest; the launch receipt binds the interval, and the pair evaluator requires matching revision/config. Discrete observations do not establish continuous occupancy or rule out transients between generations. No native queue pressure or budget is inferred from zeros. S1's positive-pressure requirement is unchanged. This revision is prospective: run 50439648422 remains burst INCONCLUSIVE and matched-pair suppressed; only a fresh hosted run can establish C1 feasibility.

## Approved cadence revision: c1-native-coverage-v3

The approved prospective protocol sets the **C1 processor consumer only** to a fixed 2,000 ms librdkafka statistics interval in both arms. Production retains its 10,000 ms default; S0/S1 and producer callbacks retain their existing settings. The existing approximately one-second sampler remains unchanged. The exact interval is included in the task launch fixed configuration and configuration digest; the manifest config hash binds `c1-native-coverage-v3` and 2-second cadence to each arm, and matched-pair validation requires that protocol/config match. The evaluator requires distinct fresh consumer generations in each registered active and quiet burst window. This increases generation opportunities without claiming continuous occupancy. The 2-second cadence’s CPU/callback/evidence overhead remains to be measured in the hosted run from callback delay, processor CPU/RSS/cgroup, sampler cadence, retained evidence bytes and sender lateness; no zero-overhead assumption or post hoc performance threshold is used. Historical run 50439648422 remains unchanged and inconclusive for burst.

## Burst first-request failures: runs 50450639545 attempts 1 and 2

Both attempts passed prerequisite gates and the steady arm, but failed burst on the first scheduled HTTP request. Attempt 1 artifact `17295465066` is retained at `/tmp/c1-run-50450639545-artifact/`; attempt 2 artifact `17296840115` was verified from the supplied ZIP (SHA-256 `4959651e7d5a7cfb79e061ef46990061a4261a898fab86ebe56c22fd3241a4c3`) and extracted separately at `/tmp/c1-run-50450639545-attempt2-artifact/`. Attempt 1's first offer completed in 369.142 ms and the next offer was 344.215 ms late. Attempt 2's first offer completed in 407.235 ms and the next offer was 382.303 ms late. Each burst attempted and acknowledged exactly one offer; neither failure was accumulated lateness.

In both broker startup logs, the Kafka controller replayed a `ProducerIdsRecord` during the first request (`05:58:25.661` in attempt 1 and `06:32:45.862` in attempt 2). The pinned franz-go v1.21.0 producer initializes its idempotent producer ID lazily when producing; its public `Client.ProducerID(ctx)` method performs that initialization without producing a record. The timestamp correlation and repeated first-request-only delay establish that this cold idempotent-producer initialization was occurring inside the timed request. The correction calls that method during producer startup with a 10-second bound, before the HTTP service can report ready, and fails closed if the broker does not return a valid producer identity. This preserves idempotent producing, the per-publish fresh topic-ID check, synchronous `acks=all`, and the registered sender schedule; it emits no warm-up metric. The broker also logged immediate IPv6 connection refusals from librdkafka clients, but those are not established as the cause of the Go ingestor delay. The topic's raw partition leader was recorded well before the first offer in both attempts.

The burst sampler stopped after three observations in each attempt, before useful workload resource coverage. Host memory-pressure totals did not increase. Startup Kafka cgroup memory peaks were 317,222,912 bytes (attempt 1) and 296,296,448 bytes (attempt 2), with 75 PIDs and zero memory/PID limit events in both. Those startup samples do not measure the 2,000 ms native-statistics callback overhead during a burst; callback delay, workload CPU, sampler cadence and full evidence volume remain unverified for these failed arms. The steady arms passed independently, but do not substitute for burst or matched-pair evidence.

Focused producer-ID initialization regressions cover readiness blocking until initialization completes, broker error propagation, unavailable identity rejection, client closure on startup failure, cancellation and deadline. The latest fresh `go` resource preflight passed with 4.30 GiB effective headroom and a 2 GiB estimated incremental peak while retaining the 2 GiB reserve. With the default Go cache blocked by the read-only filesystem, `GOCACHE=/tmp/replaylens-go-build GOMAXPROCS=2 go test -count=1 -p 1 ./internal/producer ./internal/handler ./internal/middleware ./cmd/server` passed; producer, handler and middleware tests passed, and `cmd/server` compiled. The admitted race command `GOCACHE=/tmp/replaylens-go-build GOMAXPROCS=2 go test -race -count=1 -p 1 ./internal/producer ./internal/handler ./internal/middleware` also passed. `python3 -m unittest scripts.test_m2a2_c1_schedule` passed 10/10, historical benchmark integrity remained 25/25, `gofmt -d` and `git diff --check` were clean, and the changed document's local-link scan found no local targets to validate (external links were not fetched). No local Docker/Kafka workload was run.

This change moves the same idempotent producer-ID initialization from the first synchronous produce to ingestor construction, before HTTP readiness; it produces no source record and changes no record identity, Kafka acknowledgement, tenant, topic-generation or workload schedule semantics. It applies to users of the shared Go Kafka producer, not only C1, and may move controller initialization latency or an initialization failure earlier into startup. Existing C5/S0/S1 behavior is unchanged at the API/record level by source inspection, but the automatic hosted compatibility gates must verify those fixtures against this candidate. Local Go tests do not exercise a real Kafka broker. C1 remains **NOT ACCEPTED** until a fresh hosted steady/burst matched pair passes; no unchanged retry is registered here.
