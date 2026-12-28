# Consolidated V2 validation checklist

Prepared for a future authorized validation phase. None of the items below is
passed by this document. Record the exact revision, configuration, admission
output and exit status, environment, artifacts, limitations and cleanup for
each run. Apply the repository resource preflight immediately before each
workload; use a separately admitted environment when local admission fails.

- [ ] Run applicable Go, Rust and Python unit and integration suites, including
  the core fixture credential-redaction regression, and inspect failures.
- [ ] Exercise ingestion through broker, durable ledger, snapshot, reducer and
  independent reconciliation, comparing acknowledged identity sets and
  accounting for physical duplicates and conflicts.
- [ ] Validate registered C2a/C2b workloads and C3/C4 fault recovery, including
  ambiguous acknowledgements, restart, durable frontiers and task cleanup.
  Review raw artifacts and retain failed outcomes. Formal M2A-2 acceptance
  remains pending and is not implied by a reduced portfolio validation.
- [ ] Verify authenticated tenant isolation with negative cross-tenant and
  broker ACL cases, credential handling, request limits and configuration.
- [ ] Exercise crash, replay, rebalance, outage and partial-write recovery;
  verify exact membership and logical results, not just counts or lag.
- [ ] Measure bounded memory, queues and backpressure under admitted pressure;
  verify recovery and resource ownership and cleanup.
- [ ] Once adaptive processing exists, test limits, hysteresis, fixed fallback,
  pause/resume, durable commit ordering and recovery under pressure.
- [ ] Compare fixed and adaptive policies on matched representative workloads,
  recording throughput, latency, memory, consumer lag, durable correctness and
  recovery. Do not infer performance from correctness-only runs.
- [ ] Verify metrics, freshness boundaries, dashboards, alert behavior and
  bounded label cardinality against real pipeline activity.
- [ ] Validate installation, health/readiness, graceful shutdown, reproducible
  builds, migration backup, compatibility, rollback and reconciliation.
- [ ] Complete a revision-specific security and release audit, documenting scan
  freshness and scope, unresolved risks and deployment prerequisites.

Keep the V2 ledger disabled outside isolated validation. Accepted historical
results apply only to their recorded revisions; preserve historical evidence.

The representative comparison uses the existing C2b keys-256 workload. In an
authorized validation phase, use admitted builds and pinned service images,
then materialize `m2a2_core_registration.py --comparison` with the usual
revision and binary directory arguments. Run the generated `comparison.json`
through `m2a2_core_run_plan.py --comparison` with those same binaries. The
runner performs fresh admission for each of the two serial tasks. Review
matched offer bodies and schedules, exact acknowledged membership, both
reducer checksums, raw latency distributions, sample coverage, queue changes,
retry counters, and cleanup. Adaptive mode includes its smaller Kafka fetch
targets. This pair characterizes the two operating modes under one workload.

Use one reviewed C3 or C4 treatment registration with the core runner's
`--fault` mode, or two reviewed C4 treatment registrations for a matched
database outage comparison. Include the SHA-bound fault review record beside
each registration and verify the recorded C4 frontier sample interval. Both
arms require the same fault schedule, source manifest and limits, each with
its own task identity and policy-bound processor configuration digest.
Independently review the exact broker frontier during the stopped interval and
the recovered source set after readiness. Use the existing single-record
`m1b_ci_offset_commit.sh` crash fixture to check the processor's
write-then-abort boundary in each policy. Select adaptive mode for that fixture
with `M1B_RECOVERY_BATCH_POLICY=adaptive`. Keep its original admission profile
and use separate evidence directories. C3 requires a genuine upstream
success, one withheld acknowledgement, a matching successful retry, and the
independent source/reducer oracle.
