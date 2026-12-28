# M2A-2 C2a–C4 experiment preparation

Status: **three five-task C2a/C2b rehearsals have failed at distinct first-task stages**. Run 50525832832 reached and acknowledged the complete C2a size-0 workload, then failed broker-backed snapshot capture; its task-level cleanup receipt also reports FAIL. Run 50507408014 failed readiness before workload submission; run 50518858593 reached and acknowledged the complete C2a size-0 workload, then failed detector measurement and cleanup. None of these runs executed the remaining four conditions. M2A-2 remains **NOT ACCEPTED**. C1 feasibility and its artifact are recorded in [M2A2_C1_HOSTED_VALIDATION.md](M2A2_C1_HOSTED_VALIDATION.md). The V2 ledger remains disabled.

## Third hosted C2 rehearsal failure — run 50525832832

The rehearsal artifact (`m2a2-core-rehearsal`, artifact `17325107301`) was downloaded to `/tmp/m2a2-core-rehearsal-50525832832.zip` and its SHA-256 `62ee798116e64b8bf2a332d2de27677d8736952e7fd7cfbff864a38942a56a90` matched GitHub's digest. The host/compatibility job passed. The rehearsal plan ran only C2a size-0 (`m2a2-core-c2a-ci.f856ad`) and failed; the other four conditions were **NOT RUN**.

Fresh admission, service readiness, all 1,024 HTTP acknowledgements, actual raw broker capture, and drain/frontier checks passed. The 1,024 decoded broker event IDs exactly matched receipt IDs; all occupied raw-topic coordinates were partition 0 offsets 0–1023. Drain evidence reported 1,024 physical attempts and distinct ledger sources, with committed and log-end next offsets both 1,024. These are partial correctness inputs, not independent correctness acceptance. Snapshot capture then failed with `M1C_BROKER_CAPTURE_REJECTED: unowned broker capture task or incomplete processor inventory`. Source inspection confirmed that `scripts/m1c_broker_capture.py`'s task allowlist omitted the registered `m2a2-core-(c2a|c2b|c3|c4)-ci.<six characters>` namespaces. No sealed snapshot, reducer result, independent oracle, or final measurement verdict was produced.

The sampler retained `processor_detector_series_capacity` and `processor_detector_evictions_total` in 33 scrapes (100,000 capacity and zero evictions); detector state reported one expected/tracked key. The sampler status recorded 47 samples and clean stop-file termination. Kafka and ClickHouse container memory peaks were 446,218,240 and 191,287,296 bytes respectively; both were configured at 768 MiB/256 PIDs and recorded zero memory/OOM events. Those measurements do not repair the failed snapshot or establish task measurement acceptance.

Cleanup records are inconsistent: `core-resource-cleanup.json` reports successful removal of the task network and volumes, and `host-process-cleanup.json` reports verified stopped groups. However, top-level `outcome.json` records `cleanup: FAIL` and `cleanup_error: CoreFixtureError`; `core-credential-redaction.json` records FAIL with an unknown reason. The original code discarded the redaction exception. Source review identified a confirmed cause: frontier capture creates an ordinary `evidence/frontiers` directory, while cleanup's recursive redaction scan treated every non-file entry as a linked-evidence violation. This local candidate skips ordinary directories while continuing to reject symlinks and unsupported entries, and writes only a bounded allowlisted failure reason on redaction errors. This diagnosis does not retroactively turn this run's cleanup into PASS; its task cleanup remains **FAIL / NOT ACCEPTED** because the outcome records the failure and its specific runtime cause was not retained.

The local candidate also extends the broker snapshot task allowlist to exactly the existing C5, S0/S1, C1 and registered C2a/C2b/C3/C4 namespaces. Broker ownership, exact task names, stopped-processor checks and complete process-inventory checks remain unchanged. Focused regression sources cover allowed/rejected task IDs, ordinary evidence directories, symlink rejection, and bounded credential-safe failure reasons. Fresh static admission was denied (exit 2): more than 1 GiB of swap was occupied, with 4,964,704,256 bytes effective headroom. No executable tests or validation commands were run after denial; the new regressions remain unverified locally. No source was committed or pushed, no rehearsal was rerun, and new rehearsal execution requires separate authorization.

## Second hosted C2 rehearsal failure — run 50518858593

The rehearsal artifact `m2a2-core-rehearsal-50518858593` (artifact `17323410241`) was retained at `/tmp/m2a2-core-rehearsal-50518858593-artifact.zip`; its SHA-256 `6aba0e923d518776c0f933f217ac7da766ccbad029e4a7fd9312a6c73bdcabf9` matches the hosted digest. The sequential plan completed one of five tasks and stopped on C2a size-0 (`m2a2-core-c2a-ci.9663b2`). Admission, Kafka/ClickHouse startup and authenticated readiness passed. All 1,024 registered offers received HTTP 202 acknowledgements; maximum recorded sender lateness was 141.243 ms and maximum request duration was 144.439 ms. Drain evidence reported 1,024 physical attempts, 1,024 distinct ledger sources, and raw log-end/committed offsets of 1,024. These counts do not replace the independent exact-membership oracle.

The first failed stage was `post_drain_detector_observation`: the evaluator requires fresh `processor_detector_series_tracked`, `processor_detector_series_capacity`, and `processor_detector_evictions_total` metrics, while the sampler allowlist retained only the tracked-series metric. The retained samples therefore could not establish detector-state measurement. The task did not reach broker-record capture, independent correctness, snapshot/reducer verification, or final measurement acceptance. It is **FAIL**, not PASS.

Cleanup also **FAIL**. The sampler ended with reason `deadline` after 358 samples rather than a stop-file receipt. Its host process group was verified stopped, but cleanup explicitly reported the missing complete sampler lifecycle receipt and preserved the task-owned Kafka/ClickHouse volumes and network; before/after resource evidence showed those resources remained. Kafka startup diagnostics were marked partial, with 35 valid observations over 7.678 seconds; the last valid observation recorded 289,087,488 bytes peak memory, 75 PIDs, zero memory/PID events, and `OOMKilled=false`. This is not full-task resource acceptance. Retained task evidence was 3,420,996 bytes against the rehearsal's 64 MiB cap.

The local correction adds the two omitted detector metrics to the bounded sampler allowlist and limits post-drain detector observation to 15 seconds, further bounded by task and sampler deadlines while reserving 15 seconds for orderly sampler shutdown. The registered workload, offer count/rate, resource limits, sampler duration, and rehearsal registrations are unchanged. Regressions exercise retention of both metrics, fail-closed missing-metric evaluation, timeout boundedness before sampler expiry, and cleanup invocation after the detector observation fails. This correction does not alter run 50518858593's failed measurement or cleanup outcomes and does not authorize another rehearsal.

Correction validation: `python3 scripts/resource_preflight.py static` passed (2 GiB reserve retained; 3,353,763,840 bytes effective headroom). The focused sampler, detector measurement, core lifecycle/run-plan/workflow/registration, C1 infrastructure/adapter/workflow, and M1C broker/snapshot suites passed **115 tests** (`/tmp/m2a2-core-fix-focused-tests.txt`, exit 0). Python compilation, relevant Bash syntax, rehearsal workflow YAML parsing, links in this document, `git diff --check`, and historical benchmark integrity (**25/25**) passed. No Go/Rust compilation or distributed service workload was required or run. These local regressions do not establish hosted distributed acceptance; the failed rehearsal remains failed and another rehearsal requires separate authorization.

## First hosted C2 rehearsal failure — run 50507408014

The supplied retained artifact is `m2a2-core-rehearsal-50507408014`, SHA-256 `1c55b5acaf38e6e6453ab0ee9623f77a556dbfb59607eaa07725f800cb4ae0a5`. It records that task `m2a2-core-c2a-ci.541a0f` (C2a size-0) reached service startup: Kafka started, but the `kafkaready` task-ID validator accepted only the C1 namespace and rejected the registered core task identity. The shared readiness check then timed out. No workload records were submitted; this is a startup failure, not a C2a correctness or measurement result. The other four planned tasks did not run.

The same artifact reports that cleanup's pre-cleanup identity capture failed with `task_network_ownership_mismatch`: Docker's network list supplied a shortened ID while inspection returned the full ID. Cleanup exited 0 and the post-cleanup check found no remaining task network or volumes. Because the before/after ownership evidence chain is incomplete, cleanup is **UNVERIFIED / NOT PASS** for this run. The rehearsal is failed; the absence of remaining resources does not repair the missing pre-cleanup identity proof. The artifact hash and diagnosis above were supplied for this review; the archive itself was not present in the local workspace for independent rehashing.

These are harness integration defects. The correction is limited to admitting the explicitly registered C2a/C2b/C3/C4 task namespaces in `kafkaready` while retaining task-root and credential binding, and requesting full Docker network IDs before validating the listed ID against inspection, exact name and task-owner label. The failed run's outcome and cleanup classification remain unchanged. No registration, resource limit, accepted M1B/M1C/C1 behavior, or V2 activation state is changed.

Correction validation on the local candidate: static admission passed with the 2 GiB reserve; Go admission passed. `kafkaready` tests passed with its loopback-dependent refusal/timeout test excluded because the sandbox denies socket creation. The focused core cleanup/registration, core lifecycle/run-plan/workflow, C1 infrastructure/adapter/workflow, and smoke suites passed 80 tests with one sandbox-only loopback skip. An earlier full host-gate invocation ran 357 tests with 10 errors and four skips: nine errors were loopback socket denials, and one registration test's synthetic executable files were on the checkout's `noexec` mount. Moving only those test binaries to `/tmp` resolved the latter; the registration test passed in the focused suite. Python compilation, Go formatting, shell syntax, workflow YAML parsing, changed-document local links, `git diff --check`, and historical benchmark integrity (25/25) passed. No distributed services ran locally. The complete socket-dependent Go and host gates then passed in the automatic push workflow below.

The automatic push workflow for correction commit `7f2f193684fe6742540eb4efabf96f93264e0d19`, [run 50512515502](https://github.com/KevinKattakayam/datadog/actions/runs/50512515502), completed successfully. Its 357-test host gate, admitted Go/Rust suites, production builds, C5, and C1 S0/S1 smoke compatibility all passed. The retained gate artifact `m2a2-core-gates-50512515502` (artifact `17319738141`, SHA-256 `d6dd1c543dbda166947e2905d3b1638b74770cf41a48c47d014e84bf0ab44e21`) was downloaded and matched GitHub's digest. Registration materialization and the rehearsal were skipped because this was a push event; no C2 workload ran. The historical result for run `50507408014` remains failed before workload submission with cleanup **UNVERIFIED / NOT PASS**.

## Host-gate failure — run 50515731582

[Run 50515731582](https://github.com/KevinKattakayam/datadog/actions/runs/50515731582) targeted `ca12fc9d06daca311af9bca51aed57ccb6182bcb`. Static admission passed, then the host suite ran 357 tests and errored in `test_forwards_authenticated_real_request_and_preserves_response_bytes` while reading an empty receipt file. No registration package was materialized and no rehearsal task executed; the rehearsal job was skipped. The run remains a failed host gate and supplies no C2 outcome. Its gate artifact is `m2a2-core-gates-50515731582` (artifact `17321355300`, SHA-256 `5066ae4d10ddf634de2e285bc5a34592e3c98cc81f067380ceb1af82487de505`).

The test had already received the genuine forwarded response, while the proxy publishes and fsyncs its receipt in the handler's `finally` block after the response write. The regression now waits up to two seconds for the expected receipt count before parsing it, with an explicit assertion if publication does not occur. The readiness/insert test uses the same bounded synchronization for its two receipts. Production response and receipt semantics are unchanged. After static admission passed, the focused proxy suite passed 6/6 with loopback access; the workflow-equivalent 357-test host suite passed locally with loopback access. The initial sandboxed host run was blocked by nine loopback socket permission errors; it was rerun outside the socket-restricted sandbox and passed. Historical benchmark integrity remained 25/25. Run 50515731582 remains recorded as failed, and M2A-2 remains **NOT ACCEPTED**.

## Registered scope and unresolved protocol values

See the consolidated [C2a–C4 registration proposal](M2A2_C2A_C4_REGISTRATION_PROPOSAL.md) for the historical conflict table, protocol-owner decisions, final-registration boundary and rehearsal plan. The five C2a/C2b rehearsal limits are approved; no formal C2a–C4 registration is frozen.

The registered design separates four core questions:

| Condition | Controlled input | Registered correctness and measurement purpose |
| --- | --- | --- |
| C2a | Serialized tag size: untagged, 8 values × 128 characters, 20 values × 256 characters; fixed detector key; one authenticated tenant per isolated task. | Isolate input-size amplification; retain actual broker bytes and exact identity membership. Near-limit and oversized rejection is a separate negative fixture. |
| C2b | 256 versus 1,024 distinct detector keys with fixed payload shape. | Measure detector-state cardinality growth under the unchanged processor configuration; preserve source membership and tenant isolation. |
| C3 | Fixed mixed-size source population with a bounded real ClickHouse response delay below the processor request timeout. | Measure one in-flight request, retained/prefetched bytes, request duration, frontier and recovery without premature commit or lost identity. |
| C4 | Fixed source population and a task-owned 10-second ClickHouse outage after an observed durable frontier. | Observe unchanged outage frontier, source-specific ambiguous/zero durability, physical retries, replay, final frontier and checksum. |

The original conflicting proposals remain preserved in `M2A2_C2A_C4_REGISTRATION_PROPOSAL.md`. The protocol owner approved the bounded design direction and has now approved the complete C2a/C2b rehearsal-only limits below. This approves five feasibility tasks only; it does not approve formal C2 runs, C3/C4 fault parameters, the original 27-task formal campaign, or additional formal C1 repetitions for the reduced-scope release.

The required registered repeat count remains three valid independent runs per included condition. Invalid or inconclusive runs must be retained and explained; calibration and rehearsal runs are not formal repeats. A repetition is its own task with independently initialized services and cleanup. No run may inherit admission from a smaller fixture.

## Implemented preparation component

`scripts/m2a2_core_manifest.py` builds deterministic source manifests only from an explicit JSON registration and a separate condition-specific approval record. The sidecar's exact bytes are SHA-256-bound by the registration and must agree on protocol revision, scenario, condition and paired-protocol digest. This digest binding is not a cryptographic signature. The output binds the registration SHA-256, approval digest, paired-protocol digest, source seed, condition, identities, single-tenant scope, serialized payload bytes and hashes, offered schedule, fault schedule and cap. It writes create-only and reports `prepared_only`; it cannot mark an outcome accepted or start services. In the absence of final approved registration files, no manifest is eligible for experiment execution.

The registration validator fails closed on a provisional status, missing or inconsistent approval sidecar, wrong condition, inconsistent C2a tag stratum, C2b key count, nonintegral `population = rate × duration`, invalid population/duration, cap violations, mismatched pair digest, unregistered C3 hold or hold at/above its effective request timeout, missing rehearsal digest, and C4 outage/frontier/outstanding-set mismatch. Every C2a–C4 record belongs to the approved synthetic tenant `tenant-a`; a production adapter must bind it to the authenticated tenant principal. C2b changes series keys deterministically while preserving payload shape. C3/C4 treatment schedules come from the registration; paired manifests must preserve source identities and required fixed fields.

The candidate has a core-specific service lifecycle and executable `scripts/m2a2_core_fixture.py`. C2a/C2b reuse authenticated C1 Kafka/ClickHouse primitives with `m2a2-core-c2a/c2b` task identities, bind registration/limits and production binary/config digests, start production services and the sampler, capture actual sender dispositions, broker coordinates, durable ledger/snapshot/reducer evidence, native generations, resource samples and cleanup receipts. The run-plan validates the complete three-condition C2a and two-condition C2b rehearsal matrix, performs fresh admission before each sequential task and then runs independent pair evaluators. The C2a generator now keeps tag values constant across identities so its registered single detector key is preserved while serialized payload size changes. The single authenticated tenant does not establish multi-tenant isolation.

The core runner requires condition-specific approved registrations, a create-only manifest and an explicit rehearsal-only limits file whose exact digest is in runtime provenance. The branch-scoped workflow runs host regressions, Go/Rust/reducer gates, production builds and C5/S0/S1 compatibility fixtures. Rehearsal execution is separately opt-in and fails closed on a missing or stale approved plan. Production binaries are built once per source revision and transferred with SHA-256 checks. The workflow's C2 task step now fails immediately on a failed task, confines evidence to the uploaded artifact tree, and enforces a bounded aggregate artifact size. The per-task deadline also bounds the HTTP sender's request timeout; the run-plan sends an interrupt first so the runner can execute cleanup before escalation.

## Common acceptance and evidence inventory

Every formal run must retain, under its own task identity and registered size cap:

- Immutable registration and generated manifest, with source revision, exact binary/image/config digests, seed, identities, tenant mapping, payload hashes/lengths and schedule.
- HTTP offer and acknowledgement receipts, ambiguous/retry classification, broker coordinates/topic generation and original broker bytes.
- Durable attempt membership, canonical/conflict/DLQ dispositions, exact source frontier, sealed M1C snapshot/reducer checksums and tenant-negative assertions where applicable.
- One-second process/cgroup/host samples, native statistics generation IDs and queue roles, owned logical/batch/detector/flush estimates, ClickHouse request count/latency/failure/in-flight series, frontier/backlog and fault markers.
- Task-owned service/container identities, resource limits/events/OOM state, startup and fault logs, sampler stop status, verified process/container cleanup and complete artifact size/hash inventory.

The independent source oracle joins sender receipts, actual Kafka payloads/coordinates, durable M1C source/canonical/conflict evidence, the drained frontier and reducer package. C2a compares measured broker payload bytes; C2b checks tracked detector keys and fixed payload shape. The 256/1,024 cardinalities remain below the processor's 100,000 default capacity and do not establish an eviction threshold.

C3 treatment wiring now starts a task-owned loopback proxy between the production processor and the real ClickHouse endpoint. It forwards the processor's authentication and genuine request/response, holds only the registered eligible ledger INSERT after ClickHouse returns, records bounded digests/timings, and is stopped and retained through the shared process cleanup. The C3 evaluator separately verifies all ingress acknowledgements and the storage-path hold; these are distinct protocol boundaries. It has host proxy tests but no distributed execution evidence.

C4 now polls distinct durable-source count while the sender is active. At the 512-source candidate trigger it captures partial acknowledged receipts, a bounded actual Kafka prefix and ledger rows below the committed frontier, verifies their coordinate membership, then stops/restarts the same immutable task-owned ClickHouse container. During outage the committed frontier must stay fixed while Kafka log-end may grow; recovery verifies complete manifest membership, canonical broker bytes, durable ledger rows, full final drain and post-restart physical writes for every source at or beyond the trigger commit. The 512-source/10-second parameters remain rehearsal candidates, and C3/C4 remain disabled in the approved five-task C2 workflow.

## Approved C2a/C2b rehearsal-only limits

The protocol owner approved this bounded rehearsal envelope and task order. The workflow materializes five registrations, manifests and integrity sidecars only after production binaries pass build/compatibility gates and exact binary/image digests are available. These are rehearsal records, not formal registrations or acceptance decisions.

| Item | Approved rehearsal value | Basis / status |
| --- | --- | --- |
| Conditions and order | C2a size-0 → size-8x128 → size-20x256 → C2b keys-256 → keys-1024 | Five isolated tasks, serial; rehearsal only. |
| Stimulus | 1,024 identities; 40 offers/s; 25.6 s; one authenticated tenant; one partition | Approved design direction; not a formal repetition. |
| C2a raw serialized record bytes | 162 B, 1,329 B and 5,641 B per record; 165,888 B, 1,360,896 B and 5,776,384 B aggregate | Computed from the current deterministic serializer; hosted broker capture remains authoritative. |
| Expected captured broker JSONL | Approximately 0.46 MiB, 1.96 MiB and 7.57 MiB | Base64 and coordinates increase retained size; estimate only. |
| Sender lateness / request timeout | 250 ms maximum lateness; 2,000 ms HTTP request timeout | Approved for rehearsal; any missed deadline fails the task. |
| Kafka / ClickHouse limits | Each 768 MiB memory, `memory_swap == memory` (no additional swap), 1 CPU, 256 PIDs | Preserve accepted C1 resource envelope. |
| Processor process-group ceiling | 384 MiB sampled RSS cancellation threshold | Reuse C1 profile; sampled control, not a hard cgroup cap. |
| Host reserve / admission | 2 GiB reserve; fresh `m2a2-c1` admission before every task | Preserve registered reserve and accepted admission mechanism. |
| Readiness / sampler | 90 s readiness; 360 s sampler maximum | Proposal within existing bounded lifecycle; covers schedule, 120 s drain and bounded snapshot/reducer capture with margin; final scrape must be present. |
| Drain / task deadline | 120 s drain; 600 s per-task deadline plus up to 240 s cleanup grace | Maximum 14 minutes per task including cleanup; interrupt is sent before escalation. |
| Evidence cap | 64 MiB per task; 352 MiB aggregate rehearsal artifact | Hard rehearsal caps, including failure evidence and plan metadata. |
| Workflow deadline / order | 220 min rehearsal job; size-0 → size-8x128 → size-20x256 → keys-256 → keys-1024 | Sequential, with fresh admission per task; five maximum task+cleanup windows use 70 minutes. |
| Artifact retention | 14 days rehearsal/gate evidence; 2 days binaries and generated registration package | Matches configured workflow retention. |

The hosted generator binds the five conditions to the source revision, actual production binary and image digests, configuration, limits, manifests and ordered plan. SHA sidecars establish integrity binding, not a digital signature. The first rehearsal attempt is recorded above; it yielded no workload result and is not a formal repetition.

## Hosted execution plan

After protocol reconciliation and publication authorization, use one branch-scoped workflow that builds and hashes production binaries once before any service is launched. Run one condition/repetition at a time, sequentially, with a fresh per-run preflight, unique task topics/group/ports/volumes, independent fault schedule, stop-file sampler lifecycle, cleanup and evidence cap. Reuse the same immutable binary only where source/config provenance is identical and record that digest in every run manifest. A workflow may batch independent conditions serially, but it must preserve each of the registered three independent repetitions and must not share live services, state, topics, group offsets or evidence roots across repetitions. Fail fast on correctness/resource/cleanup errors while retaining the failing run artifact; do not automatically replace a failed repetition.

The hosted profile must be separately admitted for the actual population, and must retain the registered Kafka/ClickHouse hard caps, CPU/PID/swap bounds, 2 GiB host reserve, sampler group ceiling and artifact caps. C3 proxy delay and C4 outage scripts require rehearsal evidence and explicit duration/frontier registration before any formal run. Local Docker/Kafka/ClickHouse work is not authorized by this document.

## Local evidence and remaining work

Fresh static admission was denied because more than 1 GiB of swap was occupied (approximately 704 MiB free of 2 GiB); no local tests, compilation or distributed service workload were run after denial. The 2 GiB reserve was preserved. The latest C4 live-trigger correction and integration suite must pass hosted pre-execution gates before any task runs. No local Docker, Kafka or ClickHouse workload was launched.

Publication is the next boundary: review and authorize one commit/push to the isolated `validation/m2a2-core-harness-prep` branch. Its automatic gates include host, Go/Rust/reducer, production build and C5/S0/S1 compatibility. The five-task execution is a separate workflow dispatch after publication and gate success. C3/C4 still need distributed rehearsals and fault registrations. The original formal campaign and extra formal C1 repetitions are excluded from the reduced-scope release; this does not change the historical M2A-2 acceptance record or enable the V2 ledger.

### Development candidate after run 50525832832

The C3 treatment now forwards bounded fixed-length and chunked ClickHouse
requests, then drops one selected ledger acknowledgement after observing a
successful upstream response. Its evaluator requires a later successful
request with the same ledger request digest. Ingress acknowledgements and
independent final source and reducer checks remain separate gates.

C4 now binds the captured broker prefix to completed sender receipts by event
ID, distinguishes durable uncommitted attempts from missing durability, and
uses an authenticated raw-partition observation during the stopped interval.
The controller records restart and readiness separately. A moving commit
frontier during trigger capture remains a failed precondition. Run processor
crash and restart checks through the existing bounded M1B recovery fixture, which
can now explicitly select either batch policy. C3 and C4 still require
reviewed registrations and fresh admitted fault evidence. C4 registrations now bind `frontier_sample_interval_ms` (250–1,000 ms) to the
fixture observer and its outage receipt. This is a target sampling cadence.
Production ClickHouse retries retain their existing jitter.

For an isolated fault run, prepare one C3 or C4 treatment registration with its
existing approval sidecar and the reviewed fault record at
`<registration>.rehearsal.json`, whose bytes match `rehearsal_sha256`. Generate
the manifest with `m2a2_core_manifest.py`. The existing plan runner accepts
`--fault` with a version-one plan containing that single task and stages its
manifest before execution. Use a distinct task ID and a plan-local
`tasks/<task-id>` evidence directory. The fixed/adaptive outage comparison
uses `--comparison` with two C4 treatment registrations for the same fault
record and workload. This source work supplies no approved fault registration
or executable result.

The lifecycle adapter accepts the registered C4 helper names and the shell
drain permits the registered C3 and C4 windows. Snapshot capture rechecks
container and processor identities around broker observation. Evidence
publication requires a successful credential-redaction receipt for runtime
artifacts. Run 50525832832 and its cleanup remain **FAIL**. Formal M2A-2
acceptance remains pending. This candidate has source review only.
