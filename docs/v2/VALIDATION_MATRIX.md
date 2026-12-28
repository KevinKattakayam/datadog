# Validation matrix

**Current milestone status:** M1B isolated development correctness and security and M1C C1–C6 bounded development acceptance are closed for their separately validated revisions. C6 passed at `58cd4f1e236555b2617644aa2cf905d083f15adf`; exact run/artifact evidence and limitations are in `evidence/m1c-closure-2026-12-14/README.md`. The Milestone 0 and M1A tables below are historical snapshots, not current results. The broader M1 detector/deployment gate, production activation and M2 work are not marked complete.

**M2A-2 update:** C1 feasibility calibration is **FEASIBLE** for one pair at source `fcc6f552acb8fa9b4bed3ad6284cf41c41cc25a0`, hosted [run 50463410604](https://github.com/KevinKattakayam/datadog/actions/runs/50463410604), artifact `17300267351`. Both arms acknowledged 1,600 identities; correctness, measurement and cleanup passed; matched-pair result was FEASIBLE. This does not satisfy original M2A-2 acceptance. The five C2a/C2b rehearsal-only limits and task order are approved; registrations and manifests are generated after the hosted build to bind actual binary/image digests. The first C2 rehearsal, [run 50507408014](https://github.com/KevinKattakayam/datadog/actions/runs/50507408014), failed during startup of C2a size-0 before workload submission: Kafka started, but `kafkaready` rejected the registered core task namespace and the readiness check timed out. The supplied artifact `m2a2-core-rehearsal-50507408014` (SHA-256 `1c55b5acaf38e6e6453ab0ee9623f77a556dbfb59607eaa07725f800cb4ae0a5`) also records pre-cleanup identity capture failure because Docker listed a shortened network ID; cleanup exited 0 and post-cleanup found no network or volumes, but cleanup remains **UNVERIFIED / NOT PASS**. The four remaining tasks did not run. M2A-2 remains **NOT ACCEPTED**. Details are in `M2A2_CORE_EXPERIMENT_PREPARATION.md`.

For M2A-2 C1, the prior startup failures (`50329558915`, `50335464651`), sender-lateness failures, and provenance failure remain historical, with the OOM mechanism unproven. The later authenticated readiness and `c1-native-coverage-v3` candidate passed one feasibility pair in run `50463410604`. The core rehearsal host/compatibility gates and registration materialization passed for `cd8f9bbc944a589bd50b64d82098c9be05e49366`; the first distributed task failed before workload submission as described above. The local correction candidate passed static and Go admission plus the focused host regressions; loopback-dependent tests remain blocked by the sandbox. No corrected distributed task has run. C2a/C2b rehearsals are not formal repetitions and do not complete M2A-2. See `M2A2_C1_HOSTED_VALIDATION.md` and `M2A2_CORE_EXPERIMENT_PREPARATION.md`.

Source: `955b703757c959284e31420b17e734df37bf9753`. “Implemented” means code exists; “tested” below refers only to this Milestone 0 execution. Historical reports do not change current status.

| Capability | Implemented | Newly tested | Status / missing proof |
| --- | --- | --- | --- |
| Resource admission | New read-only preflight | static admitted; go/rust/stack/benchmark denied | Conservative fail-closed policy; no peak calibration or runtime enforcement |
| Go formatting | Yes | PASS, empty gofmt output | Behavioral tests blocked by admission; ingestor toolchain too old |
| Rust formatting | Yes | PASS cargo fmt | Locked tests/clippy blocked by admission |
| Shell harness syntax | Yes | PASS bash -n | Does not validate commands or recovery semantics |
| Prometheus chart copies | Yes | PASS make helm-check-rules | promtool absent; semantic rule tests unexecuted |
| Grafana dashboard JSON | Five files | PASS parse | SQL unexecuted; timestamp/schema and tenant issues R7/R12 |
| Ingestion/SDK delivery | Sync acknowledgments, partial responses, bounded retries | No | Unit/race/vet blocked; retry dedup absent R3 |
| Kafka-to-storage durability | Write then sync commit, bisection, pause | No | Integration/chaos blocked; partial-write/rebalance proof missing R2 |
| Canonical raw replay | ReplacingMergeTree Kafka coordinates | No | Historical FINAL smoke only; event-retry identity absent |
| Replay-aware rollups | No | No | R1 confirmed in schema; counts/quantiles not replay-safe |
| Deterministic detector replay | No | No | R4 state uncheckpointed; detector unit/evaluation suite unexecuted |
| Resource-adaptive processing | Partial fixed record/state bounds | No | R5 byte bounds and measured adaptive control absent |
| Alert fanout | Awaited serial best effort | No | R6 failures can commit without delivery |
| Tenant auth/quota | Key-derived tenant, per-replica buckets | No | Unit/race blocked; cluster quotas/query authorization unverified/absent |
| Tenant query isolation | Shared broad Grafana role | No | R7 no enforced row boundary demonstrated |
| DLQ | Acked producer with source headers | No | No query sink/recovery tooling demonstrated; R10 payload-stage mismatch |
| OTLP | Collector to monitoring backends | No | No demonstrated OTLP metric path to custom Kafka/ClickHouse pipeline |
| SLO | Rules and fixtures | Copy parity only | R9 semantic defects; promtool absent |
| Helm/Kubernetes | Resources, probes, secrets, policies, scaling guards | Copy parity only | Helm/kubeconform absent; runtime unverified |
| Compose/integration/chaos | Existing harnesses | No | Docker denied; resource gate denied |
| Terraform | EKS/VPC/IAM/storage definitions | No | No init/plan/provisioning; intentionally outside authorization |
| Security | CI scanners, manifests/locks, nonroot images | No | No current advisory/image evidence; R13 remains open |
| Benchmarks | Load/median and recovery scripts, historical evidence | No | R8 membership/counting defects; zero new performance claims |

Exact baseline outputs: `evidence/baseline.txt`; resources: `evidence/preflight-*.json`; full source inventory/hashes: `evidence/tracked-inventory.json`.


## M1A candidate additions (not runtime verified)

| Capability | Source implemented | Tests added | Executed / acceptance |
| --- | --- | --- | --- |
| Version/ID and legacy JSON | Additive metric fields, version/ID validation, legacy marker | model, producer, handler, Rust envelope | Formatting only; executable suites blocked |
| SDK logical IDs | Random per observation, caller IDs, attribute snapshot, immutable requeue | SDK identity tests: unique observations, connection/503/malformed207, partial retry | Not executed; no durable SDK queue claim |
| Trusted semantic hash | Single Go implementation; overwrite tenant/hash/time at producer boundary | golden vectors, order/zero/tenant/units/time/Unicode/invalid numeric tests | Not executed; Rust only interprets shared vectors |
| Conflicts | Pure comparison specification | model classification table | No ledger lookup or deduplication implemented |
| Source provenance | Broker topic/partition/offset, optional persisted generation header | producer and Rust source/legacy/generation tests | Not executed; metadata not in ClickHouse yet |
| Generation deployment | Optional Helm producer environment | Source inspection; Helm executable unavailable at M0 | Render/rollout unverified |
| M1A acceptance | Source candidate only | Focused plus existing suites required | **NOT ACCEPTED**, preflight exit 2 |

See EVENT_CONTRACT.md and HANDOVER.md. M0 baseline results above are historical to that checkpoint; they are not proof for modified application code. M1A static checks are separately recorded in evidence/m1a/commands.txt.


## M1A focused review

| Review correction/coverage | Result |
| --- | --- |
| Missing/null partial-response fields; response read errors | Corrected; SDK ambiguity regression sources added, unexecuted |
| Invalid UTF-8 in SDK fields/maps | Rejected before encoding; regression source added, unexecuted |
| Duplicate/null/conflicting reserved Kafka headers and tenant/schema mismatch | Production decoder rejects; shared-vector/header tests updated, unexecuted |
| Unversioned ingested_at_ms | Rejected with other unversioned identity metadata; regression source added, unexecuted |
| Golden canonical bytes and Kafka serialization | Production functions exercised by new/extended test sources; unexecuted |
| Repeated wire attempts and attribute snapshot | Added SDK 503→207→202 regression source, unexecuted |
| Resource admission | One go preflight: DENIED, exit 2; no executable validation |
| Acceptance | **BLOCKED / NOT ACCEPTED**; see M1A_REVIEW.md and evidence/m1a-review/commands.txt |

## M1A environment diagnosis (latest)

| Item | Outcome |
| --- | --- |
| Preflight detection | Corrected leaf CPU-controller inheritance false positive; mounted root memory files remain unavailable, fail closed |
| Go admission | DENIED once, exit 2: 3,914,534,912 bytes available vs 4,294,967,296 requirement; cgroup root memory limit unknown |
| Toolchains | Go 1.22.5 below ingestor 1.25.0; Rust/Cargo 1.95.0 present; Helm absent; Docker socket denied |
| Executable SDK/ingestor/Rust tests | NOT RUN after denial |
| Static checks | Python syntax, diff whitespace, historical benchmark SHA256 inventory PASS; see evidence/m1a-validation/commands.txt |
| M1A acceptance | **BLOCKED / NOT ACCEPTED**; M1B entry gate not satisfied |

## M1A latest executable checkpoint

| Check | Result |
| --- | --- |
| Cgroup root fixture regression | PASS: 6 tests; thresholds unchanged |
| Go resource admission | PASS: 5,710,413,824 available bytes; effective ingestor Go 1.25.0, SDK Go 1.22.5 |
| Focused ingestion packages | PASS: 4 packages (`model`, `producer`, `handler`, `validator`) |
| Selected SDK identity and UTF-8 tests | PASS: 2 tests |
| Full SDK HTTP suite | BLOCKED: loopback bind denied by sandbox; initial read-only Go cache resolved with /tmp task cache |
| Rust resource admission and tests | DENIED: 5,776,482,304 bytes available vs 6 GiB required; 0 Rust tests attempted |
| Helm | PASS: v3.16.2, lint, default and generation-configured renders |
| Docker/integration | BLOCKED: daemon socket permission denied here; not attempted |
| M1A acceptance | **BLOCKED / NOT ACCEPTED** pending SDK HTTP and Rust executable validation and remaining documented regression/compatibility gate |


### M1A remaining validation update

| Check | Result |
| --- | --- |
| Full SDK HTTP and identity suite | PASS: `go test -p 1 -count=1 ./...`, 1.644s, with scoped local loopback permission |
| Rust admission | DENIED once: 4,989,579,264 bytes versus 6 GiB; no Rust tests run |
| M1A acceptance | **BLOCKED / NOT ACCEPTED** pending Rust contract/compatibility tests and separately admitted remaining compatibility checks |

### Hardware-aware M1A completion

| Check | Latest result |
| --- | --- |
| Rust focused admission | PASS: 2.5 GiB incremental budget + 2 GiB reserve; single-job bounded runner |
| Rust envelope contracts | PASS: 6 tests; peak process-group RSS 512,405,504 bytes during compile |
| Full existing Rust unit binary | PASS: 56, FAIL: 0, IGNORED: 1 (NAB data); local listener required scoped approval |
| Full Go ingestor | PASS: five test-bearing packages; two packages with no test files |
| SDK and Helm | Previously PASS: full SDK suite, Helm lint, default/configured renders |
| Distributed integration, chaos, benchmark | UNVERIFIED; separate stack/chaos/benchmark profiles exceed this host or lack Docker access |
| M1A code/unit contract acceptance | **ACCEPTED**; deployment and distributed-system compatibility remain unverified |

## M1B validation continuation (latest)

| Gate | Result | Remaining proof |
| --- | --- | --- |
| Code build and unit | PASS: single-job compile; current binary 64 passed, 0 failed, 2 ignored; focused ledger 4/4, consumer boundary 3/3 | Ignored NAB data test; no distributed claim |
| Pinned ClickHouse 24.3 schema/projection | PASS: fresh/additive/repeated migration, exact oracle 4 canonical/2 conflicts, replay, late/window conflict, forced merge; SQL alias defect fixed | Existing live volume backup/rollback and tenant query policy unverified |
| Production writer | PASS: one shared-golden attempt persisted with exact identity/hash/payload/provenance; canonical 1, conflicts 0 | No Kafka input or distributed transaction in this check |
| Simulated lost acknowledgement | PASS: local mock received complete identical insert twice after first response was withheld | Test double; no real broker/ClickHouse failure injection |
| ClickHouse startup | Root cause confirmed: default 512 scheduling threads exceeded disposable 256-PID cap; 16-thread test config started pinned image | Production performance tuning unverified |
| Kafka-backed failure tests | BLOCKED: two-container gate denied at 5,363,134,464 vs 5,368,709,120 bytes required; broker never started | Commit uncertainty, revoke, crash, DLQ outage, exact acknowledged-source membership |
| Compatibility and isolation | Source flag defaults off; M1A code/unit remains accepted | Mixed-version runtime, topic registry/repair, tenant-negative authorization unverified |
| Historical benchmarks | 25 files, no changes | No new throughput claim |
| M1B acceptance | **Code/unit PASS; isolated SQL PASS; distributed runtime BLOCKED; overall NOT ACCEPTED** | Keep flag disabled; M1C entry denied |

See `M1B_LEDGER.md` and `evidence/m1b-validation-commands.txt` for exact scope and measurements. Older M1A/M1B BLOCKED rows above are historical; M1A code/unit acceptance remains in force.

### M1B ownership and authorization continuation (current)

| Gate | Current evidence | Status |
| --- | --- | --- |
| Rust application boundary | Current binary: 65 passed, 0 failed, 2 ignored; focused consumer tests 4/4. Revocation evidence is retained if assignment lookup fails; local prewrite and precommit filters exclude revoked work. | Unit PASS; broker commit race unverified |
| Dashboard ledger access | ClickHouse 24.3.18.7: prior broad `grafana_ro` grant read the ledger; additive bootstrap replaced it with six legacy-table grants. Legacy metrics query passed; ledger and canonical-view queries failed with code 497. | Isolated SQL authorization PASS; shared legacy reads remain cross-tenant |
| Kafka and ClickHouse runtime | New two-container admission denied with less than the required 5,368,709,120-byte effective headroom; no broker or combined environment started. | BLOCKED: scenarios A–I, exact acknowledged-source membership, commit/rebalance fencing, mixed-version runtime and topic recreation |
| Overall | Ledger remains disabled. Existing writer/SQL checks remain valid; distributed guarantees have no broker-backed evidence. | **M1B NOT ACCEPTED; M1C blocked** |

Commands and resource evidence: `evidence/m1b-distributed-commands.txt`.

### M1B small Kafka runtime continuation (current)

| Gate | Newly executed evidence | Decision |
| --- | --- | --- |
| Code/unit and pinned ClickHouse writer/SQL | Prior passing evidence retained; no affected production source changed | PASS for prior scope |
| Lightweight admission | `m1b-distributed-small` admitted at 6,101,819,392 effective bytes; 2.5 GiB incremental envelope plus 2 GiB reserve. Replays and recovery runs separately admitted. Hard container caps: Kafka 1 GiB, ClickHouse 768 MiB, ingestor 128 MiB; processor sampled group RSS ceiling 384 MiB. | PASS for bounded single-processor fixture only |
| Kafka-backed exact membership | Five source offsets 0–4: one retained legacy, four authenticated V2 HTTP 202 acknowledgements. Independent semantic hashes, trusted tenant, source generation and payloads matched; canonical identity set had two members and one explicit conflict. Broker frontier 5/5. | PASS for fixture |
| Deliberate replay | Broker offset reset 5→1, same group replayed four durable V2 records: nine physical rows, still five exact source records, same two canonical identities and one conflict. Broker frontier returned to 5/5. | PASS for replay; not a crash-window injection |
| Rejection and DLQ | Malformed offset 5 retained original bytes/headers; frontier 6/6. With disposable DLQ topic absent, offset 6 publication failed and frontier remained 6/7; after topic recreation original bytes appeared and frontier became 7/7. A 70,000-byte offset 7 was rejected under a 64 KiB limit, exact DLQ bytes matched SHA-256, and frontier became 8/8. | PASS for these broker-backed fixtures |
| Topic incarnation | Ingestor restart retained generation 1. After disposable topic recreation and explicit token change, old and new records both had partition 0/offset 0 but different generations; repeated logical event had two source records and one canonical effect. | PASS for configured path; no automatic registry/fencing |
| Commit/rebalance/fault injection | No actual crash between write and commit, ambiguous ClickHouse acknowledgement with broker, uncertain broker commit, second-processor rebalance, mixed-version runtime or complete compatibility matrix was executed. | BLOCKED / unverified |
| Tenant access | Prior pinned ClickHouse negative shared-role check retained | PASS for V2 dashboard denial; deployment writer scope remains open |
| Overall | Feature remains disabled by default. | **M1B NOT ACCEPTED; M1C blocked** |

See `evidence/m1b-small-commands.txt`, its preflight JSON, exact manifest/SQL exports, and bounded service logs. The earlier blocked row describes the larger profile; this smaller profile does not establish the remaining distributed gates.

### M1B crash-fixture admission (latest)

| Gate | Evidence | Decision |
| --- | --- | --- |
| Crash after persistence before commit | Prebuilt binary contains the failpoint; source order places abort after awaited writes and before commit. `m1b-distributed-small` denied at 4,319,850,496 effective bytes versus 4,831,838,208 required. No workload started. | BLOCKED; no runtime result |
| Ambiguous database/broker acknowledgement, in-flight rebalance, mixed-version runtime | No new executable evidence under denied combined admission. | UNVERIFIED |
| M1B overall | Prior unit, SQL, writer, dashboard denial and bounded broker fixtures retained. | **NOT ACCEPTED; ledger disabled; M1C blocked** |

Exact command and measurements: `evidence/m1b-crash-blocked.txt` and `evidence/m1b-crash-preflight.json`.

### M1B crash recovery (latest)

| Gate | New runtime evidence | Decision |
| --- | --- | --- |
| Minimal admission | Separate 1.75 GiB incremental profile, 2 GiB host reserve retained; prebuilt binaries and hard 768 MiB Kafka/512 MiB ClickHouse caps. | PASS for one-record crash fixture |
| Crash after durable write, before commit | Production failpoint aborted after one persisted row; broker had no committed offset and log end 1. Restart replayed offset 0: exact two physical attempts, one source identity, one canonical payload; broker frontier 1/1. | PASS for tested source |
| Resource envelope | Kafka peak 508,588,032 bytes; ClickHouse reached its 536,870,912-byte cap with 684 max events, no OOM; no container swap. | Minimal profile limited to this fixture |
| Remaining distributed gates | Ambiguous database/broker acknowledgement, commit fencing, in-flight rebalance, mixed-version runtime and automatic topic-generation registry were not executed. | UNVERIFIED; **M1B NOT ACCEPTED** |

Exact commands and exports: `evidence/m1b-crash-runtime.txt`, `evidence/m1b-crash-attempts.jsonl`, `evidence/m1b-crash-canonical.jsonl`.

### M1B ambiguous database acknowledgement (latest)

| Gate | New evidence | Decision |
| --- | --- | --- |
| Separately admitted one-record profile | `m1b-ack-small` with 2 GiB incremental budget and 2 GiB reserve; Kafka/ClickHouse 768 MiB hard caps, prebuilt processor and bounded proxy. | PASS |
| Server accepted insert, response lost | Proxy observed upstream HTTP 200 for complete ledger INSERT, withheld response; retry sent identical 206 bytes and received HTTP 200. | PASS |
| Exact logical effect | One acknowledged Kafka source at partition 0/offset 0; two persisted physical attempts, one canonical identity and exact payload; broker frontier 1/1. | PASS for fixture |
| Resource | Kafka peak 443,670,528 bytes, ClickHouse 324,947,968; no cgroup max/OOM events or container swap. | PASS for fixture |
| Remaining M1B gate | Ambiguous broker commit, ownership fencing, in-flight rebalance, mixed-version runtime and generation registry. | UNVERIFIED; **M1B NOT ACCEPTED** |

Evidence: `evidence/m1b-ack-runtime.txt`, `evidence/m1b-ack-proxy.jsonl`, `evidence/m1b-ack-attempts.jsonl`, `evidence/m1b-ack-canonical.jsonl`.

### M1B commit and rebalance admission (latest)

| Gate | New evidence | Decision |
| --- | --- | --- |
| Two-processor rebalance | `m1b-distributed-rebalance` denied at 4,315,095,040 effective bytes versus 5,234,491,392 required. No services started. | BLOCKED |
| Independent generation configuration run | `go` denied at 4,218,761,216 versus 4,294,967,296 required. No ingestor started. | BLOCKED |
| OffsetCommit uncertainty and fencing | Pinned local client source includes group generation/member; no broker-backed accepted/rejected/lost-response fixture ran. | UNVERIFIED |
| Overall | Prior crash and database-acknowledgement passes remain valid; ledger stays disabled. | **M1B NOT ACCEPTED; M1C blocked** |

Exact admission output: `evidence/m1b-commit-rebalance-admission.txt` and adjacent preflight JSON files.

### M1B manual workflow candidate

| Gate | Newly prepared evidence | Decision |
| --- | --- | --- |
| OffsetCommit request absent from broker | Frame-aware one-shot drop-request fixture and independent broker frontier assertion | Harness static checks PASS; runtime UNVERIFIED |
| OffsetCommit accepted, reply withheld | Forwarded frame, captured broker reply and independent committed-offset assertion before recovery | Harness static checks PASS; runtime UNVERIFIED |
| Broker-rejected stale generation and in-flight two-owner rebalance | No executable fixture prepared in this continuation | UNVERIFIED |
| Mixed-version runtime and topic-generation registry enforcement | Earlier configured generation fixture retained; full matrix/registry absent | UNVERIFIED |
| Overall | Prior code/unit, SQL, writer, authorization, crash and database-ack fixtures retained | **M1B NOT ACCEPTED; ledger disabled; M1C blocked** |

See `evidence/m1b-manual-workflow-commands.txt` and `M1B_REMOTE_VALIDATION.md`. YAML structure checks do not establish runner or broker behavior.

### M1B consolidated candidate, current source

| Gate | Status | Evidence or blocker |
| --- | --- | --- |
| Current Go/Rust generation and barrier code | IMPLEMENTED, NOT TESTED | Go profile denied at 3,697,041,408 bytes versus 4 GiB; Rust compilation not attempted because this is below its larger focused requirement. |
| Protocol-aware OffsetCommit parser | PASSED synthetic 3/3 | `evidence/m1b-consolidated-commands.txt`; actual broker versions still NOT RUN. |
| Six recovery/compatibility CI fixture stages | IMPLEMENTED candidate, NOT RUN | `M1B_REMOTE_VALIDATION.md` exact scenario matrix; YAML/shell/static checks passed, no broker or ClickHouse in this continuation. |
| Helm V2 activation guard | PASSED render checks | Default, required-generation negative and configured positive renders, Helm 3.16.2. |
| Trusted raw-topic writer ACL | Fixture IMPLEMENTED, production control NOT IMPLEMENTED; NOT RUN | `scripts/m1b_ci_writer_auth.sh` fails if an unauthenticated producer appends; expected to fail against current plaintext broker. Requires principal/ACL integration. |
| Concurrent topic recreation fence | NOT VERIFIED | Metadata-before-produce check is not atomic; sequential recreation fixture cannot prove this race. |
| Prior M1B SQL/writer, authorization, crash and DB-ack evidence | PASSED for prior candidate | Retained; new Rust source requires fresh unit/runtime checks where affected. |
| Overall | **M1B NOT ACCEPTED** | Flag remains false; M1C blocked. |

### Protected-writer source candidate, current continuation

| Gate | Status | New evidence or blocker |
| --- | --- | --- |
| Go/Rust SASL clients and startup guards | IMPLEMENTED, UNCOMPILED | Go and focused Rust admission denied at 3.37/3.35 GB effective headroom; see `evidence/m1b-security-candidate.txt`. |
| Kafka ACL least privilege | IMPLEMENTED fixture, NOT RUN | Task-owned pinned broker config grants admin provisioning, ingestor raw write, processor raw read and alert/DLQ write; outsider, anonymous and app administration negative assertions. Docker inaccessible and memory gate denied. |
| Topic incarnation | IMPLEMENTED candidate, NOT RUN | Authenticated broker UUID lookup and expected-generation fence; metadata-check/produce race remains and requires controlled admin lifecycle. |
| Helm activation | PASSED static render | SASL_SSL, distinct Secret-backed principals, CA, expected UUID and verified-ACL assertion required; assertion is not proof of deployed ACLs. |
| Seven manual runtime scenarios | IMPLEMENTED candidate, NOT RUN | Secure task broker wired into the scenario scripts; compatibility now asserts baseline-binary exclusion. Workflow YAML parses, but broker behavior and application compilation remain unverified. |
| Prior unit/SQL/writer/crash/database-ack | PASSED on prior candidate | Retained historical evidence; new client/config changes require affected current-source tests. |
| Overall | **M1B NOT ACCEPTED** | Ledger remains off; no M1C. |

### Hosted CI publication checkpoint

| Gate | Status | Evidence |
| --- | --- | --- |
| Standard-runner workflow | PREPARED, NOT RUN | Branch-scoped push on `validation/m1b-ci`, `ubuntu-24.04`, actual memory/disk/Docker preflight, bounded builds and nine sequential fixtures. |
| Current-source crash and database-ack regression | PREPARED, NOT RUN | Existing secure task-broker setup reused; exact source/canonical oracle and broker frontiers required. Previous runtime passes remain historical because Kafka client/security code changed. |
| Publication review | STATIC PASS | No key/token signature, real `.env`, binary, >1 MB changed artifact or personal path in candidate; 25 historical benchmark hashes unchanged. |
| Runtime acceptance | NOT RUN | Candidate push is an authorized future action; no local build, remote workflow or deployment was started. M1B remains **NOT ACCEPTED**. |

### Hosted run 48943469315 and local repair

| Gate | Status | Evidence |
| --- | --- | --- |
| Infrastructure smoke; current Go/Rust build and unit | PASSED on published 84120dd | Verified run artifacts; 67 Rust passed, two ignored; Go and SDK passed. |
| Nine distributed scenarios | 1 reported PASS, 8 FAILED on 84120dd | Request-loss report lacks replay attempt evidence and is not accepted for repaired source. See `evidence/m1b-run48943469315-repair.txt`. |
| Empty-list rebalance and process lifecycle corrections | IMPLEMENTED, NOT EXECUTED | New Rust and host-only regressions require admitted execution; local rust-focused/static gates denied. |
| Overall | **M1B NOT ACCEPTED** | Ledger remains disabled; a fresh hosted run and exact artifact reconciliation are required. |

### M1B hosted run 12 acceptance review — current

| Requirement | Status | Evidence / remaining condition |
| --- | --- | --- |
| Current-source build, unit and infrastructure smoke | **VERIFIED PASS** for `786ee892` | Supplied independently verified archives: 13/13 smoke, 33/33 lightweight, Rust 68 passed/0 failed/2 ignored, affected Go ingestor and SDK suites. See `evidence/m1b-run12-acceptance-2026-12-14/README.md` for provenance. |
| Nine distributed correctness and cleanup gates | **VERIFIED PASS** for `786ee892` | Exact source/canonical reconciliation, broker frontiers, DLQ and ACL negatives in all nine; all host-process and Docker cleanup gates passed. |
| Isolated pinned ClickHouse schema, writer and dashboard denial | **PASS for earlier isolated fixtures** | Fresh/additive migration and writer tests passed; `grafana_ro` denied V2 attempts/views. Existing-volume backup/restore and deployed grants are separate. |
| SASL_SSL with trusted CA, hostname checks and distinct file-backed clients | **IMPLEMENTED, RUNTIME UNVERIFIED** | Run 12 used loopback SASL/PLAIN with ACLs. Focused pinned-broker positive/negative TLS execution remains. |
| Deployed Kafka ACLs and Secret-backed identities | **PRODUCTION PREREQUISITE** | Verify actual raw, group, alerts, DLQ and administration grants and denials; inspect Kubernetes Secret references and file permissions before asserting ACL verification. |
| Tenant-scoped ClickHouse reads | **GENUINE BLOCKER** | Shared `grafana_ro` can still read legacy dashboard tables across tenants. Require a server-side tenant query boundary and positive own-tenant/negative cross-tenant tests before any tenant-facing release. |
| Topic recreation | **PASS sequentially; explicit limitation** | Old/new UUID reconciliation passed. Metadata lookup and Produce are not atomic; privileged concurrent recreation requires the documented stop/drain/recreate/restart protocol. |
| Overall M1B / M1C entry | **DISTRIBUTED GATE PASS; FULL M1B NOT ACCEPTED** | Production-equivalent TLS and tenant/deployment authorization evidence remain. Ledger disabled; M1C entry not satisfied. |

### Focused M1B security implementation candidate — current local branch

| Gate | Status | Evidence / remaining condition |
| --- | --- | --- |
| TLS and tenant executable fixtures | **IMPLEMENTED, SERVICE RUNTIME UNVERIFIED** | Separate `validation/m1b-security` workflow; local broker/ClickHouse admissions denied. See `evidence/m1b-security-2026-12-14/README.md`. |
| Lightweight regressions and current Go fixture binaries | **LOCAL PASS** | 37 tests passed with loopback permission; four required Go binaries built under go admission. Rust build denied by unchanged resource profile. |
| ClickHouse tenant boundary | **SOURCE CANDIDATE, PINNED RUNTIME PENDING** | Dedicated tenant reader identities with restrictive row policies on five tenant-bearing tables; no DLQ/V2 grants. Operator Grafana remains cross-tenant and must stay operator-only. Fresh/additive and direct SQL negative fixture prepared. |
| Secure Helm activation | **STATIC PASS** | SASL_SSL, CA and separate Secrets rendered; default ledger false and six invalid V2 configurations rejected. Running deployment unverified. |
| Overall at that checkpoint | **FULL M1B NOT ACCEPTED** | Historical candidate status. Superseded by final hosted acceptance below; deployed controls remain activation prerequisites. |

### Final M1B hosted acceptance — distributed baseline plus security run 5

| Gate | Result | Evidence |
| --- | --- | --- |
| Distributed correctness | **PASS, 9/9** | Exact baseline `786ee8920b0e876a67bade6d1cbd8917314ca0e7`; run 12 evidence in `evidence/m1b-run12-acceptance-2026-12-14/README.md`. |
| Security build and lightweight suite | **PASS** | Revision `3e6c4224b5bb397fdc38057a2f4b960b07b5166e`; 45 lightweight tests; current Go/Rust binaries built. |
| SASL_SSL, ACLs, offsets and cleanup | **PASS** | Run `49226387855`, artifact `16723187425`; ten negative client probes, eleven ACL assertions, committed/end offset 1, cleanup gates passed. |
| ClickHouse tenant boundary and writer grants | **PASS, isolated pinned fixture** | Two tenant users own/cross-tenant checks on five tables; unauthorized DLQ/V2 reads and inserts denied; processor grants restricted; additive migration passed. |
| Helm | **PASS, rendered controls** | SASL_SSL/Secret-backed secure render, ledger default false and six negative configurations. This is not running-deployment verification. |
| M1B isolated development acceptance | **CLOSED / PASS** | Composite of the exact distributed and security revisions above. Supplied artifact review; archive bytes unavailable for fresh local verification. |
| M1B production activation | **NOT AUTHORIZED / PREREQUISITES REMAIN** | Verify deployed certificates, Secret mounts, actual ACLs, tenant mapping and operator-only dashboard exposure; back up existing storage/access metadata. Ledger remains disabled. |
| M1C entry | **NOT SATISFIED / NOT AUTHORIZED** | ROADMAP P0 snapshot, versioning, deterministic manifest/publication/rollback and replay/crash equivalence design remains future work. |

The two hosted workflows are complementary and ran on separate exact revisions; neither is represented as validating the other revision's tests. Provenance and digests: `docs/v2/evidence/m1b-security-2026-12-14/README.md` and `docs/v2/evidence/m1b-run12-acceptance-2026-12-14/README.md`. Do not rerun the nine distributed scenarios solely for this security/doc reconciliation.

### M1C Phase 0 planning — current scope

| Gate | Status | Evidence / next condition |
| --- | --- | --- |
| M1B dependency | **CLOSED / PASS for isolated development** | Distributed revision `786ee892` and security revision `3e6c4224` remain accepted for their separate hosted scopes; ledger remains disabled. |
| Existing aggregation audit | **DOCUMENTED, source-reviewed** | `M1C_ARCHITECTURE_CONTRACT.md` traces schema, insert-triggered rollups, live M1B canonical view, processor writes and Grafana dependencies. No new runtime claim. |
| Snapshot, reducer, manifest, publication and rollback | **SPECIFIED, NOT IMPLEMENTED** | Proposed contracts and dependency-ordered gates in the three `M1C_*.md` records. Pinned ClickHouse publication behavior and all failure cases require execution before authoritative activation. |
| Independent oracle and tenant negatives | **SPECIFIED, NOT EXECUTED** | Exact synthetic outcomes and negative cases in `M1C_VALIDATION_MATRIX.md`; C1 is the first implementation gate after design review. |
| M1C production acceptance | **NOT ESTABLISHED** | No code, SQL migration, immutable snapshot, current read path or M1C workload has run. Existing legacy dashboards stay unchanged. |
