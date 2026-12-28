# ReplayLens V2 validation evidence

**Release status: blocked.** Local regressions and builds ran on 2026-12-28. The distributed and security acceptance evidence for this candidate is incomplete.

## Candidate and architecture

- Checkout branch is `validation/m2a2-core-harness-prep`. Local HEAD, the origin-tracking ref and the authenticated GitHub branch lookup matched the expected base `eb8b86ea6599e87f72a4aa012f5d9a7e41cf1019` before publication. [Candidate file hashes](candidate-sha256.txt)
- Go ingests authenticated scalar requests and the uncompressed OTLP/HTTP JSON gauge subset, validates inputs and attributes, and waits for Kafka acknowledgement. The Rust processor consumes broker deliveries, awaits ClickHouse writes or Kafka DLQ dispositions, and then commits covering offsets. The V2 attempt ledger preserves physical retry rows. Authoritative logical results use tenant-scoped canonical membership, exclude conflicts and support independent snapshot and reducer reconciliation. [Wire and identity contract](../../EVENT_CONTRACT.md)
- Fixed batching and the V2 ledger disabled are the defaults. Adaptive mode changes the application batch target and native Kafka fetch targets and requests pause/resume in response to pressure or failed flushes. Native queues and sampled RSS have different measurement and enforcement boundaries. The private ClickHouse writer transport uses HTTP on a restricted network boundary. The Helm chart renders workloads and file-backed credentials. [Deployment and operational scope](../../../../README.md)

## Local results

Counts are per invocation. The focused Go and Python reruns overlap their initial suites. Go top-level and subtest counts appear separately. Python counts record unittest error and skip dispositions separately. No completed invocation below was interrupted.

| Invocation | Outcome |
| --- | --- |
| Initial ingestor Go suite | 68 top-level passed, one errored at a loopback listen, zero skipped, 14 subtests passed. Exit 1. |
| Final changed Go handler and middleware packages | 40 top-level and 12 subtests passed, zero failed or skipped. Exit 0. |
| Initial Go SDK suite | Zero passed, one failed on a denied loopback listener, zero skipped. The panic prevented the remaining 21 top-level tests from starting in that invocation. Exit 1. |
| Focused Go SDK | Two passed, zero failed or skipped. Exit 0. |
| Full ingestor Go suite with loopback | 72 top-level and 23 subtests passed, zero failed or skipped. Exit 0. |
| Full Go SDK suite with loopback | 22 top-level and nine subtests passed, zero failed or skipped. Exit 0. |
| Go reducer unit suite | Four passed, zero failed or skipped. Exit 0. |
| Go binaries | Ingestor, kafkaready, topicid, groupoffset, rawobserver and reducer built with Go 1.25.0 and locked offline dependencies. A second build on the same host and cache matched all six hashes. [Binary digests](go-binaries.sha256) |
| Initial Python compatibility suite from the hosted workflow module list | 358 passed, zero assertion failures, nine errors from sandbox-denied loopback sockets, six skipped. Exit 1, 373 executed cases reported. |
| Python loopback lifecycle and proxy rerun | 22 passed, zero failed or skipped. Exit 0. |
| Affected Python C4, fixture, registration, comparison-plan and workflow rerun | 36 passed, zero failed or skipped. Exit 0. |
| Additional Python host suite with compiled reducer | 66 passed, zero failed or skipped. Exit 0. Covers snapshot publication, tenant read authorization, reducer differential results, resource admission and prior compatibility harness logic. An initial invocation passed 58 and reported one setup error because the binary path was absent. Setting the existing `M1C_REDUCER_BIN` prerequisite resolved the setup error. |
| C3 evidence evaluator rerun | Four passed, zero failed or skipped. Exit 0. |
| Rust adaptive controller compiled directly | Three passed, zero failed or ignored. Exit 0. This compiled only `processor/src/adaptive.rs`. |
| Focused Rust processor crate | Zero tests ran. First invocation exited 101 when the checkout filesystem refused to execute the build script. A copied warm target under executable `/tmp` reached native build configuration and exited 101 because the system lacks the SASL development package. |
| Full Rust processor crate and local image build | Admission denied, exit 2. Full Rust required more headroom with the 2 GiB reserve. The stack/image admission also found Docker unavailable. Zero workloads started. |
| Deployment and observability configuration | Helm lint and rule-file parity, default/adaptive/protected Helm renders, expected insecure-ledger render rejection, Compose config, Grafana JSON and new-panel metric declaration checks, workflow YAML, embedded workflow Bash, shell and Python syntax, Go formatting and Git whitespace checks passed. Local Prometheus rule execution was blocked because `promtool` is absent. |
| Historical benchmark integrity | 25 of 25 tracked historical paths matched the original byte counts and SHA-256 hashes. [File-by-file verification](historical-benchmarks.json) |

The authentication review found that startup fingerprinting and reload could read beyond the inventory limit. Startup now parses and fingerprints one bounded read, and reload preserves the active tenant mapping when a replacement exceeds the cap. Malformed inventories fail closed even with development fallback enabled. The handler checks cover conflicting key assignments, missing or invalid auth, tenant attribution, request concurrency, rejected oversized HTTP bodies including chunked input, unsupported OTLP formats, numeric validation and diagnostic redaction. They use a fake Kafka publisher and check that rejected OTLP requests never reach it. The reducer suite uses a real compiled binary on controlled synthetic snapshots.

The C4 verifier previously allowed ledger attempt timestamps up to two seconds before restart to qualify as recovered writes. The corrected gate truncates to the ledger's millisecond precision and requires corresponding post-restart attempts. The C4 evaluator reports stopped duration, readiness and verified drain separately. The C3 evaluator counts successful retries with the same ledger request identity. These verifier tests use synthetic evidence.

## Runtime and release gates

| Gate | Current candidate assessment |
| --- | --- |
| Source implementation | Reduced-scope paths present. The branch's hosted workflow now captures per-suite output and image IDs, verifies historical hashes and binds the C2 dispatch to an expected SHA. |
| Executable regression | Partial. Local Go suites, Go binary builds and host regressions executed. The processor build and full Rust suite require an admitted runner with the native build prerequisites. |
| Distributed correctness and lifecycle | Pending hosted C5, S0/S1, C2a/C2b and exact artifact reconciliation. No new data-loss, deduplication, restart, rollback or deployment result. |
| Adaptive and performance | Three standalone controller cases passed. Integrated bounds, pause/resume, fault behavior, batch-size distributions and matched throughput/latency remain unmeasured. |
| Security | Local middleware and host regressions are available. The candidate still needs Kafka ACL, actual TLS, persistent access and cross-tenant runtime checks, and a revision-specific dependency/image scan. |
| OTLP | Handler-level validation only. Full timestamp precision is used in observation identity. Stored scalar timestamps have second precision. Kafka publication, durable retry and tenant attribution at storage remain unverified for this route. |
| Observability | Configuration checks only. Live metric semantics, alert execution, dashboard values, observation coverage and actual five-second attainment are pending. |
| Deployment readiness | Go binary builds and static Compose/Helm validation. Images, live persistence, graceful drain, migration and rollback remain unverified. Kubernetes validation was limited to lint and renders. |
| Reduced-scope release | Blocked by essential runtime and security gates. |
| Original formal M2A-2 | Pending. The formal campaign and additional C1 repetitions remain deferred. |

**Historical failure retained:** hosted run **50525832832 remains FAIL**, including task cleanup **FAIL**. It reached source acknowledgements in its first C2a condition and failed broker-backed snapshot capture. The other four tasks did not run. Prior accepted milestones and historical results apply to their own recorded revisions. [Historical C2 artifact review](../../M2A2_CORE_EXPERIMENT_PREPARATION.md) · [Run 50525832832](https://github.com/KevinKattakayam/datadog/actions/runs/50525832832)

This report records the local validation checkpoint. The authenticated GitHub API lookup succeeded in the approved execution context after the ordinary sandbox DNS failure and earlier approval-review timeouts. C2 requires the exact successful hosted candidate. See the consolidated fault and comparison requests for the additional bounds and execution dependencies. [Registration requests](REGISTRATIONS.md)
