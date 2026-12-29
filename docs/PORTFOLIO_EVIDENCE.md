# Portfolio evidence

## Final Codespace acceptance

**13/13 PASS** at application commit [`390cd5d`](https://github.com/KevinKattakayam/datadog/commit/390cd5de4295eb7f0a36d3c662076f44dfc7d673)
with the [checksum-identified harness overlay](v2/evidence/replaylens-final-2026-12-29/executed-source.sha256).
Independent review verified 91 raw file hashes and checked the HTTP responses,
Kafka payloads and offsets, ClickHouse row multiplicities, Grafana data frames,
Prometheus samples, tenant denials and cleanup. [Redacted evidence](v2/evidence/replaylens-final-2026-12-29/README.md)

| Scenario | Result | Observation |
| --- | --- | --- |
| Authenticated pipeline and real Kafka replay | PASS | 12 acknowledged identities matched the final broker snapshot. A reset from next offset 11 to 0 caused Rust to replay the original 11 broker records. Tenant A remained at count 10 and sum 55. |
| New event, live queries and tenant isolation | PASS | Tenant A moved to count 11 and sum 66. The Grafana control tenant remained stable. Prometheus observed the expected scrape status and counters. Cross-tenant query checks passed. |
| Processor crash and task cleanup | PASS | A post-write, pre-commit crash held the frontier at 11. Restart recovered to 12 with the same logical result. The fixture resources were removed. |
| Temporary ClickHouse outage | NOT RUN | The processor was interrupted while ClickHouse remained available. |
| Final acceptance workflow | NOT RUN | The byte-matched workflow parsed in the Codespace. The acceptance runner executed directly there. |

## Earlier hosted checks

These results apply to the earlier executable revision
[`c94da731dc5b67ebb36460e3d7e65de7b9c51ae4`](https://github.com/KevinKattakayam/datadog/commit/c94da731dc5b67ebb36460e3d7e65de7b9c51ae4).
Packaging, full regression and protected TLS results below retain their own scope.

| Check | Result and scope |
| --- | --- |
| [Compatibility and packaging](https://github.com/KevinKattakayam/datadog/actions/runs/52326461974) | On attempt 2: 429 Python tests passed, zero failed or skipped; Go ingestor, SDK and reducer suites passed; Rust reported 79 passed, zero failed and two ignored. Packaging, historical benchmark integrity, C5 and S0/S1 passed. The C2 rehearsal job was skipped. |
| [Security](https://github.com/KevinKattakayam/datadog/actions/runs/52326461878) | Passed, including 46 lightweight tests, a SASL_SSL and Kafka ACL fixture, ClickHouse tenant-reader positive/negative checks, cleanup, and secure/negative Helm renders. This test count overlaps other suites and is not added to them. |

These security fixtures are not a current container OS or dependency
vulnerability scan. Scan freshness and production exploitability remain
unverified for this candidate.

The compatibility workflow's **first attempt failed** one existing C1
cleanup-tamper test after 429 tests ran; its observed monitor identity and
command mismatch was not conclusively diagnosed. The failed-job retry passed.
The first-attempt gate artifact is `18063492319`; the successful retry gate
artifact is `18063713525`; the security artifact is `18063038794`. Artifacts
may expire according to their workflow retention policy. The workflow logs and
historical failure classifications must not be rewritten as first-attempt
passes.

## What the fixtures exercised

The C5 fixture uses an authenticated isolated broker and a disposable
ClickHouse environment with the experimental ledger enabled for that fixture.
Its retained assertion record reports 5, 6 and 7 broker sources at the
baseline, replay and later-conflict boundaries, with 5, 7 and 8 physical
attempt rows, respectively. It records a durable-but-uncommitted crash window,
replay, one later logical conflict, snapshot/reducer checks, publication and
rollback. This is small controlled recovery evidence, not a production
reliability rate or an exactly-once guarantee.

The S0 and S1 fixtures reconciled 96 and 1,024 source identities respectively,
with matching committed frontiers in their isolated workloads. C5, S0 and S1
each recorded zero fixture, host-cleanup and Docker-cleanup exit codes. These
are fixture populations, not throughput claims or proof of the full C2
campaign. The source artifacts contain the raw assertions and snapshots.

## Deployment and demonstration limits

The Codespace exercised a task-scoped Compose stack with Go, Kafka, Rust,
ClickHouse, Prometheus and Grafana. The [local demo](../README.md#run-locally)
uses the repository's general development Compose configuration. Helm renders
were checked in separate hosted validation. Live Kubernetes deployment
remains unverified.

Fixed batching and a disabled V2 ledger remain defaults. A successful HTTP
response establishes Kafka acknowledgement, not an independently reconciled
ClickHouse result. The shared Grafana datasource is an operator-wide reader;
tenant-facing database access requires separately provisioned and verified
policies. The default raw table, V2 canonical view and replay-sensitive
materialized rollups have different semantics.

## Historical and deferred work

The C2 rehearsal at [run 52270409540](https://github.com/KevinKattakayam/datadog/actions/runs/52270409540)
failed on first-offer schedule lateness; it is not accepted. Earlier failed
runs and the [historical laptop benchmarks](../bench/results/) remain
historical evidence, not measurements of this candidate. In particular,
[run 50525832832](https://github.com/KevinKattakayam/datadog/actions/runs/50525832832)
and its cleanup retain their failed classification.

The full C2 rehearsal, its registered C3/C4 scenarios, the matched adaptive
comparison and the live diagnostic remain unverified. An earlier M2A-1
pilot did stop and restart ClickHouse at a separate revision, and a historical
chaos log records a 10-second pause and recovery using aggregate checks.
Neither result supplies a database-outage run for the Codespace fixture.
[M2A-1 outage pilot](v2/M2A1_RESOURCE_ACCOUNTING_VALIDATION.md) · [Historical chaos log](../bench/results/chaos-default.txt)

Formal M2A-2 acceptance and reduced-scope V2 release readiness remain open.
These fixture populations support the documented correctness checks. Throughput
and latency comparisons require separate measurements.
