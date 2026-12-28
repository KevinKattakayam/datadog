# Portfolio evidence

The executable source evaluated here is commit
[`c94da731dc5b67ebb36460e3d7e65de7b9c51ae4`](https://github.com/KevinKattakayam/datadog/commit/c94da731dc5b67ebb36460e3d7e65de7b9c51ae4).
The original portfolio candidate changed documentation only. Subsequent
publication changes format source files, update Go and Rust dependencies, and
update packages in the ingestor runtime image;
the results below apply to the earlier executable revision,
not to a new distributed run of those changes. These are isolated hosted
development results, not production certification.

## Hosted checks at the executable revision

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

The repository has Compose configuration and Helm templates. Hosted packaging
validated configuration and built images; the security workflow rendered
Helm and tested protected Kafka and ClickHouse tenant-reader fixtures. It did
not establish a live Kubernetes deployment. This portfolio pass did not start
the complete Compose stack or capture screenshots: local resource admission
was previously denied, and the host still had more than 1 GiB of occupied
swap when inspected. The [README](../README.md#quick-start) provides a manual
authenticated Compose recipe for a separately admitted host; it is not
presented as an executed result here.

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

The full C2 rehearsal, C3/C4 fault scenarios, matched adaptive comparison,
live diagnostic, current Compose lifecycle and live Kubernetes deployment
remain unverified. Original formal M2A-2 acceptance and reduced-scope V2
release readiness remain open. No throughput, p99, loss or improvement claim
is derived from the small fixture populations above.
