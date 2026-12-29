# ReplayLens Codespace acceptance — December 29, 2026

**13/13 PASS** on application commit [`390cd5de4295eb7f0a36d3c662076f44dfc7d673`](https://github.com/KevinKattakayam/datadog/commit/390cd5de4295eb7f0a36d3c662076f44dfc7d673). The harness ran as a source overlay without a separate commit. Its exact runner SHA-256 is `3103c265a9248070117079bd8bcd2788578b0dc23dd2eeb792aa7a8b6bf79f26`. The workflow, helpers, source tests, dashboard definitions and schema are bound by the [15-entry source manifest](executed-source.sha256). The [redacted review](review.json) records the workflow hash, Go binary hashes, processor image ID and original 91-file evidence manifest digest.

| Boundary | Broker records | Physical ClickHouse rows | Tenant A count / sum | Committed next offset |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 11 | 11 | 10 / 55 | 11 |
| After Kafka reset to 0 and Rust replay | 11 | 22 | 10 / 55 | 11 |
| After new authenticated ingestion | 12 | 23 | 11 / 66 | 12 |
| After reset to 11 and processor crash | 12 | 24 | 11 / 66¹ | 11 |
| After processor restart | 12 | 25 | 11 / 66 | 12 |

¹ Recomputed independently from the retained durable rows at the crash boundary. A live SQL result confirms the value after recovery.

Independent review decoded the retained Kafka payloads and headers, joined HTTP event IDs and authenticated tenants, compared the full normalized ClickHouse row multisets, and verified independent Kafka OffsetFetch observations. It decoded the live Grafana frames and checked ten panels plus summary, hourly and daily queries for each tenant at each of the first three boundaries. It also verified scrape health, committed counters, tenant denials and ownership cleanup. [Redacted gate-by-gate results](review.json)

The single-partition fixture used Kafka 7.6.0, ClickHouse 24.3.18.7, Grafana 10.4.0 with ClickHouse plugin 4.3.0, and Prometheus 2.51.0 in a private network namespace. The fixture kept the V2 ledger disabled and used hard container memory, CPU and PID limits. The retained records show 26 Python cases and the Go observer test passed. A separate Go/Rust build stage produced the inputs used by the runner. The [manual workflow](../../../../.github/workflows/replaylens-final-e2e.yml) received a successful YAML parse and is **NOT RUN**. Acceptance used the runner directly in the Codespace. The original raw exports remain in the private archive. This directory publishes an allowlisted projection and source digests.

## Fault scope and prior attempts

The final fault targeted Rust after the ClickHouse write and before commit. The failpoint log and fatal exit 139 attest to the crash, with Docker recording no OOM. Independent storage and broker observations show the extra row at offset 11 and the commit held at 11 before restart. **Temporary ClickHouse outage recovery is NOT RUN for this fixture.** The earlier M2A-1 outage pilot and historical chaos log retain their separate scope. [M2A-1 outage evidence](../../M2A1_RESOURCE_ACCOUNTING_VALIDATION.md) · [Historical chaos log](../../../../bench/results/chaos-default.txt)

Attempts 1–5 remain failed records. The observed barriers were Grafana plugin download, an image-declared anonymous volume rejected by ownership checks, an ingestor startup reset, a container bridge timeout, and a crash checker that expected exit 134 when the process returned 139. Attempt 6 required the failpoint log, a fatal non-OOM exit, exact durable row multiplicities and stopped and recovered offsets. It reran the entire fixture and passed. Cleanup verified removal of six containers, five volumes and one network, plus the task-only daemon, data directory, network namespace and staging image tag. GitHub subsequently confirmed the ReplayLens Codespace had stopped.
