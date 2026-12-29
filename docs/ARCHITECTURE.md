# Architecture

## Overview

ReplayLens ingests telemetry and uses Kafka retention and consumer-group offsets to support an at-least-once processing design. ClickHouse persistence and Kafka offset commits are separate operations. The December 29 Codespace run exercised this path with a real offset reset, live Grafana queries and a processor crash.

```mermaid
flowchart LR
    Client -->|authenticated HTTP| Ingestor[Go ingestor]
    Ingestor -->|acknowledged produce| Raw[(Kafka raw)]
    Raw --> Processor[Rust processor]
    Processor -->|persist batch| ClickHouse[(ClickHouse)]
    Processor -->|commit offsets after disposition| Raw
    Processor --> DLQ[Kafka DLQ]
    Processor --> Alerts[Kafka alerts]
    Ingestor --> Prometheus
    Processor --> Prometheus
    Prometheus --> Grafana
    ClickHouse --> Grafana
```

Kafka produce acknowledgements and processor offset commits are used as durability boundaries. A request in flight during an ingestor crash may not have reached Kafka; clients should retry when they did not receive a success response.

The default deployment uses fixed batching and leaves the V2 attempt ledger
disabled. Compose is a single-broker development environment; the protected
SASL_SSL fixture is a separate validation environment. The Codespace fixture
used file-backed SASL principals on a private network, broker ACLs, and two
Grafana organizations with distinct ClickHouse readers. [Evidence and revision](PORTFOLIO_EVIDENCE.md)

## Design Principles

1. **Kafka retains uncommitted work.** The processor stops consuming after a failed flush and retries the same batch before reading more records.
2. **Expose operational signals.** Circuit state, write failures, detector evictions, and DLQ counts are exported; consumer lag is available from Kafka tooling/exporter.
3. **Authenticate tenant identity at ingestion.** API-key hashes resolve the tenant; a per-process rate limiter is applied to ingestion routes. Tenant-scoped database readers require explicit restrictive policy provisioning; the shared Grafana reader is an operator surface.
4. **Measure, don't claim.** Run the provided scripts and retain environment details before publishing benchmark results.

## Component Deep Dive

### Go Ingestor (`ingestor/`)

**Purpose:** Receive HTTP metric payloads, validate them, and publish to Kafka.

**Key decisions:**

- **`ProduceSync` with `acks=all`.** The ingestor returns `202 Accepted` only after every in-sync replica acknowledges the record. Kafka unavailable → `503 Service Unavailable` with `Retry-After`.
- **API-key authentication.** Keys are stored as SHA-256 hashes loaded from a mounted Kubernetes Secret. The server loads the hash inventory. The caller keeps the bearer credential.
- **Two per-tenant limits.** A requests-per-second bucket is checked before the body is read, and a metrics-per-second quota is charged per batch item after parsing, so batching cannot multiply a tenant's throughput. Each tenant has its own bucket with its own lock, and every refusal carries `Retry-After` computed from the bucket.
- **Bounded input.** `MaxBodyBytes` refuses oversized requests with 413, whether they declare a `Content-Length` or stream chunked; `ReadHeaderTimeout` guards against slowloris.
- **Per-item batch results.** Partial batches return 207 with every non-accepted item listed by request index and a `retryable` flag, so clients resend exactly the Kafka failures and not the invalid items.
- **Key rotation without restarts.** The key file is polled by content hash (Kubernetes swaps a symlink, which defeats mtime and inotify) and reloaded on SIGHUP. A missing, empty or malformed file keeps the current keys.
- **Shutdown ordering.** Readiness fails → sleep past probe period → `srv.Shutdown()` drains in-flight HTTP requests → Kafka producer flushes. This ordering ensures no record is produced after the flush.

**Files:**

| File | Purpose |
|------|---------|
| `cmd/server/main.go` | Wiring, middleware registration, shutdown |
| `internal/handler/ingest.go` | Single and batch ingestion; 202/207/400/429/503 contract; `Publisher` and `Quota` interfaces |
| `internal/handler/health.go` | Liveness + readiness with drain support |
| `internal/producer/kafka.go` | Synchronous produce with error classification |
| `internal/middleware/auth.go` | SHA-256 API-key auth with fail-safe hot reload |
| `internal/middleware/tenant.go` | Per-tenant token buckets (requests and metrics) |
| `internal/middleware/limits.go` | Request body limit |
| `internal/validator/metric.go` | Name, tag, host, timestamp validation |

### Rust Processor (`processor/`)

**Purpose:** Consume from Kafka, apply anomaly detection, write to ClickHouse, publish alerts.

**Key decisions:**

- **Per-partition batching with commit-after-write.** Rows accumulate in a per-partition `PartitionBatch`. On flush, all rows are written to ClickHouse *and the write must succeed* before any offset is committed. If the write fails, offsets stay put and Kafka replays the messages.
- **A failed flush pauses consumption.** The consumer retains its in-memory batch and retries on its flush timer. Kafka lag grows while ClickHouse is unavailable.
- **Retry with jittered exponential backoff.** Three replicas all failing on the same ClickHouse outage use jitter to avoid synchronized retry storms.
- **Errors classified by ClickHouse exception code.** Only row-level data rejections (parse, type and range codes) are treated as permanent, which isolates the row and routes it to the DLQ. Overload (`TOO_MANY_PARTS`, memory limit), schema problems, auth failures and timeouts all retry with offsets uncommitted. The list is an allowlist: an unknown code retries, because a wrong retry costs latency while a wrong DLQ costs data.
- **Every request has a deadline.** Inserts and readiness checks are bounded (`PROCESSOR_CLICKHOUSE_TIMEOUT_MS`), so a half-open connection becomes a retryable error instead of a frozen consumer.
- **Rebalance-safe commits.** A consumer context records revoked partitions. Before each flush the loop releases buffered records for partitions it no longer owns, and it only commits partitions in its current assignment. The consumer fences buffered work locally and uses the broker's consumer-group generation for commits.
- **End-to-end freshness.** `pipeline_end_to_end_lag_seconds` measures each record from Kafka CreateTime to its offset commit. `processor_last_commit_timestamp_seconds` covers the case where commits stop and the histogram goes silent.
- **LRU-bounded detector state.** Detector baselines are keyed by `tenant|name|host` in an LRU cache. Evictions are exported as `processor_detector_evictions_total`.
- **DLQ with error context.** Unparseable payloads go to `metrics.dlq` with headers carrying the reason, source partition, source offset, and timestamp. The `dlq_events` table is currently schema-only.

**Files:**

| File | Purpose |
|------|---------|
| `src/main.rs` | Bootstrap, signal handling, HTTP metrics server |
| `src/consumer.rs` | Consumer loop with per-partition batching |
| `src/storage/clickhouse.rs` | Writer with circuit breaker and retry |
| `src/dlq.rs` | Dead-letter producer |
| `src/detector/ewma.rs` | EWMA with flat-baseline fallback |
| `src/detector/zscore.rs` | Rolling Z-score: score-before-insert, Welford sliding window, flat-baseline fallback |
| `src/detector/registry.rs` | LRU-bounded detector state |
| `src/model.rs` | MetricRow, AlertRow, data types |
| `src/config.rs` | Env-var configuration |
| `src/metrics.rs` | Prometheus metric definitions |
| `src/producer.rs` | Alert fan-out producer |

### ClickHouse Schema (`infra/clickhouse/schema.sql`)

- **`ReplacingMergeTree`** on `metrics` with `ORDER BY (tenant_id, name, host, ts, kafka_partition, kafka_offset)`. `FINAL` collapses repeated physical writes with the same sort key; it does not collapse a client resend at a new Kafka coordinate.
- **`AggregatingMergeTree`** rollups at hourly and daily granularity. Materialized views process each inserted block, so a replay can contribute twice; treat rollups as at-least-once aggregates until a deduplicated rollup path is implemented.
- **Dashboard queries** compute logical source-coordinate totals directly from
  `metrics FINAL`, including the cardinality cost estimate. The existing
  `metrics_hourly`, `metrics_daily`, and `cardinality_hourly` materialized
  views are not repaired by this change: previously accumulated duplicates
  require a separately planned rebuild from trustworthy source data. Raw data
  expires after 90 days, so older aggregates cannot necessarily be rebuilt.
  `FINAL` adds query cost and does not deduplicate client retries at new Kafka
  coordinates or distinguish topic generations.
- **Tiered retention:** raw 90 days, rollups 13 months.
- **`by_host` projection** for incident-investigation queries.
- **Cardinality tracking MV** for per-tenant host and tag-combination attribution; no budget enforcement is wired.

### Kafka Topics

| Topic | Partitions | Purpose |
|-------|-----------|---------|
| `metrics.raw` | 6 | Ingestor → Processor |
| `alerts.fired` | 3 | Anomaly alerts |
| `metrics.dlq` | 3 | Dead-letter queue (7-day retention) |

**Important:** In the single-node dev stack, RF=1. In production, set `REPLICATION_FACTOR=3` and `MIN_IN_SYNC_REPLICAS=2` via the environment variables in `infra/kafka/topics.sh`.

## Data Flow: What Happens to a Metric

1. Client POSTs to `/ingest/batch` with `Authorization: Bearer <key>`.
2. `auth.go` hashes the key, looks up the tenant, sets `tenant_id` in context.
3. `tenant.go` checks the per-tenant rate limit. 429 if exceeded.
4. `validator/metric.go` validates name, host, timestamp, tag lengths. 400 if invalid.
5. `producer/kafka.go` calls `ProduceSync(acks=all)`. Error → 503 + Retry-After.
6. Record lands in `metrics.raw`, key = `tenant|host`, headers include `tenant_id` and `schema_version`.
7. Processor's `ConsumerLoop` receives the record, deserialises it. Failure → DLQ.
8. `DetectorRegistry` evaluates EWMA and Z-score detectors. Anomaly → alert published to `alerts.fired`.
9. Row added to the partition's `PartitionBatch`.
10. On batch full or timer tick, all rows are written to ClickHouse in one insert.
11. Write succeeds → offsets committed (sync). Write fails → offsets NOT committed, messages replayed.
12. `ReplacingMergeTree` can collapse repeated writes of the same sort key during merges or at query time with `FINAL`. Materialized rollups may already have counted both inserts.

## Replay and recovery boundary

Kafka and ClickHouse do not share a transaction. A write may succeed while its
acknowledgement or the later offset commit is lost, so a retry can create a
physical duplicate. The default raw table handles repeated source coordinates
at query/merge time, but not a client resend at a different coordinate. The
V2 ledger records append-only attempts and provides a tenant-scoped canonical
view that excludes conflicting identities; it is disabled by default and its
broader C2/C3/C4 acceptance is pending. [Ledger contract](v2/M1B_LEDGER.md)

On shutdown the processor attempts to drain and commit accounted records;
failed or uncommitted records remain eligible for replay. The Codespace test
reset the group from next offset 11 to 0 and observed 22 physical rows after
Rust replayed the original 11 broker records. The selected Grafana queries
kept tenant A at count 10 and sum 55. A new event raised the count and sum to
11 and 66. Detector state remains in process and can change after a restart
or rebalance.

The crash phase reset the group to 11 at broker end 12. ClickHouse persisted
the record and the Rust failpoint fired before the offset commit. The commit
held at 11 and advanced to 12 after restart. ClickHouse stayed available
during this test. An earlier, separate M2A-1 fixture exercised a database
stop and restart at its own source revision. [Codespace acceptance](v2/evidence/replaylens-final-2026-12-29/README.md) · [Earlier outage evidence](v2/M2A1_RESOURCE_ACCOUNTING_VALIDATION.md)

## Security and observability boundary

The bearer key selects the ingestion tenant; a client-provided tenant field
is not authorization. Compose deliberately uses development credentials and
plaintext Kafka. Protected Kafka deployments require separate file-backed
principals, TLS and broker ACLs. The processor connects to ClickHouse over private HTTP. The local shared Grafana user can read across
tenants; [tenant-reader provisioning](../infra/clickhouse/provision_tenant_reader.py)
creates restrictive database policies for supported tables, while ledger and DLQ reads remain operator
surfaces. In the Codespace, both viewers received HTTP 403 for cross-organization
datasource requests. Their database readers returned zero foreign rows and
received explicit ledger access denials. Those policies were fixture-specific.

Prometheus scrapes service and broker metrics; Grafana visualizes them. Request
latency measures the HTTP request, whereas disposition freshness measures a
different population from Kafka timestamp to successful offset commit. The
five-second objective is a proposed target, not a measured guarantee.

## Trade-offs

| Decision | Cost | Benefit |
|----------|------|---------|
| Commit after write, not after send | Higher commit rate, slightly lower throughput | Uncommitted data is replayable after a crash |
| Circuit breaker pauses consumer | Lag can grow during outages | Uncommitted work stays eligible for replay within Kafka retention |
| `ProduceSync` instead of async | One broker round-trip per batch | 202 means "in Kafka" |
| LRU detector cache | Evicted series lose their baseline | Bounded memory |
| Per-process rate limiter | N replicas = N × the configured limit | No shared-state dependency on the hot path |
| Error-code allowlist for "permanent" | An unrecognised data error retries until an operator looks | Overload and misconfiguration never route good rows to the DLQ |
| Alerts published before the offset commit | A crash can re-publish an alert | Detection is not delayed by the ClickHouse write; `alert.id` is stable for dedup |
| `ReplacingMergeTree` dedup | Queries need `FINAL` or aggregation | No transaction coordinator |

## Known Limitations

- **Development transport and credentials.** Compose uses PLAINTEXT Kafka and development ClickHouse users. The chart supports Kafka SASL_SSL settings, but the broker, ACLs, CA and secrets must be provisioned and verified separately. ClickHouse HTTP stays inside a private network boundary.
- **No seasonality model.** A predictable weekday morning ramp scores as an anomaly.
- **Detector state is in-process.** Lost on restart or rebalance; baselines warm up again.
- **Per-process rate limiter.** Not distributed. N replicas = N × the limit.
- **Tenant access is deployment-specific.** Restrictive tenant-reader provisioning is available and tested in an isolated fixture; the default shared Grafana reader is cross-tenant.
- **Performance evidence is bounded.** Historical laptop benchmark files exist, but do not establish current-candidate or production capacity. A matched fixed/adaptive comparison remains unrun.
- **Alert fan-out is at-least-once.** Consumers of `alerts.fired` should deduplicate on the `alert.id` header.
- **Default raw-table retries are not logically idempotent.** A client resend after a lost 202 can create a new Kafka coordinate, which the default raw table does not collapse.
- **Rollup replay sensitivity.** The materialized views can count duplicate source replays even when raw table reads use `FINAL`.
- **No exactly-once claim.** ClickHouse cannot participate in the Kafka offset transaction; physical attempts, logical identity and replay-sensitive views must be distinguished.
