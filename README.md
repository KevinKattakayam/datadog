# Observability Pipeline / ReplayLens

A metrics pipeline that accepts HTTP telemetry, streams it through Kafka, and
processes it in Rust for ClickHouse storage and anomaly detection. It explores
the boundary between a broker acknowledgement, a durable write and an offset
commit, with explicit failure and replay tests.

The core uses Go, Kafka, Rust, ClickHouse, Prometheus and Grafana. It includes
API-key tenant attribution, bounded batching, a Kafka dead-letter topic,
operational metrics, a development Compose stack and Helm templates. The
experimental V2 attempt ledger is **disabled by default**; fixed batching is
the default. Neither the full V2 release nor the formal M2A-2 campaign is
accepted. See [validation evidence and limits](docs/PORTFOLIO_EVIDENCE.md).

```mermaid
flowchart LR
    Client[HTTP client] -->|API key + metric| API[Go ingestor]
    API -->|broker acknowledgement| Kafka[(Kafka raw topic)]
    Kafka --> Processor[Rust processor]
    Processor -->|write before offset commit| CH[(ClickHouse)]
    Processor -->|invalid records| DLQ[Kafka DLQ]
    Processor -->|advisory alerts| Alerts[Kafka alerts]
    API --> Prom[Prometheus]
    Processor --> Prom
    Prom --> Grafana[Grafana]
```

HTTP success means Kafka acknowledged the request; it does not mean the row
is already in ClickHouse. The processor writes before committing offsets, so a
crash can replay broker records. The default raw table can collapse repeated
writes of the same Kafka coordinate with `FINAL`; a client retry that creates a
new coordinate is not deduplicated by that table. Rollups can count replays
more than once. The optional ledger has a different, tenant-scoped logical
identity contract and remains experimental. [Architecture](docs/ARCHITECTURE.md)

## Quick start

This example enables API-key authentication in the local Compose stack. It
requires Docker Compose v2, Python 3, `curl`, and a Linux host admitted by the
repository's resource guard. Images build Go and Rust inside Docker. The
single-broker stack uses PLAINTEXT Kafka and development database credentials;
it is for local development only. The current portfolio validation did **not**
start this Compose stack; see [evidence](docs/PORTFOLIO_EVIDENCE.md).

```bash
git clone --branch portfolio/replaylens-release-candidate https://github.com/KevinKattakayam/datadog.git
cd datadog
python3 scripts/resource_preflight.py stack
```

**Continue only if admission exits 0.** Exit 2 denies startup; do not bypass
the guard. For a remote Docker daemon, assess the daemon host separately.

```bash
# The directory must be traversable by the non-root ingestor container.
DEMO_DIR=$(mktemp -d)
chmod 711 "$DEMO_DIR"
export DEMO_KEYS_FILE="$DEMO_DIR/api-keys"
export DEMO_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export DEMO_METRIC="portfolio.demo.$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
printf '%s' "$DEMO_TOKEN" | sha256sum | awk '{print $1 ":tenant-a"}' > "$DEMO_KEYS_FILE"
chmod 444 "$DEMO_KEYS_FILE"  # contains a key hash, not the bearer token
cat > "$DEMO_DIR/auth.override.yml" <<'YAML'
services:
  ingestor:
    environment:
      AUTH_ALLOW_INSECURE_DEV: "false"
      API_KEYS_PATH: /run/secrets/demo-api-keys
    volumes:
      - ${DEMO_KEYS_FILE:?}:/run/secrets/demo-api-keys:ro
YAML
docker compose -f docker-compose.yml -f "$DEMO_DIR/auth.override.yml" up -d --build --wait
```

Once the processor is ready, send a metric with a current timestamp:

```bash
curl --fail-with-body -X POST http://localhost:8080/ingest \
  -H "Authorization: Bearer $DEMO_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"$DEMO_METRIC\",\"value\":42.5,\"unit\":\"ms\",\"timestamp\":$(date +%s),\"host\":\"portfolio-demo\"}"
```

Check that an unauthenticated request is refused, and then query the durable
raw table after the processor flushes:

```bash
curl -i -X POST http://localhost:8080/ingest -H 'Content-Type: application/json' -d '{}'
docker compose -f docker-compose.yml -f "$DEMO_DIR/auth.override.yml" exec -T clickhouse \
  clickhouse-client --query "SELECT tenant_id, name, value, kafka_partition, kafka_offset FROM observability.metrics FINAL WHERE tenant_id = 'tenant-a' AND name = '$DEMO_METRIC' ORDER BY ts DESC LIMIT 5"
```

Expect `401` for the unauthenticated request and a `tenant-a` row for the
generated metric name after a successful ingestion and flush. This is a manual check, not a substitute for
acknowledged-identity reconciliation. Open [Prometheus](http://localhost:9090)
and [Grafana](http://localhost:3000) (`admin/admin`, development only). On a
reused Kafka volume, Compose starts a new local consumer group at `latest`;
wait for processor readiness **before** sending the example.

Stop the stack without deleting its persistent volumes, then remove the
temporary key inventory:

```bash
docker compose -f docker-compose.yml -f "$DEMO_DIR/auth.override.yml" down
rm -f "$DEMO_DIR/auth.override.yml" "$DEMO_KEYS_FILE"
rmdir "$DEMO_DIR"
unset DEMO_TOKEN DEMO_KEYS_FILE DEMO_METRIC DEMO_DIR
```

The plain `make dev` path instead enables unauthenticated development mode and
assigns requests to tenant `default`. `X-Tenant-ID` is not an authentication
mechanism. See [Development](docs/DEVELOPMENT.md) for configuration details.

## Data path

The ingestor validates and synchronously produces records with `acks=all`; it returns success only after Kafka acknowledges the record. The processor batches by source partition, persists the metric rows, and then synchronously commits the covered offsets. Failed ClickHouse writes leave offsets uncommitted for replay. Malformed records and permanent row-level data rejections can be sent to the DLQ; the latter are identified by ClickHouse exception code. Overload, schema, auth and timeout errors retry, and every insert has a deadline. On rebalance, buffered records for revoked partitions are released to the new owner rather than committed. A failed flush pauses further consumption so the in-memory batch stays bounded while Kafka retains the backlog.

The processor publishes anomaly alerts to Kafka as advisory fan-out, each with an `alert.id` header derived from its source record, so consumers can deduplicate alerts re-published after a crash. ClickHouse is the durability gate for source offsets. A crash after a ClickHouse insert and before the offset commit can replay rows; queries over raw `ReplacingMergeTree` data should use `FINAL` or duplicate-safe aggregation. Rollups are aggregated ClickHouse views.

## HTTP API

Authenticated ingestion routes:

- `POST /ingest` — one metric. Returns `202` after Kafka acknowledges it, `400` if it is invalid, `429` over quota, and `503` when Kafka cannot acknowledge.
- `POST /ingest/batch` — up to 1000 metrics. Returns:
  - `202` when every item is acknowledged;
  - `207` for any partial result;
  - `400` when no item is valid;
  - `429` when the tenant's metrics quota cannot admit the batch;
  - `503` when Kafka acknowledges none.

  Counts partition the request (`accepted + rejected + skipped`). `errors` lists each non-accepted item by request index; resend only items with `"retryable": true`.
- Any ingest route returns `401` without a valid key and `413` for a body over `INGESTOR_MAX_BODY_MIB` (default 5). Every `429` and `503` carries `Retry-After`.

```json
{"status":"partial","accepted":2,"rejected":1,"skipped":1,
 "errors":[{"index":1,"error":"metric name must be dot-separated alphanumeric: bad..name","retryable":false},
           {"index":2,"error":"not acknowledged by kafka: NOT_ENOUGH_REPLICAS","retryable":true}]}
```

Limits are per tenant and per replica: `INGESTOR_RATE_LIMIT_RPS` (requests) and `INGESTOR_TENANT_METRICS_PER_SEC` (metrics, charged per batch item). API keys reload when the mounted file changes, or immediately on `SIGHUP`. A missing, empty or malformed file keeps the current keys.

The Go SDK in `sdk/go` implements this contract: it sends the bearer token, resends only retryable items, honours `Retry-After`, bounds its buffer and reports every outcome through `Stats()`.

Operational routes do not require an ingestion API key:

- `GET /health` — process liveness.
- `GET /ready` — readiness, including Kafka reachability and drain state.
- `GET /metrics` — ingestor Prometheus metrics.
- Processor `GET /health`, `/ready`, and `/metrics` on port `9091` — liveness, ClickHouse/circuit readiness, and processor metrics.

Example:

```bash
curl -X POST http://localhost:8080/ingest \
  -H 'Authorization: Bearer <api-key>' \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"cpu.usage\",\"value\":72.1,\"timestamp\":$(date +%s),\"host\":\"demo-host\"}"
```

## Storage and delivery details

Kafka topics are configured by `infra/kafka/topics.sh`; local Compose uses one broker and replication factor 1. Production topic creation should use replication factor 3 and `min.insync.replicas=2` across independent brokers/AZs. Increasing processor replicas beyond the six partitions of `metrics.raw` does not increase consumer parallelism.

ClickHouse schema is in `infra/clickhouse/schema.sql`:

- `metrics` uses `ReplacingMergeTree` with Kafka coordinates in the ordering key and 90-day raw retention.
- Hourly and daily `AggregatingMergeTree` materialized views store rollups. They process each inserted block, so replays may be counted again; only raw table reads using `FINAL` collapse replayed rows today.
- `alerts` uses Kafka partition and offset in a `ReplacingMergeTree` key so source-record replays collapse under `FINAL`. Existing deployments need the explicit [alerts migration](infra/clickhouse/migrations/001_alerts_replacing.sql); `dlq_events` is a schema for DLQ observability, while original poison payloads are currently preserved in Kafka topic `metrics.dlq` with reason and source-coordinate headers.
- `cardinality_hourly` attributes host and tag-combination cardinality by tenant and metric.

The Compose bootstrap applies idempotent creation and additive column changes to reused local volumes. It does not rebuild an existing table to change its ordering key; migrate/rebuild older production tables deliberately before relying on tenant-first pruning.

The local bootstrap creates permissive base policies and an operator-wide
`grafana_ro` reader; neither makes Grafana tenant-isolated. The separate
[tenant-reader provisioning tool](infra/clickhouse/provision_tenant_reader.py)
creates restrictive policies for supported tables. The hosted security fixture
tests positive and negative tenant reads, but an actual deployment must
provision and verify its own identities and policies. The experimental ledger
views and DLQ are not tenant-facing query interfaces.

To inspect replay effects in an admitted **disposable, unauthenticated** local
stack, the existing `make chaos-replay` script injects a processor failure
between a write and commit, then compares physical raw rows with `FINAL`. It
recreates the processor and sends its own test events; it is not suitable for
the authenticated override above or shared data. Run
`python3 scripts/resource_preflight.py chaos` first and stop if admission is
denied. A single normal request is not expected to create a physical duplicate.

## Anomaly detection

The processor applies EWMA and rolling Z-score detectors to each `(tenant, metric, host)` series. The Z-score detector scores each value against the window before adding it, uses Welford's algorithm (stable for values near 1e12), and handles flat baselines like EWMA does. Detector state uses a bounded LRU registry. EWMA handles a near-flat baseline with a relative-deviation fallback and ignores non-finite values. State is in process and resets on restart or rebalance; there is no seasonality model or persisted baseline yet.

The report-only cardinality governor attributes host and tag-combination counts and estimated payload bytes by tenant and metric. The Grafana **Cardinality and Cost** dashboard also shows detector-cache utilization and evictions. Byte values estimate uncompressed payload size; they are not disk usage or billing values. The feature does not reject metrics. See [the design note](docs/CARDINALITY_GOVERNOR.md) and [runbook](docs/runbooks/cardinality.md).

## Security and deployment

The Helm chart under `helm/observability-pipeline/` deploys the ingestor and processor only. Kafka, ClickHouse and Prometheus are external: use their operators or managed services. The chart ships a `ServiceMonitor` and a `PrometheusRule` (the same rule files Compose loads) for kube-prometheus-stack.

```bash
# 1. Secrets (names configurable in values.yaml)
kubectl -n observability create secret generic observability-api-keys \
  --from-file=api-keys=./api-keys          # lines of sha256hex:tenant_id
kubectl -n observability create secret generic observability-clickhouse-processor \
  --from-literal=username=processor --from-literal=password='...'

# 2. Install (point kafkaBootstrapServers / clickhouseUrl at your endpoints)
helm upgrade --install obs helm/observability-pipeline -n observability \
  --set serviceMonitor.enabled=true --set prometheusRule.enabled=true
```

Pods run non-root with read-only filesystems, dropped capabilities, no service-account token, and NetworkPolicies limiting egress to Kafka, ClickHouse and DNS. The chart refuses to render configurations that would fail quietly in a cluster:

- processor replicas or autoscaler maximum above `kafka.rawTopicPartitions`;
- HPA and KEDA enabled together;
- a ClickHouse URL with a path;
- an ingestor drain delay shorter than the readiness-removal time.

The chart exposes configuration for Kafka SASL_SSL and file-backed principals;
the broker, CA, credentials and ACLs must be provisioned and verified
separately. Defaults are not a hardened deployment. ClickHouse traffic uses
private HTTP in this configuration; restrict the network boundary accordingly.

Rotating keys means updating the Secret: the ingestor picks up the new file within `API_KEYS_RELOAD_INTERVAL_SECONDS`, with no restart.

Local Compose routes Alertmanager notifications to a no-op receiver so it starts without external credentials. The production routing example in `infra/alertmanager/alertmanager.production.example.yml` needs real secret-backed Slack and PagerDuty receiver settings before deployment.

CI (`.github/workflows/ci.yml`, branch `master`) runs:

- Go race tests for the ingestor and SDK, and Rust fmt, clippy and tests;
- `promtool` rule checks and unit tests;
- Helm lint, kubeconform validation of three value sets, and tests that the chart's guards refuse bad configurations;
- govulncheck, cargo-audit, pinned Trivy image scans and SBOMs;
- a nightly full-stack integration and chaos run.

## Development and verification

```bash
make test               # Go and Rust unit tests
make sdk-test           # Go SDK delivery tests
make lint               # go vet and cargo clippy
make rules-test         # promtool check + unit tests for alerts/recording rules
make helm-lint          # chart lint (requires helm)
make integration-test   # requires the Compose stack
make chaos-kill9        # SIGKILL processor and check numbered metrics
make chaos-clickhouse   # pause ClickHouse and check recovery
```

The chaos and benchmark scripts require separate admission and a disposable
environment. [Historical results](bench/results/) describe earlier laptop
revisions and workloads; they are not measurements of this candidate or
production capacity. The current evidence and its exact revision are listed
in [the portfolio evidence summary](docs/PORTFOLIO_EVIDENCE.md). Live Compose
lifecycle, a matched adaptive comparison, long soaks and Kubernetes rollout
behaviour remain unverified for this candidate.

## Repository map

- `ingestor/` — Go HTTP API, auth, quotas, validation, Kafka producer.
- `sdk/go/` — Go client implementing the ingest contract.
- `processor/` — Rust Kafka consumer, detectors, ClickHouse writer, DLQ producer.
- `infra/` — ClickHouse schema, Kafka topics, Prometheus alerts, Grafana and tracing configuration.
- `helm/observability-pipeline/` — Kubernetes chart.
- `tests/` — integration script, load tools, Prometheus rule tests.
- `bench/chaos/` — processor kill and ClickHouse outage scenarios.
- `docs/` — architecture, development, failure modes, runbooks, and [roadmap status](docs/ROADMAP_STATUS.md).

See [Architecture](docs/ARCHITECTURE.md), [Failure Modes](docs/FAILURE_MODES.md), [Development](docs/DEVELOPMENT.md), and [Interview and demo notes](docs/INTERVIEW_GUIDE.md) for implementation details and a reproducible walkthrough.

## License

MIT. See [LICENSE](LICENSE).

## Experimental V2 candidate operation

The following describes implemented controls, not accepted production or
distributed-performance guarantees. The attempt ledger stays disabled by
default and should be enabled only in isolated, admitted validation.

The default processor policy is `fixed`. To try adaptive batching in an admitted
development environment, set `PROCESSOR_BATCH_POLICY=adaptive` in the Compose
environment. Direct launches use the same environment variable. Existing Helm
deployments can use `processor.config.batchPolicy`. The minimum, initial, and
maximum record targets default to 32, 128, and 1,000. Set
`PROCESSOR_ADAPTIVE_MIN_RECORDS`, `PROCESSOR_ADAPTIVE_INITIAL_RECORDS`, and
`PROCESSOR_ADAPTIVE_MAX_RECORDS` to tune them. The maximum must fit within
`PROCESSOR_BATCH_SIZE`. The existing byte cap and timer still trigger flushes.

Adaptive mode reduces its target after a slow write, retry, failure, or high
batch byte occupancy. Four consecutive fast, full flushes allow a limited
increase. The Linux RSS pause and resume watermarks default to 220 and 160 MiB
and can be set with `PROCESSOR_ADAPTIVE_RSS_HIGH_BYTES` and
`PROCESSOR_ADAPTIVE_RSS_LOW_BYTES`. An unavailable sample selects the minimum
batch and preserves any active pressure pause. Native Kafka queue settings
are fetch targets. The container memory limit bounds total memory. If pressure
persists after draining, inspect detector occupancy, the RSS sample, and
ClickHouse status before tuning or restarting.

The processor readiness endpoint requires a Kafka group assignment, access
to ClickHouse, and a closed write circuit. Shutdown withdraws readiness and
attempts a final flush and offset commit. After a failed drain, restart with the
same group, topic, and persistent volumes so uncommitted offsets replay. Use
the same procedure to return to `fixed`. For database changes, back up
ClickHouse data and access metadata, retain the additive tables during binary
rollback, and reconcile the last committed frontier and authoritative source
membership before declaring recovery. [Ledger migration and rollback details](docs/v2/M1B_LEDGER.md)

For credentialed launches, mount the ingestor key inventory and Kafka principal
files read-only. The processor accepts `CLICKHOUSE_PASSWORD_FILE` in place of
`CLICKHOUSE_PASSWORD`. Direct ingestor launches can set
`INGESTOR_TLS_CERT_FILE` and `INGESTOR_TLS_KEY_FILE` to serve HTTPS with API-key
authentication. Use separate Kafka principals and the existing SASL_SSL
configuration for protected topics. The bundled ClickHouse client uses HTTP.
Compose binds published ClickHouse ports to loopback but services on its bridge
can still reach ClickHouse. In Helm, configure processor egress and restrict
ingress on the ClickHouse deployment itself. The processor chart does not
manage that database's ingress. Keep ClickHouse traffic private and restrict Grafana and
operator ledger access to authorized operators. Tenant-facing database access
requires separate server-side row policies. [Operational validation gates](docs/v2/CONSOLIDATED_VALIDATION_CHECKLIST.md)

### OTLP gauge ingestion

Send an OTLP/HTTP JSON `ExportMetricsServiceRequest` to `POST /v1/metrics` with
the same Bearer credential as scalar ingestion. This adapter accepts scalar
Gauge data points with finite doubles or integers within the exact binary64
range and string, boolean, or integer attributes. It accepts uncompressed
JSON and up to 1,000 points per request. Histograms, sums, protobuf, and gRPC
are outside this adapter's supported subset. Existing scalar name, timestamp,
and attribute limits apply. The authenticated tenant controls routing.

Gauge identity uses the resource, scope, metric stream, and full OTLP
timestamp within the tenant. Stored scalar timestamps retain second precision.
A resend of the same point keeps its ID. Different values at the same stream
and timestamp are conflicting attempts under the V2 ledger contract. HTTP
200 means Kafka acknowledged all points in the export. A transient failure
returns 503 so the client can retry the export. Physical duplicates remain
possible. [Scalar event and durability contract](docs/v2/EVENT_CONTRACT.md)

### Operational signals

The Pipeline dashboard distinguishes Kafka-acknowledged records from committed
dispositions and shows batch targets, buffered records, memory pressure, Kafka
lag, retries, and DLQ traffic. The proposed disposition freshness objective is
99% within five seconds over 30 days, measured from Kafka CreateTime to
successful offset commit. The denominator includes committed DLQ dispositions with valid CreateTime
timestamps. Missing, broker LogAppendTime, nonpositive, and future timestamps
are excluded and counted separately. Records with no successful offset commit
have no completed freshness sample. The recording rule has no ratio when the
eligible denominator is zero. Use the DLQ and stalled-commit alerts alongside
it. During replay, compare the group's
committed-offset lag and commit rate with the expected source set. Those
metrics describe progress, and the reconciliation evidence establishes
correctness. [Freshness runbook](docs/runbooks/freshness.md)
