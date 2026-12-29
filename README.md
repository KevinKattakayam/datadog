# ReplayLens

ReplayLens is an observability pipeline for metrics. A Go API authenticates and validates incoming telemetry, Kafka retains it, and a Rust processor batches writes to ClickHouse before committing Kafka offsets. Prometheus exposes operational signals, and Grafana serves historical metrics and diagnostic dashboards.

The project makes replay observable. In the final Codespace fixture, resetting a real Kafka consumer-group offset caused Rust to write the same records again. The selected Grafana queries still returned **10 observations totaling 55** for tenant A. The next authenticated observation moved that result to **11 totaling 66**. [Acceptance evidence](docs/v2/evidence/replaylens-final-2026-12-29/README.md)

```mermaid
flowchart LR
    Client[HTTP client or Go SDK] -->|Bearer token and telemetry| Go[Go ingestor]
    Go -->|Acknowledged produce| Raw[(Kafka raw topic)]
    Raw --> Rust[Rust processor]
    Rust -->|Persist batch| CH[(ClickHouse)]
    Rust -->|Commit covered offsets after disposition| Raw
    Rust --> DLQ[Kafka DLQ]
    Rust --> Alerts[Kafka alerts]
    Go --> Prom[Prometheus]
    Rust --> Prom
    CH --> Prom
    CH --> Grafana[Grafana]
    Prom --> Grafana
```

## How it works

| Component | Responsibilities |
| --- | --- |
| Go ingestor and SDK | Bearer-key tenant attribution, request and per-item quotas, bounded payloads and retries, single and batch ingestion, and a limited OTLP/HTTP JSON gauge adapter. |
| Kafka | Retained source records and consumer-group offsets. Go acknowledges accepted items after an acknowledged Kafka produce. |
| Rust processor | Per-partition batching, bounded detector state, ClickHouse write retries, and offset commits after storage or the required dead-letter disposition. EWMA and rolling Z-score findings also feed advisory alerts. |
| ClickHouse and Grafana | The raw `ReplacingMergeTree` table can collapse repeated writes with the same sort key. The tested historical and cardinality panel queries use `FINAL` on raw data. Insert-triggered rollups can still count replayed writes. |
| Prometheus | Service health, committed-disposition freshness, processor pressure and backlog. The freshness signal measures Kafka CreateTime to successful offset commit. |

A successful scalar ingestion request establishes **Kafka acknowledgement**. Queryable data arrives after the processor flush. A crash in the gap between the ClickHouse write and Kafka commit can create another physical row. Kafka coordinates identify broker deliveries within a topic incarnation. A client resend at a new coordinate can remain a separate raw row. Fixed batching is the default. The optional V2 attempt ledger and its conflict-aware canonical projection are disabled by default. [Architecture](docs/ARCHITECTURE.md) · [Event contract](docs/v2/EVENT_CONTRACT.md)

## Verified acceptance

The 13 gates passed on application commit [`390cd5d`](https://github.com/KevinKattakayam/datadog/commit/390cd5de4295eb7f0a36d3c662076f44dfc7d673) with a checksum-identified validation overlay. The disposable Codespace stack used one Kafka partition, two synthetic tenants, file-backed Kafka principals with broker ACLs, isolated Grafana organizations and restrictive ClickHouse readers. The V2 ledger was disabled.

| Check | Result | Observed outcome |
| --- | --- | --- |
| Authenticated live pipeline | PASS | Twelve HTTP acknowledgements matched twelve Kafka event IDs and their durable source records. Kafka ACL and unauthenticated HTTP denials were observed. |
| Kafka offset reset and Rust replay | PASS | Committed next offset went from 11 to 0 and back to 11. Physical rows grew from 11 to 22, with tenant A still at count 10 and sum 55. |
| New authenticated observation | PASS | Tenant A moved to count 11 and sum 66. The broker and committed frontier reached 12. |
| Grafana, Prometheus and tenant isolation | PASS | Live datasource queries returned stable replay results. Go, Rust and ClickHouse scraped successfully. Both tenants saw zero foreign rows, and both cross-organization datasource queries were denied. |
| Processor crash recovery | PASS | A post-write, pre-commit failure left the committed next offset at 11 while the broker end was 12. Restart moved the commit to 12. The logical count and sum remained 11 and 66. |
| Exact reconciliation and cleanup | PASS | Independent review matched broker membership, physical multiplicities and committed offsets. The task containers, network, volumes and temporary daemon were removed. |
| Temporary ClickHouse outage | NOT RUN | This Codespace fixture interrupted the processor. Earlier database-outage evidence applies to its own revisions. |
| Manual GitHub Actions workflow | NOT RUN | The workflow source parsed successfully. The 13 acceptance gates ran directly in the Codespace. |

[Redacted review and all 13 gates](docs/v2/evidence/replaylens-final-2026-12-29/review.json) · [Provenance and prior attempts](docs/v2/evidence/replaylens-final-2026-12-29/README.md) · [Historical hosted results](docs/PORTFOLIO_EVIDENCE.md)

## Run locally

Use a Linux development host with Docker, Docker Compose v2, Python 3, `curl` and GNU coreutils. Use a disposable environment with free loopback ports and a local Docker daemon. The standard Compose demo uses plaintext Kafka and development database credentials. Its shared Grafana reader is intended for operators. The separate acceptance fixture configures SASL, tenant-scoped readers and isolated Grafana organizations.

Clone the default branch or use the checked-out PR locally. Run each admission command immediately before its workload. Exit 2 means admission was denied. Keep the stages serial and allow build load to settle before stack admission.

```bash
git clone https://github.com/KevinKattakayam/datadog.git
cd datadog

python3 scripts/resource_preflight.py go && docker compose build ingestor
python3 scripts/resource_preflight.py rust-full && docker compose build processor
```

Create a temporary key inventory. The ingestor loads the key hash and tenant mapping from a read-only bind mount.

```bash
DEMO_DIR=$(mktemp -d)
chmod 711 "$DEMO_DIR"
export DEMO_KEYS_FILE="$DEMO_DIR/api-keys"
DEMO_TOKEN=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
DEMO_METRIC="portfolio.demo.$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
printf '%s' "$DEMO_TOKEN" | sha256sum | awk '{print $1 ":tenant-a"}' > "$DEMO_KEYS_FILE"
chmod 444 "$DEMO_KEYS_FILE"

cat > "$DEMO_DIR/auth.override.yml" <<'YAML'
services:
  ingestor:
    environment:
      AUTH_ALLOW_INSECURE_DEV: "false"
      API_KEYS_PATH: /run/secrets/demo-api-keys
    volumes:
      - ${DEMO_KEYS_FILE:?}:/run/secrets/demo-api-keys:ro
YAML

python3 scripts/resource_preflight.py stack &&
  docker compose -f docker-compose.yml -f "$DEMO_DIR/auth.override.yml" up -d --no-build --wait
```

Wait for processor readiness before ingesting. Compose uses `latest` for a consumer group without existing offsets.

```bash
curl --fail-with-body -X POST http://127.0.0.1:8080/ingest \
  -H "Authorization: Bearer $DEMO_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"$DEMO_METRIC\",\"value\":42.5,\"unit\":\"ms\",\"timestamp\":$(date +%s),\"host\":\"portfolio-demo\"}"

docker compose -f docker-compose.yml -f "$DEMO_DIR/auth.override.yml" exec -T clickhouse \
  clickhouse-client --query "SELECT tenant_id, name, value, kafka_partition, kafka_offset FROM observability.metrics FINAL WHERE tenant_id = 'tenant-a' AND name = '$DEMO_METRIC' ORDER BY ts DESC LIMIT 5"
```

Expect HTTP 202, then a matching ClickHouse row after the flush. A request without a valid key returns 401. The demo surfaces [Prometheus](http://127.0.0.1:9090), [Grafana](http://127.0.0.1:3000) and [processor readiness](http://127.0.0.1:9091/ready). Run teardown with the same Compose files. The local data volumes are retained.

```bash
docker compose -f docker-compose.yml -f "$DEMO_DIR/auth.override.yml" down
rm -f "$DEMO_DIR/auth.override.yml" "$DEMO_KEYS_FILE"
rmdir "$DEMO_DIR"
unset DEMO_TOKEN DEMO_KEYS_FILE DEMO_METRIC DEMO_DIR
```

### API and validation

| Route | Behavior |
| --- | --- |
| `POST /ingest` | One scalar metric. Returns 202 after Kafka acknowledges it. |
| `POST /ingest/batch` | Up to 1,000 metrics. A partial result returns 207 with per-index errors and retry eligibility. |
| `POST /v1/metrics` | Uncompressed OTLP/HTTP JSON scalar gauges. HTTP 200 indicates all points were broker-acknowledged. Stored scalar timestamps retain second precision. |
| `GET /health`, `/ready`, `/metrics` | Operational endpoints on the ingestor and processor. |

The [Go SDK](sdk/go) handles the ingest contract, including bounded buffering, partial batch errors and `Retry-After`. Fixed batching and the optional adaptive settings are described in the [processor configuration](processor/src/config.rs). See the [V2 ledger contract](docs/v2/M1B_LEDGER.md) for identity, migration and rollback, and the [freshness runbook](docs/runbooks/freshness.md) for the scope of the proposed five-second objective.

The [integrated acceptance runner](scripts/replaylens_final_e2e.py) expects prebuilt Go fixture binaries, a local processor image, and an unused evidence directory. See the [manual workflow](.github/workflows/replaylens-final-e2e.yml) for the serial build commands and invocation. The runner checks stack and chaos admission, starts the isolated stack, verifies the actual Kafka reset and crash boundary, and retains raw evidence. The workflow uses `workflow_dispatch`; the successful Codespace run is recorded separately.

## Scope and deployment

- **Delivery and analytics.** The tested behavior covers replay of known source coordinates. Client resends, topic recreation, legacy materialized rollups and in-memory anomaly state have separate semantics.
- **Recovery and performance.** The current fixture covers a processor crash in the write/commit gap. Temporary ClickHouse outage recovery is unverified at this revision. Historical outage fixtures, benchmark runs and experimental adaptive batching have separately documented scope.
- **Tenancy and deployment.** Helm configures the ingestor and processor with external Kafka and ClickHouse dependencies. Protected deployments require verified TLS, broker ACLs, secret mounts and tenant read policies. Live Kubernetes and production deployment behavior remain unverified.

[Development](docs/DEVELOPMENT.md) · [Failure modes](docs/FAILURE_MODES.md) · [Helm configuration](helm/observability-pipeline/values.yaml) · [Interview guide](docs/INTERVIEW_GUIDE.md) · [MIT license](LICENSE)
