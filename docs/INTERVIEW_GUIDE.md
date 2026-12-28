# Interview and portfolio notes

These statements describe a controlled development project, not production
certification or a current-candidate throughput benchmark. The [evidence
summary](PORTFOLIO_EVIDENCE.md) identifies the executable revision and runs.

## Two résumé bullets

- Built a Go ingestion API and Rust Kafka processor that writes metric batches
  to ClickHouse before committing offsets, with bounded retries, replay handling
  and dead-letter dispositions.
- Implemented tenant API-key authentication, Kafka TLS/ACL configuration and
  tenant-reader controls; added Prometheus/Grafana observability and validated
  security and recovery paths in isolated hosted fixtures.

## Thirty-second explanation

Observability Pipeline / ReplayLens takes metrics over HTTP, validates and
attributes them in Go, and sends them through Kafka to a Rust processor and
ClickHouse. I focused on what happens between a broker acknowledgement, a
database write and an offset commit: failures can cause replays, so the design
distinguishes physical writes from logical identities and exposes its limits.
Prometheus and Grafana provide operational visibility; the supplied Compose
stack is a local development environment.

## Two-minute technical walkthrough

An authenticated key maps the HTTP request to a tenant. The ingestor validates
the metric, applies per-process limits and waits for Kafka's broker
acknowledgement before returning success. The Rust consumer batches by
partition, runs bounded detector state and writes to ClickHouse before
committing the covered offsets. Failed or ambiguous writes keep offsets
uncommitted; permanent data errors require a durable Kafka DLQ disposition.

The default raw table uses a `ReplacingMergeTree` sort key containing tenant,
metric dimensions and Kafka coordinates. `FINAL` can collapse a replay of
the same broker record, while a client retry that produces a new coordinate
is a different raw record. Insert-triggered rollups can count replayed writes.
An optional, disabled-by-default attempt ledger adds tenant-scoped logical
identity and conflict-aware canonical reads. A hosted C5 fixture exercised a
controlled write/commit crash window, replay, conflict detection and a
snapshot/reducer publication and rollback; it is isolated development
evidence, not a claim of exactly-once or completed V2 acceptance.

On the security side, the key inventory binds ingestion to a tenant, Kafka
TLS and ACLs are configured in a separate protected fixture, and dedicated
ClickHouse tenant-reader policies have positive and negative tests. The local
shared Grafana reader remains an operator-wide identity. I would next validate
the actual deployment's credentials, policies, recovery and observability
before making a release claim.

## Five interview questions

1. **Why commit after the ClickHouse write?** A successful commit advances the
   Kafka group. Waiting for the write first prevents a failed write from being
   deliberately acknowledged as complete. A crash between the two can still
   cause a replay and a physical duplicate.
2. **Why is `FINAL` not exactly-once delivery?** It collapses matching raw
   table sort keys. A client resend can acquire a new Kafka coordinate, and
   insert-triggered rollups may already have counted both writes.
3. **What happens during a database outage?** Writes retry and offsets remain
   uncommitted; backpressure or a bounded shutdown leaves Kafka as the backlog.
   Exact recovery depends on retention, deployment configuration and the
   specific failure path, so it must be tested and reconciled.
4. **How is tenant access controlled?** The API key supplies ingestion identity.
   Kafka access requires configured principals and ACLs, and tenant database
   reads require provisioned restrictive policies. A tenant field or a Grafana
   filter alone is not authorization.
5. **What is not proven?** The complete C2 rehearsal, C3/C4 fault scenarios,
   matched adaptive performance, a current live Compose lifecycle and a live
   Kubernetes deployment remain unverified. Historical laptop benchmarks are
   not measurements of the current candidate.

## Portfolio website description

Built a Go, Kafka, Rust and ClickHouse metrics pipeline that explores durable
write-before-commit processing, replay and tenant-aware access. Includes
Prometheus/Grafana instrumentation and reproducible hosted fixture evidence,
with experimental features and deployment limits documented explicitly.
