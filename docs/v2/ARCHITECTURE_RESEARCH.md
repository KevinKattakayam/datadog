# Engineering Design Investigation: Replay-Deterministic Observability Pipeline on Go, Rust, Kafka, and ClickHouse

## Repository audit and engineering conclusion

This investigation audited the public `KevinKattakayam/datadog` repository on **December 11, 2026**. The accessible GitHub view identified `master` as the active branch and reported 62 commits, but the fetched repository page did **not expose the latest commit SHA**; the “Latest commit” field was blank in the returned page. I therefore cannot truthfully claim a commit hash. All repository observations below refer to the `master` contents fetched on December 11, 2026, and should be pinned to a SHA before implementation work begins. citeturn781212view0

The repository is already substantially beyond a toy observability project. Its documented path is Go HTTP ingestion → Kafka `metrics.raw` → Rust processor → ClickHouse, with advisory anomaly alerts to `alerts.fired` and poison records to `metrics.dlq`. The processor writes ClickHouse before committing Kafka offsets, explicitly giving at-least-once behavior; it uses per-partition batches, synchronous offset commits, cooperative-sticky assignment, a ClickHouse retry/circuit-breaker path, bounded detector state, Prometheus instrumentation, Helm deployment, and chaos scripts. The repository itself correctly warns that the current rollups can double-count replayed data and that detector state resets on restart or rebalance. citeturn781212view0

The local deployment is deliberately resource-constrained: one KRaft Kafka broker using `confluentinc/cp-kafka:7.6.0`, replication factor 1 for internal state, seven-day Kafka retention, and ClickHouse `24.3-alpine` with a 1 GiB container limit. Confluent Platform 7.6 corresponds to the Apache Kafka 3.6 line. The Go ingestor uses Go 1.25 and franz-go 1.21.0; the Rust processor is version 2.0.0 and uses `rdkafka` 0.36 and the `clickhouse` Rust crate 0.13. citeturn275566view0turn275566view1turn275566view3turn275566view4

The most important finding is that the repository's next meaningful step should **not** be “more observability features.” It should be to make replay, retries, derived state, and historical recomputation *semantically coherent*. There are three particularly defensible engineering contributions:

| Signature contribution | Core engineering claim | Why it is differentiated |
|---|---|---|
| **Replay-deterministic event ledger** | Separate logical event identity from Kafka delivery coordinates, preserve immutable physical attempts, detect conflicting duplicates, and derive canonical events and rollups reproducibly. | It directly addresses ambiguous acknowledgements, producer retries, topic recreation, ClickHouse's eventual replacement semantics, and replayed materialized-view aggregation in one design. |
| **Resource-adaptive durability controller** | Bound processing by bytes and age as well as row count; treat Kafka as the overload buffer; use downstream latency, write failures, and lag growth to tune work while preserving per-partition commit frontiers. | It demonstrates practical congestion-control thinking without adding a distributed stream processor or external queue. |
| **Replay-safe event-time analytics** | Make anomaly state a deterministic function of canonical event-time order plus a versioned detector configuration, with bounded lateness, reconstructable state, and revisioned alerts. | It fixes a subtle correctness flaw in the current processor: replay can currently change anomaly results even when raw data is deduplicated. |

These are portfolio-strength contributions because they expose and solve concrete distributed-systems failure modes already present in the codebase. They do not require claims of global novelty.

The target architecture is therefore:

```mermaid
flowchart LR
    C[SDK / OTLP client] -->|event_id + immutable payload| G[Go ingestor]
    G -->|acks=all, idempotent Kafka producer| K[(Kafka metrics.raw)]
    K --> R[Rust processor]

    R -->|immutable attempts| A[(ClickHouse metric_attempts)]
    R -->|commit only durable contiguous offsets| K

    A --> CAN[Canonicalizer / rebuild job]
    CAN --> M[(metric_events canonical)]
    CAN --> CF[(duplicate_conflicts)]
    M --> H[(versioned hourly/day rollups)]

    M --> ET[Event-time reorder + detector state]
    ET --> AN[(analysis_results)]
    ET --> AL[alerts.fired]

    M --> SLO[SLO / burn-rate evaluator]
    M --> COR[Evidence graph correlation]

    L[Rebuild manifest] --> CAN
    L --> ET
```

This design deliberately does **not** introduce Flink, Kafka Streams, Redis, a second database, or an LLM runtime. Flink provides an excellent reference model—checkpointing couples source positions with operator state, and end-to-end exactly-once still requires a transactional or idempotent sink—but deploying Flink would add far more operational state than this repository needs. citeturn537446search0turn537446search4

### Observed invariants and current correctness gaps

The processor disables Kafka auto-commit, uses a 30-second session timeout, a five-minute maximum poll interval, and `cooperative-sticky` assignment. It explicitly tracks revoked partitions and discards buffered rows for partitions it no longer owns. citeturn275566view5turn275566view6 The flush path writes metric rows and alert audit rows to ClickHouse, exposes a deliberate `after_write_before_commit` crash failpoint, and then commits offsets. citeturn275566view7 This is the correct basic shape for at-least-once delivery.

Kafka's own 3.6 consumer documentation describes the same pattern: if results are written to an external database, offsets should be committed only after the database operation, with the committed value being the **next** offset to consume. Kafka also explicitly notes that stronger atomic semantics are possible only when the result and source offset can be stored atomically in the same external system. ClickHouse and Kafka are independent transaction domains here, so that condition does not hold. citeturn592998search5

Consequently, the defensible guarantee is:

> **No acknowledged Kafka input should be intentionally skipped by the processor; a failure between ClickHouse durability and Kafka offset commitment may cause replay. Logical effects can be made idempotent within explicitly defined identity and retention bounds, but the system does not provide a single end-to-end Kafka–ClickHouse transaction.**

That wording matters. Calling this “exactly once” without qualification would be incorrect. Flink's documentation makes the same distinction: replay can physically process an event multiple times even when managed state receives one logical effect, and an end-to-end exactly-once result requires an idempotent or transactional sink. citeturn537446search0

There is also a code comment that should be corrected. `ClickHouseWriter::bounded()` says that dropping a timed-out HTTP future means ClickHouse “never commits a half-sent block.” The stronger conclusion is not safe: after a network timeout or lost acknowledgement, the caller can be unable to distinguish “server never committed” from “server committed and response was lost.” ClickHouse's own guidance for idempotent inserts exists precisely because such ambiguous outcomes require safe retry semantics. citeturn275566view8turn310883search4

A second, more subtle correctness gap is currently more important than raw-row duplication. The repository calculates anomaly state before ClickHouse durability and stores detector state only in process memory; the README explicitly states that it resets on restart or rebalance. citeturn781212view0 Consider:

```text
Kafka record offset 81
        |
        v
detector state advances S10 -> S11
        |
        v
ClickHouse insert succeeds
        |
       CRASH
        |
offset 81 was not committed
        |
        v
restart, detector state resets/reconstructs differently
        |
        v
offset 81 replayed -> different anomaly_score
```

The existing ClickHouse key may collapse the two physical rows eventually, but it does not make the *derived detector result* deterministic. The current table is `ReplacingMergeTree()` without an explicit version column, ordered by tenant, metric, host, timestamp, Kafka partition, and offset. Background replacement is asynchronous; without a version column, the retained version depends on merge ordering, while `SELECT ... FINAL` is required for immediate deduplicated query semantics. citeturn275566view2turn592998search0

That gap is the strongest motivation for redesigning identity and derived-state semantics.

## Delivery semantics, logical identity, and the canonical event contract

Kafka producer idempotence solves a narrower problem than application idempotency. Kafka 3.6 enables producer idempotence by default when configurations are compatible; this prevents Kafka-client retries within a producer session from writing duplicate copies. Kafka's documentation explicitly warns that application-level resends are outside that guarantee, and producer idempotence without a transactional ID is session-scoped. citeturn592998search6turn592998search7 franz-go likewise enables idempotent production by default. citeturn175968search0

The current `RawMetric` contains metric name, value, unit, tags, timestamp, host, and optional tenant ID. It has no stable logical event ID, schema version, producer generation, payload hash, or topic-generation identifier. citeturn275566view9 Today, the effective physical identity is therefore the Kafka coordinate embedded in ClickHouse. That is sufficient to collapse replay of the *same Kafka record*, but not to identify a producer retry that was written at a different offset, and not to distinguish offsets reused after a topic is deleted and recreated.

The next contract should be immutable and explicit:

```text
MetricEnvelope v2
{
  schema_version:       u16
  tenant_id:            string              // server-authenticated
  event_id:             UUID/ULID            // created once, reused on retry
  payload_hash:         bytes[16 or 32]      // hash of canonical semantic payload
  producer_id:          string
  producer_epoch:       u64                  // optional SDK/process generation
  topic_generation_id: UUID                  // infrastructure generation

  event_time_ns:        i64
  ingest_time_ns:       i64

  metric:
      name
      resource_attributes
      point_attributes
      type
      unit
      OTLP temporality fields
      value / histogram payload

  source:
      kafka_topic
      kafka_partition
      kafka_offset
}
```

`event_id` must be generated **before the first publish attempt** and reused by SDK retry logic. It must not be derived only from `(metric, host, timestamp, value)`, because two legitimate observations can have identical payloads. The server computes `payload_hash` from a canonical serialization of immutable semantic fields. The duplicate policy is then deterministic:

| Condition | Required effect |
|---|---|
| New `(tenant_id,event_id)` | Accept as a new logical event. |
| Existing ID, identical `payload_hash` | Treat as an idempotent duplicate; preserve physical provenance but apply one logical effect. |
| Existing ID, different `payload_hash` | Record `duplicate_conflict`; do not silently choose a “newer” payload. |
| Legacy event without `event_id` | Assign physical identity from `(topic_generation_id, partition, offset)`; producer-level dedupe is unavailable. |
| Same topic/partition/offset under new topic generation | Treat as a distinct physical record. |

The **topic-generation ID** can be simpler than Kafka metadata plumbing: generate a UUID in `infra/kafka/topics.sh` or deployment configuration whenever the raw topic is intentionally created/recreated, and have the ingestor attach it as a Kafka header. This makes provenance explicit and avoids binding correctness to a client library's topic-ID exposure.

The recommended storage model is an **immutable attempt ledger plus deterministic canonical projection**, not an ever-more-complicated `ReplacingMergeTree` key.

```mermaid
flowchart TD
    P[Producer event_id E] --> K1[Kafka offset 101]
    P -->|application retry| K2[Kafka offset 106]

    K1 --> A1[attempt E / hash H / off 101]
    K2 --> A2[attempt E / hash H / off 106]

    A1 --> C{canonicalize by tenant,event_id}
    A2 --> C
    C -->|same hash| ONE[one canonical logical event]

    X[attempt E / hash H2] --> C
    C -->|H2 != H| Q[conflict record + metric]
```

There are three plausible designs:

| Approach | Consistency and failures | Cost | Decision |
|---|---|---|---|
| Keep current Kafka-coordinate `ReplacingMergeTree` | Correct only for replay of identical Kafka coordinates; application retry at a new offset becomes a second logical event; conflicting versions can be merge-order dependent. | Lowest. | **Reject as long-term identity.** |
| `ReplacingMergeTree(version)` keyed by logical event ID | Efficient canonical queries, but conflicting payloads still need an explicit policy and physical attempts disappear from the canonical table. | Low–medium. | Useful as a derived canonical table, not the authoritative ledger. |
| Immutable attempts + canonical derived table | Preserves evidence, supports conflict detection, deterministic rebuild, and arbitrary replay. | More raw rows and one rebuild/projection path. | **Recommended.** |

ClickHouse does support block-level insert deduplication and custom `insert_deduplication_token`, but this should be treated as an optimization against retry amplification, not as the event identity model. citeturn310883search4 Deduplication histories are bounded operational mechanisms rather than a permanent business-key ledger, and batching changes can change block identities. Logical correctness should therefore survive even if physical insert deduplication misses a retry.

A useful invariant set for the implementation is:

```text
I1  Kafka commit[p] <= highest contiguous durable source offset[p] + 1

I2  No ClickHouse failure or timeout advances commit[p].

I3  CanonicalEffect(tenant,event_id) <= 1
    when duplicate payload hashes agree.

I4  If one event_id maps to >1 payload_hash,
    conflict_count must increase and canonical mutation must not be silent.

I5  Kafka coordinates are provenance, not logical identity.

I6  topic_generation_id changes whenever topic identity is intentionally reset.

I7  All derived artifacts identify:
    canonical_schema_version + algorithm_version + rebuild_id.

I8  Replaying the same immutable attempts under the same versions yields
    byte-equivalent canonical logical values and aggregate results,
    modulo explicitly excluded non-semantic metadata such as rebuild timestamp.
```

### Kafka offset and retry failure matrix

The processor's present synchronous write-then-commit flow is mostly sound and should remain the core. Kafka 3.6 documents `commitSync` as blocking until success, unrecoverable failure, or timeout; a rebalance can make commits fail because partitions may no longer be assigned. citeturn592998search5 The right response to uncertainty is always to prefer replay over skipping data.

| Failure point | Observable result | Required action | Guarantee |
|---|---|---|---|
| Before ClickHouse request | No DB effect. | Do not commit; retry. | At least once. |
| During request, server definitely rejects | No accepted effect. | Classify permanent vs transient; DLQ only permanent row defects. | Existing behavior is appropriate. |
| Client timeout / connection loss | DB effect **unknown**. | Retry identical logical batch; do not commit until a successful durability acknowledgement. | May create physical duplicate; logical dedupe must absorb it. |
| DB succeeds, process dies before Kafka commit | DB contains effect, Kafka replays. | Replay safely using stable event IDs. | Expected at-least-once path. |
| Kafka commit response lost/times out | Broker offset may be uncertain to caller. | Do not synthesize forward progress locally; fetch/rejoin and tolerate replay. | No loss, possible replay. |
| Partition revoked with buffered data | Another member can own it. | Drop local uncommitted batch, as current code does. | Safe replay. |
| Topic recreated | Offsets may repeat. | Rotate `topic_generation_id`. | Provenance remains unambiguous. |

The system should **not** try to solve the Kafka–ClickHouse boundary with Kafka transactions. Kafka transactions can atomically combine Kafka-produced records and consumed Kafka offsets; they cannot atomically commit a ClickHouse HTTP insert. Kafka Streams' `exactly_once_v2` provides the former kind of guarantee, not a cross-database transaction. citeturn537446search5

## ClickHouse canonical storage, recomputable rollups, and deterministic backfill

Version compatibility changes the recommendation materially. The repository actually deploys **ClickHouse 24.3**. citeturn275566view1 Refreshable Materialized Views existed by 23.12, but they were still explicitly **experimental** and required `allow_experimental_refreshable_materialized_view=1`; APPEND behavior only arrived in 24.9. citeturn592998search1turn592998search3 Therefore, a design that assumes modern production-ready refreshable-view behavior is not compatible with the repository as audited.

There is an even stronger reason not to patch the current replay problem with insert deduplication alone. ClickHouse's 24.7 release material states that in **24.6 and older**, insert deduplication did not guarantee exactly-once insertion through dependent materialized views; deterministic propagation of deduplication tokens through MV transformations was introduced in 24.7. The repository is on 24.3. citeturn310883search0 Current ClickHouse documentation also emphasizes that incremental MVs operate on inserted blocks; they do not wait for later `ReplacingMergeTree` convergence. citeturn310883search8

That exactly matches the repository's own schema warning. The raw `metrics` table is:

```sql
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, name, host, ts, kafka_partition, kafka_offset)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
```

and the repository explicitly says its hourly and daily aggregate materialized views can count replayed inserts again even when a later `FINAL` collapses raw rows. citeturn275566view2turn781212view0

The minimum correct v2 should therefore make the raw-to-rollup relationship **recomputable**.

A proposed schema shape is:

```sql
CREATE TABLE metric_attempts_v2
(
    event_time       DateTime64(9),
    ingest_time      DateTime64(9),
    tenant_id        String,
    event_id         UUID,
    payload_hash     FixedString(16),
    schema_version   UInt16,
    topic_generation UUID,
    kafka_topic      LowCardinality(String),
    kafka_partition  UInt16,
    kafka_offset     UInt64,

    -- normalized OTLP/metric fields
    metric_name      String,
    host             String,
    attributes       Map(String, String),
    metric_kind      Enum8(...),
    temporality      Enum8(...),
    start_time_ns    Nullable(Int64),
    value_payload    String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY
  (tenant_id, event_time, event_id, topic_generation,
   kafka_partition, kafka_offset);
```

This table is intentionally append-only. The next layer is a canonical projection with one deterministic logical record per `(tenant_id,event_id)`. A rebuild must first group attempts by event identity, verify `uniq(payload_hash) = 1`, and select a winner using an explicitly stable source ordering if duplicate identical payloads exist. Conflicts go to a separate table rather than becoming “last write wins.”

For a resource-constrained project, there are two reasonable canonical implementations. The first is a query/view over attempts for small ranges. The second—and preferable for the demonstrated engineering story—is a rebuilt `metric_events_v2` table keyed by logical event identity, with a **rebuild manifest**:

```text
rebuild_id =
  SHA256(
    canonicalizer_version,
    input_schema_version,
    detector_or_rollup_config_hash,
    [event_time_start,event_time_end),
    input_cutoff
  )
```

The manifest records the source interval, input cutoff, number of physical attempts, number of canonical events, conflict count, output rows, and an order-independent output checksum. A second run from the same immutable inputs and versions must produce the same semantic checksum.

Rollups should be projections of the canonical table, not of attempted inserts:

```text
metric_attempts_v2
       |
       | canonicalize(event_id, payload_hash)
       v
metric_events_v2
       |
       +--> rebuild_hour([T,T+1h), rebuild_id)
       |
       +--> rebuild_day([D,D+1d), rebuild_id)
```

A rollup table can safely retain multiple rebuild generations:

```text
hour, tenant, series_fingerprint,
count, sum, min, max, histogram_state,
rebuild_id, source_cutoff
```

Readers select the latest **completed** generation for a range. This avoids needing a fragile “drop partition, then insert replacement” sequence. Old build generations can be TTL'd after validation.

Refreshable Materialized Views are a reasonable later simplification **after an explicit ClickHouse upgrade**, but relying on an experimental 24.3 feature would weaken the portfolio story rather than strengthen it. Incremental materialized views can remain for deliberately approximate operational dashboards, but they should not be presented as the authoritative replay-safe aggregate path.

The decision table is:

| Rollup strategy | Replay behavior | Runtime cost | 24.3 compatibility | Recommendation |
|---|---|---|---|---|
| Current incremental MV | Replays can be double-counted. | Excellent. | Yes. | Reject for authoritative rollups. |
| Incremental MV + insert token | Current version cannot provide the required dependent-MV guarantee. | Excellent. | Semantically insufficient on 24.3. | Reject. |
| `SELECT ... FINAL` at every rollup query | Corrects raw duplicates matching replacement key, but repeated large-range query cost and logical event-ID issue remain. | Potentially expensive. | Yes. | Use only as transitional verification. |
| Experimental refreshable MV | Full recomputation model is attractive. | Periodic scan. | Feature exists but experimental. | Defer until upgrade. |
| Explicit Rust/SQL rebuild job + manifest | Fully controllable, testable, deterministic. | Periodic scan; bounded by chosen time ranges. | Yes. | **MVP choice.** |

A historical backfill should never mean “republish old data and hope MVs converge.” It should be a deterministic job:

```text
Input:
    event_time range [A,B)
    fixed input_cutoff C
    canonicalizer version Vc
    rollup version Vr

1. Read attempts where event_time ∈ [A,B) AND ingest_time <= C.
2. Canonicalize by (tenant,event_id).
3. Emit conflicts where payload hashes disagree.
4. Compute rollups solely from the canonical set.
5. Write rows under rebuild_id R.
6. Verify row count + semantic checksum.
7. Mark R complete in rebuild_manifest.
8. Reader switches to completed R.
```

Late data arriving after cutoff `C` does not mutate the meaning of rebuild `R`; it triggers a later rebuild generation. That makes historical answers explainable.

Acceptance criteria for this subsystem should be concrete rather than aspirational:

| Test | Pass criterion |
|---|---|
| Kill processor after successful ClickHouse insert but before offset commit 1,000 times | Canonical logical event count equals unique input `event_id` count; no unexplained payload conflicts. |
| Force ClickHouse response loss/timeouts | Physical attempts may rise; canonical count and rollups remain unchanged. |
| Retry identical event through a new Kafka offset | One canonical effect, ≥2 provenance rows. |
| Reuse an event ID with changed payload | Conflict table gets exactly one logical conflict; canonical payload is not silently replaced. |
| Recreate topic and reuse partition/offset | Provenance differs because `topic_generation_id` differs. |
| Rebuild same range twice with same cutoff/version | Identical semantic checksum and aggregate values. |
| Replay an entire Kafka retention window | Hourly/day rollups equal a fresh-from-canonical computation exactly for integer/count fields and within declared floating-point tolerance for floating aggregates. |

The repository already has `make chaos-kill9` and `make chaos-clickhouse`, so these tests extend an existing fault-injection culture rather than adding an alien framework. citeturn781212view0

## Resource-adaptive processing, quotas, and noisy-neighbor control

The processor currently exposes a **record-count batch size** and flush interval; its configuration has no byte-bound parameter. citeturn275566view10 A count-only limit is insufficient for observability payloads because maps, OTLP histograms, and large attribute sets vary significantly in encoded size. A thousand small counters and a thousand high-cardinality histograms are not equivalent memory or ClickHouse work.

Vector provides a useful design reference without needing to adopt Vector itself: its sinks flush on max bytes, max events, or timeout; buffers propagate backpressure when full; and its adaptive request concurrency uses downstream round-trip feedback rather than a fixed concurrency chosen once. citeturn405469search0turn405469search1

The v2 processor should adopt the *principles* while keeping a much smaller control loop:

```text
flush when any condition is true:

records >= N_target
bytes   >= B_hard
age     >= T_max
```

and:

```text
Signals:
  L = ClickHouse p95 write latency EWMA
  E = retryable write error rate
  G = d(Kafka lag)/dt
  M = buffered bytes / byte budget

Control:
  if E > threshold or L rapidly rises:
      N_target = max(N_min, floor(N_target * 0.75))
      concurrency = max(1, concurrency - 1)

  else if G > 0 and L stable and M < 0.5:
      N_target = min(N_max, N_target + step)
      optionally increase concurrency by 1

Always:
  B_hard is never exceeded
  T_max is never exceeded
  per-partition ordering/commit frontier is preserved
```

The MVP should **not** immediately parallelize arbitrary ClickHouse batches. The current one-loop design is easy to reason about, which is valuable. First implement byte-bounded batches and feedback-tuned batch size with **one database request in flight**. Only after correctness tests pass should concurrency increase across disjoint partition lanes.

With concurrency, the required rule is a contiguous durable frontier:

```text
partition p:
offsets processed:      20 21 22 23 24
durable completion:      Y  Y  N  Y  Y
commit frontier:               ^
Kafka commit = 22   (next offset after 21)

23 and 24 must not advance the commit beyond the hole at 22.
```

This is the same reason stream processors checkpoint source positions together with state rather than equating “completed somewhere” with “safe to advance.” Flink's checkpoint design explicitly snapshots source positions together with state. citeturn537446search0

A retry budget should bound **processor effort**, not sacrifice telemetry correctness. For transient ClickHouse failures, exhausting the in-process retry budget should pause affected work and leave offsets uncommitted so Kafka remains the durable backlog. Permanent schema/data failures alone belong in the DLQ. The current code already follows this broad classification. citeturn275566view7

The resource budget should initially be a **proposed target**, not a claimed measured fact:

```text
Processor v2 target budget, local profile
-----------------------------------------
hard buffered event bytes       64 MiB
max single accepted event        512 KiB
default batch target             2–8 MiB
maximum batch age                500 ms
initial ClickHouse concurrency   1
extension maximum concurrency    min(4, owned Kafka partitions)
retry elapsed-time budget        configurable, e.g. 60 s
detector active-series budget    explicit and separately metered
```

These numbers must be tuned by benchmarks; they are not measurements.

### Tenant quotas and cardinality

The current ingestor's quota is explicitly **per tenant, per replica**, not cluster-wide. citeturn781212view0 That is a realistic limitation to call out rather than hide. A globally strict token bucket would require a coordination service or another consensus/state mechanism, neither of which is justified for the MVP.

Grafana Mimir offers a useful lightweight pattern: its distributors enforce an approximate cluster-wide per-tenant rate by assigning each healthy distributor `global_limit / N`, where `N` is the current healthy distributor count; the design assumes requests are reasonably evenly distributed. citeturn405469search4 That is a good portfolio-compatible model.

The minimal implementation should therefore have two layers:

```text
tenant configured global ingestion target Q

per-replica quota:
    q_local = Q / healthy_ingestor_count

plus hard instance protection:
    max body bytes
    max concurrent requests
    max metrics/request
    max new series/tenant/window
    max attribute count
    max attribute name/value length
    max buffered bytes
```

If the deployment cannot reliably discover replica count, expose `INGESTOR_QUOTA_DIVISOR` and clearly label the result as approximate. A later memberlist-based replica count could improve this, but adding etcd/Consul/Redis merely to make a portfolio quota exact is not justified.

Cardinality should be controlled on **new series creation**, not by randomly dropping samples from already admitted series. VictoriaMetrics' `vmagent` applies hourly/daily unique-series caps and continues to expose limiter metrics; its documentation explicitly describes such limits as approximate. citeturn405469search6

For this repository, define:

```text
series_fingerprint =
  hash(
    tenant_id,
    metric_name,
    sorted(resource attributes),
    sorted(point attributes),
    instrument type
  )
```

Maintain a bounded per-tenant active-series registry over a configured TTL. Existing fingerprints remain admissible. Once the tenant has reached its active-series cap, unseen fingerprints receive `429` or OTLP partial rejection while existing series continue. Record `cardinality_rejected_total{tenant,reason}` without placing raw unbounded attribute values in Prometheus labels.

The alternatives are:

| Quota design | Quality | Complexity | Recommendation |
|---|---|---|---|
| Current per-replica quota | Can overshoot by approximately replica count. | Very low. | Insufficient once replicas >1. |
| Global/N local quota | Approximate; fairness depends on request distribution. | Low. | **MVP.** |
| Central Redis token bucket | Stronger instantaneous global control. | New stateful dependency. | Reject for MVP. |
| Kafka-backed quota coordinator | Interesting but complex and latency-sensitive. | High. | Reject as distraction. |
| Strict tenant-isolated Kafka topics/CH databases | Strong isolation but operational explosion. | Very high. | Reject. |

Authorization needs similar honesty. The repository authenticates tenant identity at ingress but installs no ClickHouse row policy; it says query isolation must be supplied by the consuming application or a separately configured ClickHouse user/policy. citeturn781212view0 For an MVP, keep ClickHouse private, enforce tenant identity in the query API, and add scopes to API-key metadata (`ingest`, `query`, possibly `admin`). A ClickHouse row policy can be defense in depth later. Do not claim strong noisy-neighbor isolation while Kafka and ClickHouse remain shared single clusters: the realistic goal is **bounded interference**, not hard multi-tenant resource isolation.

## Event time, replay-safe anomaly detection, SLOs, and incident evidence

The current EWMA and rolling Z-score implementation is useful but its state model is processing-time oriented: state lives in memory and disappears on restart/rebalance. citeturn781212view0 A stronger v2 should make analysis explicitly event-time based.

Flink's Kafka source is a useful conceptual reference: it generates per-partition watermarks and derives the source watermark as the minimum across active partitions; idle partitions require special treatment or the watermark stalls. citeturn537446search3 There is no need to install Flink to use that idea.

A lightweight processor watermark can be:

\[
W_p = \maxEventTime_p - L
\]

\[
W = \min_{p \in active}(W_p)
\]

where \(L\) is configured allowed lateness. Partitions with no records for an idle timeout are temporarily excluded from the minimum. To improve determinism, the producer should key records by `(tenant_id, series_fingerprint)` so one series consistently maps to one Kafka partition; this is a **proposed change**, not an observed current property.

Per-series events stay in a bounded min-heap until they are at or behind the watermark:

```text
arrival order:
t=100, t=106, t=103, t=110

allowed lateness = 5

max seen = 110
watermark = 105

detector consumes deterministically:
100 -> 103
106 and 110 remain pending
```

Events that arrive later than the accepted horizon are still written to the canonical ledger but are marked `late_beyond_online_horizon`. They should not silently rewrite already emitted online detector state. An offline rebuild may incorporate them into a **new analysis revision**.

This yields a much stronger contract:

> `Analysis(series, detector_version, analysis_revision)` is a deterministic function of the canonical events sorted by `(event_time,event_id)` within the declared lateness/rebuild policy.

State can then be made recoverable without deploying RocksDB or Kafka Streams. Persist periodic detector snapshots containing:

```text
series_fingerprint
detector_version
last_event_time
source/canonical high-water mark
EWMA state
MAD window summary / buffer
seasonal baseline state
change-point state
snapshot checksum
```

On restart, load the latest compatible snapshot and replay canonical events after the snapshot high-water mark. If no snapshot exists, replay a bounded warm-up horizon. Kafka Streams demonstrates the more elaborate alternative—local state stores plus changelog restoration and EOS transactions—but adopting that framework would require replacing the Rust processor and would still not make ClickHouse part of Kafka's transaction. citeturn537446search5

### Detector suite

The detector portfolio should remain explainable. A good minimum is **robust residual + EWMA + one online change-point statistic**, rather than adding a machine-learning dependency.

For a value \(x_t\), a configured seasonal period \(P\) can use a causal median baseline:

\[
b_t = \mathrm{median}(x_{t-P},x_{t-2P},...,x_{t-kP})
\]

and residual \(r_t=x_t-b_t\). Robust scale is:

\[
MAD_t=\mathrm{median}\left(|r_i-\mathrm{median}(r)|\right)
\]

\[
z^{MAD}_t =
  \frac{0.6745(r_t-\mathrm{median}(r))}
       {\max(MAD_t,\epsilon)}
\]

EWMA retains the simple level-shift signal already familiar in the repository:

\[
m_t=\alpha x_t+(1-\alpha)m_{t-1}
\]

A Page-Hinkley/CUSUM-style running statistic can then identify sustained mean shifts rather than isolated spikes:

\[
S_t^+ = \max(0,S_{t-1}^+ + z_t-\delta)
\]

with a declared threshold \(h\). An emitted anomaly explanation can contain:

```json
{
  "detector_version": "robust-v1",
  "seasonal_baseline": 42.3,
  "residual": 19.7,
  "mad": 2.1,
  "robust_z": 6.27,
  "ewma": 44.8,
  "change_score": 11.4,
  "thresholds": {
    "robust_z": 4.5,
    "change_score": 10.0
  },
  "analysis_revision": "..."
}
```

That is more defensible than a black-box detector because an interviewer can reproduce every score.

Evaluation should use at least two public sources rather than cherry-pick a single benchmark. NAB contains 58 timestamped univariate series with real and artificial data and a scoring scheme designed for streaming anomaly detection. citeturn537446search6turn537446search8 The UCR time-series anomaly collection is useful as a second source because it was created in response to methodological problems in anomaly-detection benchmarking and provides separate anomaly-location tasks. citeturn537446search7

The evaluation protocol should be predeclared:

```text
1. chronological split only; never randomize future into training
2. tune hyperparameters only on training/calibration data
3. freeze detector config before test
4. preserve original timestamps/order
5. inject no synthetic labels into primary benchmark results
6. report:
   - event/window precision
   - event/window recall
   - F1
   - false alerts per day
   - detection delay distribution
   - NAB score on NAB
7. report each dataset separately and aggregate by series, not by raw point count
8. bootstrap series to provide uncertainty intervals
9. retain config, git SHA, dataset checksum, and result JSON
```

A reproducible CLI could be:

```bash
cargo run --release --bin detector-eval -- \
  --dataset datasets/nab \
  --config configs/detectors/robust-v1.toml \
  --seed 1 \
  --output bench/detectors/nab-robust-v1.json
```

Until those commands have actually been run, the report should call all accuracy numbers **targets**, not results. The existing repository itself appropriately distinguishes its laptop throughput experiments from production capacity. citeturn781212view0

### SLO mathematics and incident correlation

SLO alerts should be evidence-based rather than anomaly-score based. For an SLO target \(S\), the budget fraction is \(B=1-S\). If observed bad-event ratio is \(e\), burn rate is:

\[
r = \frac{e}{1-S}
\]

The fraction of a period's error budget spent over a window of duration \(w\), for SLO period \(T\), is:

\[
budget\_spent = r\frac{w}{T}
\]

Google's SRE guidance recommends multi-window, multi-burn-rate alerting so a long window supplies confidence and a short window confirms the burn is still active; it gives 1:12 as a practical short-to-long window relationship. citeturn469362search6turn469362search7

For a 30-day objective, a useful initial policy is the established 14.4×/6× pattern:

```text
PAGE if:
  (burn_1h  > 14.4 AND burn_5m  > 14.4)
  OR
  (burn_6h  > 6    AND burn_30m > 6)
```

because \(14.4\times1/720=2\%\) of a 30-day budget and \(6\times6/720=5\%\). Those numbers should live in configuration with the derivation beside them, not as unexplained magic constants. The SRE guidance also notes that low-traffic services need special handling because one failure can imply an enormous instantaneous burn rate. citeturn469362search7

Incident correlation should be framed as **ranked evidence**, not automated causal attribution. A service dependency graph can be constructed from trace client/server or producer/consumer relationships. The OpenTelemetry Collector's service-graph connector follows exactly this pattern and notes an important limitation: both sides of a request must reach the same stateful pairing instance or the graph is incomplete. citeturn469362search0

A lightweight correlation score can be:

\[
score(A,B)=
w_d D(A,B)+
w_t e^{-|\Delta t|/\tau}+
w_a J(attributes_A,attributes_B)+
w_c C(A,B)
\]

where \(D\) is an observed dependency edge, the exponential term is temporal proximity, \(J\) is bounded attribute overlap, and \(C\) represents known common-change evidence such as a deployment ID. The UI/API should return the component scores:

```text
candidate: checkout -> payment
score: 0.78
evidence:
  dependency edge confidence       0.95
  anomaly onset delta              18 s
  shared deployment revision       none
  overlapping region/env labels    1.0
uncertainty:
  12% of trace edge pairs unpaired
```

That is evidence-based correlation. It is not “root-cause detection.”

## OpenTelemetry compatibility and lessons from adjacent systems

Adding OTLP metrics is worthwhile only if the data model is preserved accurately. OpenTelemetry distinguishes Gauge, Sum, Histogram, and ExponentialHistogram, and Sum/Histogram types can use cumulative or delta aggregation temporality. Each point has `TimeUnixNano`, while `StartTimeUnixNano` is strongly recommended for additive types because it establishes unbroken sequences, gaps, and resets. citeturn405469search8

A scalar schema of `(name,value,timestamp,tags)` cannot faithfully represent those semantics. The canonical event contract therefore needs at least:

```text
metric_kind
monotonic            // for sums
aggregation_temporality
start_time_unix_nano
time_unix_nano

number value
or

histogram:
  count
  sum
  explicit_bounds[]
  bucket_counts[]
  min/max when supplied

or

exponential_histogram:
  scale
  zero_count
  positive buckets
  negative buckets
```

Counter conversion must not destructively overwrite the original OTLP point. For a cumulative monotonic sum, a changed `StartTimeUnixNano` or sequence discontinuity indicates a new accumulation sequence; a raw decrease also requires reset-aware interpretation. Delta sums are already interval contributions. The original point should stay in the canonical ledger, while any derived rate/delta becomes a versioned projection. OpenTelemetry explicitly warns that missing initial reset information can make a consumer overcount a cumulative stream. citeturn405469search8

Partial success is another important protocol edge. OTLP/HTTP returns **HTTP 200 both for full and partial success**; partial success is communicated in `partial_success.rejected_data_points`. A future OTLP endpoint must therefore never equate HTTP 200 with “every point persisted.” citeturn405469search9

The useful concepts from adjacent systems are narrower than adopting those systems wholesale:

| System | Principle worth borrowing | Why not adopt wholesale here |
|---|---|---|
| **Apache Flink** | Source-position + state checkpoints; watermarks; explicit distinction between logical exactly-once state and physical replay. citeturn537446search0turn537446search3 | JVM cluster, checkpoint/state backend, deployment complexity disproportionate to a single-developer portfolio pipeline. |
| **Kafka Streams** | Partition-keyed state, changelogs, `exactly_once_v2` for Kafka state/output. citeturn537446search5 | Would replace the Rust processor and still cannot transact ClickHouse with Kafka. |
| **OpenTelemetry Collector** | Protocol semantics, bounded queues/memory protection, trace-derived service graph ideas. citeturn469362search0turn469362search1 | Use as an interoperable edge option, not the core architecture; otherwise much custom work simply moves into Collector components. |
| **ClickHouse** | Immutable MergeTree storage, query-time `FINAL` when needed, explicit rebuilds/refreshable-view concepts. citeturn592998search0turn592998search1 | Already core; the important change is using its semantics correctly for retries and recomputation. |
| **Prometheus / Google SRE** | Explicit good/bad-event ratios and multi-window burn-rate alerts. citeturn469362search6turn469362search7 | Prometheus should remain system monitoring/SLO evaluation, not replace the event ledger. |
| **Grafana Mimir** | Cluster-scaled local tenant limits. citeturn405469search4 | Full distributed TSDB is unnecessary beside ClickHouse. |
| **VictoriaMetrics** | Bound new-series cardinality and expose limiter telemetry. citeturn405469search6 | Adding a second metrics database provides little value to this project. |
| **Vector** | Byte/event/time batch bounds, backpressure, downstream-feedback concurrency. citeturn405469search0turn405469search1 | The pipeline already has Kafka buffering and a custom Rust processor; adopting Vector would obscure rather than showcase the relevant implementation. |

The resulting architecture remains intentionally small: two application binaries, Kafka, ClickHouse, and Prometheus/Grafana for operational visibility.

## Implementation sequence, failure validation, and measurable acceptance gates

The work should be staged so each step leaves the repository demonstrably better and independently testable.

**MVP scope:** logical event identity; immutable attempt ledger; canonical rebuild; replay-safe authoritative rollup; byte-bounded processor; corrected ambiguous-ack semantics and chaos tests. The detector can initially remain functionally unchanged but its output should no longer be considered authoritative during replays until the later state-reconstruction phase.

**Explicit MVP non-goals:** Flink or Kafka Streams migration; strict distributed transactions between Kafka and ClickHouse; globally exact tenant rate limiting; automatic root-cause diagnosis; generic logs/traces platform; dynamic ML training; deep-learning anomaly detection; paid infrastructure; runtime LLM calls.

The implementation order should be:

```text
Stage A — identity and contracts
  MetricEnvelope v2
  event_id
  payload_hash
  schema_version
  topic_generation_id
  legacy migration path

Stage B — durable replay semantics
  metric_attempts_v2
  duplicate_conflicts
  canonicalizer
  rebuild_manifest
  canonical metric_events_v2

Stage C — authoritative aggregation
  hourly/day v2 rebuilds
  semantic checksums
  old-vs-new comparison harness
  remove correctness dependency on incremental MVs

Stage D — resource controller
  batch_bytes
  max_event_bytes
  batch_age
  lag/latency feedback
  retry-budget telemetry

Stage E — event-time analytics
  series partition key
  watermark/reorder buffer
  detector snapshots/reconstruction
  algorithm_version + analysis_revision

Stage F — richer analytics
  MAD/seasonal/change-point detector
  NAB + UCR evaluation
  SLO evaluator
  evidence graph correlation
  OTLP full metric semantics
```

The benchmark suite should compare each stage against the existing repository baseline rather than present isolated numbers. The repository currently reports laptop tests at 2,000–6,000 metrics/s, estimates the processor's sustainable range around 3,200–3,500 rows/s on that machine, and explicitly states that these are not production capacity figures. citeturn781212view0 Those checked-in results are useful historical baselines but must not be represented as measurements from this research investigation.

A reproducible benchmark matrix is:

| Experiment | Independent variable | Required outputs |
|---|---|---|
| Baseline throughput | rate = 2k, 3k, 3.5k, 4k, 6k events/s | accepted, canonical persisted, lag growth, drain time, CPU, RSS, CH p50/p95/p99 latency |
| Payload-size stress | 1 KiB → max event size | RSS, batch bytes, write latency, rejection count |
| ClickHouse slowdown | artificial latency or paused container | maximum buffered bytes, Kafka lag, recovery time, retries |
| Ambiguous acknowledgement | proxy/reset connection after request delivery | physical attempts vs canonical count |
| Processor SIGKILL | failpoint before commit | replay count, canonical count, rollup equality |
| Rebalance storm | repeatedly scale processor 1↔N | duplicate attempts, lost canonical IDs, commit errors |
| Topic recreation test | recreate topic with reset offsets | provenance collision count must be zero |
| Tenant noise | one tenant sends high rate/high cardinality | good-tenant acceptance latency and quota behavior |
| Late-event test | permute events within/beyond lateness | online revision behavior and offline deterministic result |
| Detector replay | crash/reconstruct at every N events | identical final detector state/checksum |
| Historical rebuild | same input twice | identical semantic checksum |

Suggested commands can remain simple and use the repository's existing tooling:

```bash
make dev
make integration-test

PROCESSOR_FAILPOINT=after_write_before_commit make chaos-kill9

# proposed
make test-replay-identity
make test-ambiguous-clickhouse-ack
make test-rebalance-storm
make test-topic-generation
make bench-v2
make detector-eval
make rebuild-determinism
```

For ambiguous ClickHouse acknowledgement specifically, Docker pause alone is not enough. Put a small TCP/HTTP fault proxy between processor and ClickHouse that can deliver the insert request and then drop the response connection. The test should intentionally create the state “client does not know whether server committed.” Pass criteria are based on canonical effects, not on the absence of physical duplicates.

The proposed acceptance gates are:

| Gate | Proposed pass condition |
|---|---|
| Loss safety | Every Kafka record acknowledged by the ingestor and retained long enough for processing appears as either a canonical event or an explicit permanent-rejection record. |
| Replay idempotency | Across kill-after-write, timeout, and commit uncertainty tests, logical event and authoritative rollup counts match a clean reference run. |
| Conflict semantics | Same `event_id` + different immutable payload always increments a conflict metric/table and never silently overwrites. |
| Deterministic rebuild | Identical input cutoff + versions → identical semantic output checksum on repeated runs. |
| Memory bound | Processor RSS does not grow proportionally with Kafka backlog; in-memory event bytes remain below the configured hard buffer plus documented runtime overhead. |
| Backpressure | ClickHouse outage increases Kafka lag rather than unbounded processor memory. |
| Recovery | When ClickHouse recovers, lag eventually decreases without operator intervention or skipped source offsets. |
| Rebalance safety | No partition's Kafka committed offset advances beyond its contiguous durable frontier during repeated cooperative rebalances. |
| Tenant protection | A quota/cardinality-abusive tenant cannot cause another tenant to exceed the declared latency/error target solely through ingestor memory exhaustion; shared Kafka/CH saturation remains explicitly outside hard-isolation guarantees. |
| Detector reproducibility | Restart/rebalance/replay yields identical detector state and alert IDs for the same canonical sequence, detector version, and analysis revision. |
| OTLP correctness | Delta/cumulative temporality, counter resets, histogram structures, and partial-success rejected counts survive round-trip contract tests. |
| Anomaly evaluation | Fixed benchmark configuration produces versioned NAB/UCR result artifacts reporting precision, recall, false-alert rate, and detection delay; no unrun accuracy claim enters README. |

The strongest portfolio narrative is consequently not “I built another Datadog.” It is:

> **A small Kafka–ClickHouse observability pipeline was evolved from basic at-least-once ingestion into a replay-deterministic system whose logical identity, aggregate reconstruction, resource control, and stateful analytics remain explainable under ambiguous acknowledgements, crashes, rebalances, late data, and historical backfill.**

That claim is technically supportable by the architecture above and, unlike a broad platform-completeness claim, can be demonstrated with deterministic failure injection and checked artifacts.