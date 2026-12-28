-- ClickHouse Schema for Observability Pipeline
-- tenant_id leads the sort key so every tenant-scoped query prunes to a contiguous range.

CREATE DATABASE IF NOT EXISTS observability;

-- M1B experimental, additive attempt ledger. Enabled for writes only with
-- PROCESSOR_EVENT_LEDGER_V2=true after migration and reconciliation. MergeTree
-- retains every accepted INSERT, including ambiguous physical retries. No TTL
-- is applied until a checkpointed retention/replay boundary is designed.
CREATE TABLE IF NOT EXISTS observability.metric_event_attempts_v2
(
    tenant_id String,
    logical_key String,
    identity_kind LowCardinality(String),
    event_id String,
    semantic_fingerprint String,
    payload_hash String,
    schema_version UInt16,
    source_topic String,
    source_generation String,
    generation_known UInt8,
    source_partition Int32,
    source_offset Int64,
    event_ts_ms Int64,
    ingestion_ts_ms Int64,
    name String,
    value Float64,
    unit String,
    host String,
    tags Map(String, String),
    payload_json String CODEC(ZSTD(3)),
    attempt_row_id UUID DEFAULT generateUUIDv4(),
    written_at DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(toDateTime(intDiv(event_ts_ms, 1000)))
ORDER BY (tenant_id, logical_key, source_topic, source_generation, source_partition, source_offset)
SETTINGS index_granularity = 8192;

-- M1C C4 additive, append-only publication storage. No legacy rollup reads
-- or processor writes are changed. Readers validate a referenced rebuild;
-- an unreferenced staged rebuild is never authoritative.
CREATE TABLE IF NOT EXISTS observability.m1c_rebuilds_v1
(
    rebuild_id String,
    snapshot_id String,
    manifest_json String,
    rows_json String,
    manifest_sha256 String,
    output_sha256 String,
    semantic_sha256 String,
    row_count UInt32
)
ENGINE = MergeTree()
ORDER BY rebuild_id;

CREATE TABLE IF NOT EXISTS observability.m1c_rows_v1
(
    rebuild_id String,
    ordinal UInt32,
    tenant_id String,
    row_json String,
    row_sha256 String
)
ENGINE = MergeTree()
ORDER BY (rebuild_id, ordinal);

CREATE TABLE IF NOT EXISTS observability.m1c_publications_v1
(
    scope_id String,
    revision UInt64,
    predecessor UInt64,
    rebuild_id String,
    publication_id String,
    kind LowCardinality(String),
    actor String,
    record_json String
)
ENGINE = MergeTree()
ORDER BY (scope_id, revision, publication_id);

-- Read-time projection sees late conflicts immediately on the next query.
-- A single hash is eligible; no insertion/merge order chooses a winner.
-- These views are NOT a materialized publication or tenant authorization API.
CREATE VIEW IF NOT EXISTS observability.metric_events_canonical_v2 AS
SELECT tenant_id, logical_key,
    min(identity_kind) AS identity_kind,
    min(event_id) AS event_id,
    min(payload_hash) AS payload_hash,
    min(schema_version) AS schema_version,
    argMin(payload_json, tuple(source_topic, source_generation, source_partition, source_offset, payload_json)) AS canonical_payload_json,
    min(event_ts_ms) AS event_ts_ms,
    min(name) AS name,
    min(value) AS value,
    min(unit) AS unit,
    min(host) AS host,
    argMin(tags, tuple(source_topic, source_generation, source_partition, source_offset, payload_json)) AS tags,
    count() AS physical_writes,
    uniqExact(tuple(source_topic, source_generation, generation_known, source_partition, source_offset)) AS source_records
FROM observability.metric_event_attempts_v2
GROUP BY tenant_id, logical_key
HAVING uniqExact(semantic_fingerprint) = 1;

CREATE VIEW IF NOT EXISTS observability.metric_event_conflicts_v2 AS
SELECT tenant_id, logical_key,
    uniqExact(semantic_fingerprint) AS variant_count,
    count() AS physical_writes,
    uniqExact(tuple(source_topic, source_generation, generation_known, source_partition, source_offset)) AS source_records
FROM observability.metric_event_attempts_v2
GROUP BY tenant_id, logical_key
HAVING variant_count > 1;

CREATE TABLE IF NOT EXISTS observability.metrics
(
    ts              DateTime64(3)          CODEC(DoubleDelta, LZ4),
    tenant_id       LowCardinality(String) CODEC(ZSTD(1)),
    name            LowCardinality(String) CODEC(ZSTD(1)),
    host            LowCardinality(String) CODEC(ZSTD(1)),
    value           Float64                CODEC(Gorilla, LZ4),
    unit            LowCardinality(String) DEFAULT '' CODEC(ZSTD(1)),
    tags            Map(String, String)    CODEC(ZSTD(1)),
    anomaly_score   Float64                DEFAULT 0.0 CODEC(Gorilla, LZ4),
    is_anomaly      UInt8                  DEFAULT 0   CODEC(T64, LZ4),
    kafka_partition UInt16                 DEFAULT 0,
    kafka_offset    UInt64                 DEFAULT 0,
    ingested_at     DateTime64(3)          DEFAULT now64(3) CODEC(DoubleDelta, LZ4)
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, name, host, ts, kafka_partition, kafka_offset)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;

-- Hourly aggregate rollup. Materialized views process inserted blocks, so a
-- replay can be counted again here even though raw metrics deduplicate at read
-- time with FINAL. Treat these rollups as at-least-once aggregates.
CREATE MATERIALIZED VIEW IF NOT EXISTS observability.metrics_hourly
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (tenant_id, name, host, hour)
TTL toDateTime(hour) + INTERVAL 400 DAY DELETE
AS SELECT
    toStartOfHour(ts) AS hour, tenant_id, name, host,
    avgState(value) AS avg_value, minState(value) AS min_value,
    maxState(value) AS max_value, countState() AS sample_count,
    quantileState(0.50)(value) AS p50_value,
    quantileState(0.95)(value) AS p95_value,
    quantileState(0.99)(value) AS p99_value
FROM observability.metrics GROUP BY hour, tenant_id, name, host;

-- Daily aggregate rollup; same replay caveat as metrics_hourly.
CREATE MATERIALIZED VIEW IF NOT EXISTS observability.metrics_daily
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (tenant_id, name, host, day)
TTL toDateTime(day) + INTERVAL 400 DAY DELETE
AS SELECT
    toStartOfDay(ts) AS day, tenant_id, name, host,
    avgState(value) AS avg_value, minState(value) AS min_value,
    maxState(value) AS max_value, countState() AS sample_count
FROM observability.metrics GROUP BY day, tenant_id, name, host;

-- Alerts table
CREATE TABLE IF NOT EXISTS observability.alerts
(
    ts            DateTime64(3)          CODEC(DoubleDelta, LZ4),
    tenant_id     LowCardinality(String) CODEC(ZSTD(1)),
    metric_name   LowCardinality(String) CODEC(ZSTD(1)),
    host          LowCardinality(String) CODEC(ZSTD(1)),
    value         Float64                CODEC(Gorilla, LZ4),
    anomaly_score Float64                CODEC(Gorilla, LZ4),
    detector_type LowCardinality(String) CODEC(ZSTD(1)),
    severity      LowCardinality(String) CODEC(ZSTD(1)),
    tags          Map(String, String)    CODEC(ZSTD(1)),
    kafka_partition UInt16,
    kafka_offset    UInt64
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, metric_name, host, ts, kafka_partition, kafka_offset)
TTL toDateTime(ts) + INTERVAL 1 YEAR DELETE
SETTINGS index_granularity = 8192;

-- DLQ events for queryable/alertable dead-letter tracking
CREATE TABLE IF NOT EXISTS observability.dlq_events
(
    ts               DateTime64(3)          CODEC(DoubleDelta, LZ4),
    reason           LowCardinality(String) CODEC(ZSTD(1)),
    detail           String                 CODEC(ZSTD(3)),
    source_partition UInt16,
    source_offset    UInt64,
    payload_sample   String                 CODEC(ZSTD(3))
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(ts)
ORDER BY (reason, ts)
TTL toDateTime(ts) + INTERVAL 30 DAY DELETE;

-- Projection for host-first access pattern (incident investigation)
-- Costs storage, saves a full partition scan on "show me everything on prod-api-07"
ALTER TABLE observability.metrics ADD PROJECTION IF NOT EXISTS by_host (
    SELECT * ORDER BY (tenant_id, host, ts)
);

-- Cardinality tracking materialized view
CREATE MATERIALIZED VIEW IF NOT EXISTS observability.cardinality_hourly
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (tenant_id, name, hour)
TTL toDateTime(hour) + INTERVAL 90 DAY DELETE
AS SELECT
    toStartOfHour(ts) AS hour, tenant_id, name,
    uniqState(host) AS hosts,
    uniqState(cityHash64(toString(tags))) AS tag_combos,
    sumState(toUInt64(length(tenant_id) + length(name) + length(host) + length(toString(tags)) + 32))
        AS estimated_payload_bytes
FROM observability.metrics GROUP BY hour, tenant_id, name;
