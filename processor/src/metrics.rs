// Prometheus metrics for the Rust processor.

use once_cell::sync::Lazy;
use prometheus::{
    register_counter, register_counter_vec, register_gauge, register_gauge_vec, register_histogram,
    Counter, CounterVec, Gauge, GaugeVec, Histogram,
};

pub static MESSAGES_CONSUMED: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "processor_messages_consumed_total",
        "Total Kafka messages consumed by the processor",
        &["partition"]
    )
    .unwrap()
});

pub static ANOMALIES_DETECTED: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "processor_anomalies_detected_total",
        "Total anomalies detected by the processor",
        // Never label by metric name: names are client-controlled, so a
        // label per name is an unbounded Prometheus series count.
        &["detector", "severity"]
    )
    .unwrap()
});

pub static PROCESSING_LATENCY: Lazy<Histogram> = Lazy::new(|| {
    register_histogram!(
        "processor_processing_latency_seconds",
        "Time to process a single message",
        vec![0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1]
    )
    .unwrap()
});

pub static CLICKHOUSE_WRITE_DURATION: Lazy<Histogram> = Lazy::new(|| {
    register_histogram!(
        "processor_clickhouse_write_duration_seconds",
        "Time to write a batch to ClickHouse",
        vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]
    )
    .unwrap()
});

pub static CLICKHOUSE_BATCH_SIZE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_clickhouse_batch_size",
        "Size of the last ClickHouse batch insert"
    )
    .unwrap()
});

pub static CLICKHOUSE_WRITE_ERRORS: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_clickhouse_write_errors_total",
        "Total ClickHouse write failures"
    )
    .unwrap()
});

pub static DLQ_MESSAGES: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "processor_dlq_messages_total",
        "Total messages sent to dead-letter queue",
        &["reason"]
    )
    .unwrap()
});

pub static ALERTS_FIRED: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_alerts_fired_total",
        "Total alerts published to alerts.fired topic"
    )
    .unwrap()
});

pub static ROWS_COMMITTED: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_rows_committed_total",
        "Total metric rows durably written and offsets committed"
    )
    .unwrap()
});

pub static CIRCUIT_STATE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_circuit_breaker_state",
        "Circuit breaker state: 0=closed, 1=open, 2=half_open"
    )
    .unwrap()
});

pub static FANOUT_ERRORS: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_fanout_errors_total",
        "Total errors publishing anomaly alerts"
    )
    .unwrap()
});

pub static DETECTOR_EVICTIONS: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_detector_evictions_total",
        "Total detector state evictions from LRU cache"
    )
    .unwrap()
});

pub static DETECTOR_SERIES_TRACKED: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_detector_series_tracked",
        "Number of distinct metric series with active detector state"
    )
    .unwrap()
});

pub static DETECTOR_SERIES_CAPACITY: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_detector_series_capacity",
        "Configured maximum number of detector series held in the LRU cache"
    )
    .unwrap()
});

pub static NON_FINITE_VALUES: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_non_finite_values_total",
        "Total NaN or Inf values rejected by detectors"
    )
    .unwrap()
});

pub static CLICKHOUSE_TIMEOUTS: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_clickhouse_timeouts_total",
        "ClickHouse requests abandoned after the request timeout"
    )
    .unwrap()
});

/// Ingest-to-durable freshness. Measured from the Kafka record's CreateTime
/// (stamped by the ingestor's producer when it accepted the request) to the
/// moment the covering offset commit succeeded. This measures the
/// commit boundary for each eligible disposition, including acknowledged DLQ.
pub static END_TO_END_LAG: Lazy<Histogram> = Lazy::new(|| {
    register_histogram!(
        "pipeline_end_to_end_lag_seconds",
        "Seconds from Kafka record timestamp to successful commit after durable storage or DLQ acknowledgement",
        vec![0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0, 900.0, 3600.0]
    )
    .unwrap()
});

/// Age of the oldest record in the most recent committed flush. A gauge, so
/// a stalled pipeline is visible as a value rather than as missing samples.
pub static OLDEST_COMMITTED_AGE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "pipeline_oldest_committed_record_age_seconds",
        "Age of the oldest record in the last committed flush"
    )
    .unwrap()
});

pub static LAST_COMMIT_TIMESTAMP: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_last_commit_timestamp_seconds",
        "Unix time of the last successful offset commit"
    )
    .unwrap()
});

pub static REBALANCE_EVENTS: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "processor_rebalance_events_total",
        "Consumer group rebalance callbacks observed",
        &["kind"]
    )
    .unwrap()
});

pub static REVOKED_RECORDS_DROPPED: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_revoked_records_dropped_total",
        "Uncommitted buffered records released because their partition was revoked (the new owner replays them)"
    )
    .unwrap()
});

pub static ASSIGNED_PARTITIONS: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_assigned_partitions",
        "Partitions currently assigned to this processor instance"
    )
    .unwrap()
});

// M2A-1: fixed role/category labels only. Queue gauges are meaningful only
// when available=1 and time()-sample_unix_seconds is within the documented
// 30-second freshness window. They are queue occupancy, not native RSS.
pub static NATIVE_QUEUE_BYTES: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_native_queue_bytes",
        "Observed librdkafka queue bytes (not total native memory)",
        &["role"]
    )
    .unwrap()
});
pub static NATIVE_QUEUE_RECORDS: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_native_queue_records",
        "Observed librdkafka queued messages",
        &["role"]
    )
    .unwrap()
});
pub static NATIVE_QUEUE_AVAILABLE: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_native_queue_sample_available",
        "1 only after a valid librdkafka statistics sample",
        &["role"]
    )
    .unwrap()
});
pub static NATIVE_QUEUE_SAMPLE_UNIX_SECONDS: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_native_queue_sample_unix_seconds",
        "Original librdkafka statistics generation time in Unix seconds",
        &["role"]
    )
    .unwrap()
});
pub static NATIVE_QUEUE_CALLBACK_UNIX_SECONDS: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_native_queue_callback_unix_seconds",
        "Wall-clock receipt time of the last valid librdkafka statistics callback",
        &["role"]
    )
    .unwrap()
});
pub static NATIVE_QUEUE_CALLBACK_DELAY_SECONDS: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_native_queue_callback_delay_seconds",
        "Elapsed wall-clock seconds from statistics generation to callback receipt",
        &["role"]
    )
    .unwrap()
});
pub static NATIVE_STATS_ERRORS: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "processor_native_stats_errors_total",
        "Missing or invalid native statistics samples",
        &["role"]
    )
    .unwrap()
});
pub static NATIVE_FETCH_PARTITIONS: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_native_fetch_partitions",
        "Partitions present in the last consumer statistics sample"
    )
    .unwrap()
});
pub static NATIVE_ACTIVE_FETCH_PARTITIONS: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_native_active_fetch_partitions",
        "Partitions reported by librdkafka with active fetch state"
    )
    .unwrap()
});
pub static NATIVE_MAX_PARTITION_FETCH_BYTES: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_native_max_partition_fetch_bytes",
        "Largest observed partition fetch queue in bytes"
    )
    .unwrap()
});
pub static NATIVE_PRODUCER_QUEUE_LIMIT_BYTES: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_native_producer_queue_limit_bytes",
        "Producer queue byte limit reported by librdkafka",
        &["role"]
    )
    .unwrap()
});
pub static OWNED_ESTIMATE_BYTES: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_owned_estimate_bytes",
        "Sampled application-owned allocation estimate; not RSS",
        &["category"]
    )
    .unwrap()
});
pub static OWNED_ESTIMATE_AVAILABLE: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_owned_estimate_available",
        "1 when the checked application estimate is available",
        &["category"]
    )
    .unwrap()
});
pub static OWNED_ESTIMATE_PEAK_BYTES: Lazy<GaugeVec> = Lazy::new(|| {
    register_gauge_vec!(
        "processor_owned_estimate_peak_bytes",
        "Process-lifetime maximum valid owned-allocation estimate",
        &["category"]
    )
    .unwrap()
});
pub static OWNED_ESTIMATE_SAMPLES: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "processor_owned_estimate_samples_total",
        "Valid owned-allocation observations since process start",
        &["category"]
    )
    .unwrap()
});
pub static LOGICAL_BUFFERED_PAYLOAD_BYTES: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_logical_buffered_payload_bytes",
        "Logical original-payload bytes retained in batches"
    )
    .unwrap()
});
pub static LOGICAL_BUFFERED_PAYLOAD_PEAK_BYTES: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_logical_buffered_payload_peak_bytes",
        "Process-lifetime maximum original-payload bytes retained in batches"
    )
    .unwrap()
});
pub static CLICKHOUSE_INFLIGHT_REQUESTS: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_clickhouse_inflight_requests",
        "Active bounded ClickHouse write round-trips"
    )
    .unwrap()
});
pub static CLICKHOUSE_PEAK_INFLIGHT_REQUESTS: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_clickhouse_peak_inflight_requests",
        "Process-lifetime peak bounded ClickHouse write concurrency"
    )
    .unwrap()
});
pub static CLICKHOUSE_REQUESTS_STARTED: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_clickhouse_requests_started_total",
        "Bounded ClickHouse write round-trips started"
    )
    .unwrap()
});
pub static CLICKHOUSE_REQUEST_FAILURES: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_clickhouse_request_failures_total",
        "Bounded ClickHouse write round-trips returning an error or timing out"
    )
    .unwrap()
});

/// Initialize all metrics (force lazy static evaluation).
pub fn init() {
    Lazy::force(&RSS_SAMPLE_TIMESTAMP);
    Lazy::force(&DISPOSITION_TIMESTAMP_EXCLUDED);
    Lazy::force(&FLUSH_DEADLINES);
    Lazy::force(&LEDGER_WRITE_DURATION);
    Lazy::force(&DLQ_SEND_FAILURES);
    Lazy::force(&KAFKA_GROUP_READY);
    Lazy::force(&OFFSET_COMMIT_FAILURES);
    Lazy::force(&SOURCE_RECORDS_COMMITTED);
    Lazy::force(&COMMITTED_BATCH_RECORDS);
    Lazy::force(&BUFFERED_RECORDS);
    Lazy::force(&RSS_AVAILABLE);
    Lazy::force(&RSS_BYTES);
    Lazy::force(&MEMORY_PRESSURE);
    Lazy::force(&BACKPRESSURE_ACTIVE);
    Lazy::force(&FLUSH_FAILURES);
    Lazy::force(&CONSUMER_LAG);
    Lazy::force(&CONSUMER_LAG_AVAILABLE);
    Lazy::force(&CLICKHOUSE_WRITE_RETRIES);
    for action in ["pause", "resume"] {
        BACKPRESSURE_TRANSITIONS.with_label_values(&[action]);
    }
    Lazy::force(&MESSAGES_CONSUMED);
    Lazy::force(&ANOMALIES_DETECTED);
    Lazy::force(&PROCESSING_LATENCY);
    Lazy::force(&CLICKHOUSE_WRITE_DURATION);
    Lazy::force(&CLICKHOUSE_BATCH_SIZE);
    Lazy::force(&CLICKHOUSE_WRITE_ERRORS);
    Lazy::force(&DLQ_MESSAGES);
    Lazy::force(&ALERTS_FIRED);
    Lazy::force(&ROWS_COMMITTED);
    Lazy::force(&CIRCUIT_STATE);
    Lazy::force(&FANOUT_ERRORS);
    Lazy::force(&DETECTOR_EVICTIONS);
    Lazy::force(&DETECTOR_SERIES_TRACKED);
    Lazy::force(&DETECTOR_SERIES_CAPACITY);
    Lazy::force(&NON_FINITE_VALUES);
    Lazy::force(&CLICKHOUSE_TIMEOUTS);
    Lazy::force(&END_TO_END_LAG);
    Lazy::force(&OLDEST_COMMITTED_AGE);
    Lazy::force(&LAST_COMMIT_TIMESTAMP);
    Lazy::force(&REBALANCE_EVENTS);
    Lazy::force(&REVOKED_RECORDS_DROPPED);
    Lazy::force(&ASSIGNED_PARTITIONS);
    Lazy::force(&NATIVE_QUEUE_BYTES);
    Lazy::force(&NATIVE_QUEUE_RECORDS);
    Lazy::force(&NATIVE_QUEUE_AVAILABLE);
    Lazy::force(&NATIVE_QUEUE_SAMPLE_UNIX_SECONDS);
    Lazy::force(&NATIVE_QUEUE_CALLBACK_UNIX_SECONDS);
    Lazy::force(&NATIVE_QUEUE_CALLBACK_DELAY_SECONDS);
    Lazy::force(&NATIVE_STATS_ERRORS);
    Lazy::force(&NATIVE_FETCH_PARTITIONS);
    Lazy::force(&NATIVE_ACTIVE_FETCH_PARTITIONS);
    Lazy::force(&NATIVE_MAX_PARTITION_FETCH_BYTES);
    Lazy::force(&NATIVE_PRODUCER_QUEUE_LIMIT_BYTES);
    Lazy::force(&OWNED_ESTIMATE_BYTES);
    Lazy::force(&OWNED_ESTIMATE_AVAILABLE);
    Lazy::force(&OWNED_ESTIMATE_PEAK_BYTES);
    Lazy::force(&OWNED_ESTIMATE_SAMPLES);
    Lazy::force(&LOGICAL_BUFFERED_PAYLOAD_BYTES);
    Lazy::force(&LOGICAL_BUFFERED_PAYLOAD_PEAK_BYTES);
    Lazy::force(&CLICKHOUSE_INFLIGHT_REQUESTS);
    Lazy::force(&CLICKHOUSE_PEAK_INFLIGHT_REQUESTS);
    Lazy::force(&CLICKHOUSE_REQUESTS_STARTED);
    Lazy::force(&CLICKHOUSE_REQUEST_FAILURES);
    for role in ["consumer", "alerts", "dlq"] {
        NATIVE_QUEUE_AVAILABLE.with_label_values(&[role]).set(0.0);
    }
}

pub static SOURCE_RECORDS_COMMITTED: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_source_records_committed_total",
        "Kafka records covered by successful commits after durable disposition"
    )
    .unwrap()
});
pub static COMMITTED_BATCH_RECORDS: Lazy<Histogram> = Lazy::new(|| {
    register_histogram!(
        "processor_committed_batch_records",
        "Source records per successfully committed batch",
        vec![1.0, 8.0, 32.0, 128.0, 512.0, 1024.0, 4096.0, 16384.0, 65536.0]
    )
    .unwrap()
});
pub static BUFFERED_RECORDS: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_buffered_records",
        "Buffered uncommitted Kafka source records"
    )
    .unwrap()
});
pub static ADAPTIVE_ENABLED: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_adaptive_enabled",
        "Whether adaptive batching is enabled"
    )
    .unwrap()
});
pub static BATCH_TARGET: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_batch_target_records",
        "Current record count that triggers a flush"
    )
    .unwrap()
});
pub static RSS_AVAILABLE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_rss_sample_available",
        "Whether the latest adaptive Linux RSS observation is available"
    )
    .unwrap()
});
pub static RSS_BYTES: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_sampled_rss_bytes",
        "Most recent available adaptive process RSS sample"
    )
    .unwrap()
});
pub static MEMORY_PRESSURE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!("processor_memory_pressure", "Adaptive RSS pressure latch").unwrap()
});
pub static BACKPRESSURE_ACTIVE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_backpressure_active",
        "Pause requested for the consumer assignment"
    )
    .unwrap()
});
pub static BACKPRESSURE_TRANSITIONS: Lazy<CounterVec> = Lazy::new(|| {
    register_counter_vec!(
        "processor_backpressure_transitions_total",
        "Consumer assignment pause or resume transitions",
        &["action"]
    )
    .unwrap()
});
pub static FLUSH_FAILURES: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_flush_failures_total",
        "Flush attempts failing before successful offset commit"
    )
    .unwrap()
});

pub static CONSUMER_LAG: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_consumer_lag_records",
        "Committed-offset lag across active local fetch partitions"
    )
    .unwrap()
});
pub static CONSUMER_LAG_AVAILABLE: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_consumer_lag_available",
        "Whether all active local fetch partitions reported committed-offset lag"
    )
    .unwrap()
});
pub static CLICKHOUSE_WRITE_RETRIES: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_clickhouse_write_retries_total",
        "ClickHouse write retries scheduled after a failed request"
    )
    .unwrap()
});

pub static KAFKA_GROUP_READY: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_kafka_group_ready",
        "Kafka group assignment observed since startup or last rebalance error"
    )
    .unwrap()
});
pub static OFFSET_COMMIT_FAILURES: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_offset_commit_failures_total",
        "Kafka synchronous offset commit errors after durable writes"
    )
    .unwrap()
});

pub static DLQ_SEND_FAILURES: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_dlq_send_failures_total",
        "DLQ Kafka delivery failures that leave offsets uncommitted"
    )
    .unwrap()
});

pub static LEDGER_WRITE_DURATION: Lazy<Histogram> = Lazy::new(|| {
    register_histogram!(
        "processor_ledger_write_duration_seconds",
        "Successful V2 attempt ledger INSERT round-trip duration",
        vec![0.005, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0]
    )
    .unwrap()
});

pub static FLUSH_DEADLINES: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
        "processor_adaptive_flush_deadlines_total",
        "Adaptive flushes cancelled after the asynchronous write deadline"
    )
    .unwrap()
});

pub static DISPOSITION_TIMESTAMP_EXCLUDED: Lazy<Counter> = Lazy::new(|| {
    register_counter!(
    "processor_disposition_timestamp_excluded_total", "Committed dispositions excluded from freshness because their timestamp is invalid or in the future"
).unwrap()
});

pub static RSS_SAMPLE_TIMESTAMP: Lazy<Gauge> = Lazy::new(|| {
    register_gauge!(
        "processor_rss_sample_timestamp_seconds",
        "Unix time of the most recent valid adaptive process RSS sample"
    )
    .unwrap()
});
