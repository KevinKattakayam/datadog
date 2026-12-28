//! M2A-1 observations. These are sampled owned-allocation estimates and
//! librdkafka queue occupancy, never a process-memory limit or native RSS.

use std::cell::Cell;
use std::mem::size_of;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::envelope::Envelope;
use crate::ledger::AttemptRow;
use crate::model::{Alert, AlertRow, MetricRow, ProcessedMetric, RawMetric};
use rdkafka::statistics::Statistics;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bytes(Option<u64>);

impl Bytes {
    pub fn new() -> Self {
        Self(Some(0))
    }
    pub fn add(&mut self, value: usize) {
        self.0 = self
            .0
            .and_then(|total| u64::try_from(value).ok().and_then(|n| total.checked_add(n)));
    }
    pub fn add_bytes(&mut self, value: Bytes) {
        self.0 = self
            .0
            .and_then(|total| value.0.and_then(|n| total.checked_add(n)));
    }
    pub fn value(self) -> Option<u64> {
        self.0
    }
    pub fn overflowed(self) -> Self {
        Self(None)
    }
}

pub fn vec_storage<T>(value: &Vec<T>) -> Option<usize> {
    value.capacity().checked_mul(size_of::<T>())
}

pub fn string(value: &String) -> usize {
    value.capacity()
}

pub fn string_pairs(value: &Vec<(String, String)>) -> Bytes {
    let mut out = Bytes::new();
    match vec_storage(value) {
        Some(n) => out.add(n),
        None => return Bytes(None),
    }
    for (key, val) in value {
        out.add(key.capacity());
        out.add(val.capacity());
    }
    out
}

pub fn raw_metric_heap(metric: &RawMetric) -> Bytes {
    let mut out = Bytes::new();
    for value in [&metric.name, &metric.unit, &metric.host] {
        out.add(value.capacity());
    }
    if let Some(tenant) = &metric.tenant_id {
        out.add(tenant.capacity());
    }
    if let Some(n) = metric
        .tags
        .capacity()
        .checked_mul(std::mem::size_of::<(String, String)>() + 1)
    {
        out.add(n);
    } else {
        return out.overflowed();
    }
    for (key, value) in &metric.tags {
        out.add(key.capacity());
        out.add(value.capacity());
    }
    out
}

fn string_map_heap(map: &std::collections::HashMap<String, String>) -> Bytes {
    let mut out = Bytes::new();
    if let Some(n) = map
        .capacity()
        .checked_mul(std::mem::size_of::<(String, String)>() + 1)
    {
        out.add(n);
    } else {
        return out.overflowed();
    }
    for (key, value) in map {
        out.add(key.capacity());
        out.add(value.capacity());
    }
    out
}

pub fn processed_metric_heap(metric: &ProcessedMetric) -> Bytes {
    let mut out = Bytes::new();
    for value in [
        &metric.name,
        &metric.unit,
        &metric.host,
        &metric.detector_type,
    ] {
        out.add(value.capacity());
    }
    if let Some(tenant) = &metric.tenant_id {
        out.add(tenant.capacity());
    }
    out.add_bytes(string_map_heap(&metric.tags));
    out
}

pub fn alert_heap(alert: &Alert) -> Bytes {
    let mut out = Bytes::new();
    for value in [&alert.metric_name, &alert.host, &alert.detector_type] {
        out.add(value.capacity());
    }
    if let Some(tenant) = &alert.tenant_id {
        out.add(tenant.capacity());
    }
    out.add_bytes(string_map_heap(&alert.tags));
    out
}

pub fn envelope_heap(envelope: &Envelope) -> Bytes {
    let mut out = raw_metric_heap(&envelope.metric);
    for value in [
        &envelope.event_id,
        &envelope.payload_hash,
        &envelope.identity_kind,
    ] {
        if let Some(value) = value {
            out.add(value.capacity());
        }
    }
    if let Some(source) = &envelope.source {
        out.add(source.topic.capacity());
        if let Some(generation) = &source.generation {
            out.add(generation.capacity());
        }
    }
    out
}

pub fn metric_row_heap(row: &MetricRow) -> Bytes {
    let mut out = Bytes::new();
    for value in [&row.tenant_id, &row.name, &row.host, &row.unit] {
        out.add(string(value));
    }
    out.add_bytes(string_pairs(&row.tags));
    out
}

pub fn alert_row_heap(row: &AlertRow) -> Bytes {
    let mut out = Bytes::new();
    for value in [
        &row.tenant_id,
        &row.metric_name,
        &row.host,
        &row.detector_type,
        &row.severity,
    ] {
        out.add(string(value));
    }
    out.add_bytes(string_pairs(&row.tags));
    out
}

pub fn attempt_row_heap(row: &AttemptRow) -> Bytes {
    let mut out = Bytes::new();
    for value in [
        &row.tenant_id,
        &row.logical_key,
        &row.identity_kind,
        &row.event_id,
        &row.semantic_fingerprint,
        &row.payload_hash,
        &row.source_topic,
        &row.source_generation,
        &row.name,
        &row.unit,
        &row.host,
        &row.payload_json,
    ] {
        out.add(string(value));
    }
    out.add_bytes(string_pairs(&row.tags));
    out
}

pub fn metric_rows_heap(rows: &Vec<MetricRow>) -> Bytes {
    let mut out = Bytes::new();
    match vec_storage(rows) {
        Some(n) => out.add(n),
        None => return Bytes(None),
    }
    for row in rows {
        out.add_bytes(metric_row_heap(row));
    }
    out
}

pub fn alert_rows_heap(rows: &Vec<AlertRow>) -> Bytes {
    let mut out = Bytes::new();
    match vec_storage(rows) {
        Some(n) => out.add(n),
        None => return Bytes(None),
    }
    for row in rows {
        out.add_bytes(alert_row_heap(row));
    }
    out
}

pub fn attempt_rows_heap(rows: &Vec<AttemptRow>) -> Bytes {
    let mut out = Bytes::new();
    match vec_storage(rows) {
        Some(n) => out.add(n),
        None => return Bytes(None),
    }
    for row in rows {
        out.add_bytes(attempt_row_heap(row));
    }
    out
}

pub fn metric_pairs_heap(rows: &Vec<(i32, MetricRow)>) -> Bytes {
    let mut out = Bytes::new();
    match vec_storage(rows) {
        Some(n) => out.add(n),
        None => return out.overflowed(),
    }
    for (_, row) in rows {
        out.add_bytes(metric_row_heap(row));
    }
    out
}

pub fn alert_pairs_heap(rows: &Vec<(i32, AlertRow)>) -> Bytes {
    let mut out = Bytes::new();
    match vec_storage(rows) {
        Some(n) => out.add(n),
        None => return out.overflowed(),
    }
    for (_, row) in rows {
        out.add_bytes(alert_row_heap(row));
    }
    out
}

/// Fixed-label temporary gauge. Any success, error or cancellation drops it.
pub struct TemporaryEstimate(&'static str, Cell<bool>);
pub fn record_owned_estimate(category: &'static str, bytes: Option<u64>) {
    let labels = &[category];
    let available = crate::metrics::OWNED_ESTIMATE_AVAILABLE.with_label_values(labels);
    available.set(0.0);
    if let Some(n) = bytes {
        crate::metrics::OWNED_ESTIMATE_BYTES
            .with_label_values(labels)
            .set(n as f64);
        let peak = crate::metrics::OWNED_ESTIMATE_PEAK_BYTES.with_label_values(labels);
        if n as f64 > peak.get() {
            peak.set(n as f64);
        }
        crate::metrics::OWNED_ESTIMATE_SAMPLES
            .with_label_values(labels)
            .inc();
        available.set(1.0);
    }
}
impl TemporaryEstimate {
    pub fn new(category: &'static str, bytes: Option<u64>) -> Self {
        record_owned_estimate(category, bytes);
        Self(category, Cell::new(bytes.is_some()))
    }
    pub fn update(&self, bytes: Option<u64>) {
        record_owned_estimate(self.0, bytes);
        self.1.set(bytes.is_some());
    }
}
impl Drop for TemporaryEstimate {
    fn drop(&mut self) {
        crate::metrics::OWNED_ESTIMATE_BYTES
            .with_label_values(&[self.0])
            .set(0.0);
        crate::metrics::OWNED_ESTIMATE_AVAILABLE
            .with_label_values(&[self.0])
            .set(if self.1.get() { 1.0 } else { 0.0 });
    }
}

/// Counts only active bounded write round-trips, not retry backoff or health
/// probes. RAII keeps cancellation and timeout paths balanced.
pub struct ClickHouseRequestGuard;
impl ClickHouseRequestGuard {
    pub fn new() -> Self {
        crate::metrics::CLICKHOUSE_INFLIGHT_REQUESTS.inc();
        let active = crate::metrics::CLICKHOUSE_INFLIGHT_REQUESTS.get();
        if active > crate::metrics::CLICKHOUSE_PEAK_INFLIGHT_REQUESTS.get() {
            crate::metrics::CLICKHOUSE_PEAK_INFLIGHT_REQUESTS.set(active);
        }
        crate::metrics::CLICKHOUSE_REQUESTS_STARTED.inc();
        Self
    }
}
impl Drop for ClickHouseRequestGuard {
    fn drop(&mut self) {
        crate::metrics::CLICKHOUSE_INFLIGHT_REQUESTS.dec();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeQueueSample {
    pub records: u64,
    pub bytes: u64,
    pub partitions: u64,
    pub active_fetch_partitions: u64,
    pub max_partition_bytes: u64,
    pub committed_lag: Option<u64>,
    pub configured_producer_queue_max_bytes: Option<u64>,
    pub generated_unix_seconds: u64,
    pub received_unix_seconds: u64,
    pub callback_delay_seconds: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeRole {
    Consumer,
    Alerts,
    Dlq,
}
impl NativeRole {
    fn label(self) -> &'static str {
        match self {
            Self::Consumer => "consumer",
            Self::Alerts => "alerts",
            Self::Dlq => "dlq",
        }
    }
}

impl NativeQueueSample {
    pub fn fresh_at(&self, now: u64, max_age_seconds: u64) -> bool {
        now >= self.received_unix_seconds
            && now >= self.generated_unix_seconds
            && now - self.generated_unix_seconds <= max_age_seconds
    }
}

/// The typed parser rejects missing/malformed statistics. A consumer without
/// the configured topic in its report is *unavailable*, not an empty queue.
pub fn parse_native_stats(
    raw: &[u8],
    role: NativeRole,
    topic: Option<&str>,
    now: u64,
) -> Result<NativeQueueSample, &'static str> {
    if raw.len() > 1_048_576 {
        return Err("statistics payload exceeds callback limit");
    }
    let stats: Statistics =
        serde_json::from_slice(raw).map_err(|_| "malformed librdkafka statistics")?;
    let generated = u64::try_from(stats.time).map_err(|_| "invalid statistics generation time")?;
    if generated == 0 || generated > now {
        return Err("invalid or future statistics generation time");
    }
    let callback_delay = now - generated;
    if callback_delay > 30 {
        return Err("statistics callback delayed beyond freshness window");
    }
    let (
        records,
        bytes,
        partitions,
        active_fetch_partitions,
        max_partition_bytes,
        limit,
        committed_lag,
    ) = if role == NativeRole::Consumer {
        if stats.client_type != "consumer" {
            return Err("wrong statistics client type");
        }
        let topic = stats
            .topics
            .get(topic.ok_or("missing configured topic")?)
            .ok_or("configured topic absent from statistics")?;
        let mut records = 0u64;
        let mut bytes = 0u64;
        let mut max = 0u64;
        let mut active = 0u64;
        let mut lag = Some(0u64);
        for part in topic.partitions.values() {
            let count = u64::try_from(part.fetchq_cnt).map_err(|_| "negative fetch queue count")?;
            records = records
                .checked_add(count)
                .ok_or("fetch queue count overflow")?;
            bytes = bytes
                .checked_add(part.fetchq_size)
                .ok_or("fetch queue bytes overflow")?;
            max = max.max(part.fetchq_size);
            if part.fetch_state == "active" {
                active = active
                    .checked_add(1)
                    .ok_or("active partition count overflow")?;
                lag = lag
                    .zip(u64::try_from(part.consumer_lag).ok())
                    .and_then(|(sum, value)| sum.checked_add(value));
            }
        }
        (
            records,
            bytes,
            topic.partitions.len() as u64,
            active,
            max,
            None,
            if active > 0 { lag } else { None },
        )
    } else {
        if stats.client_type != "producer" {
            return Err("wrong statistics client type");
        }
        (
            stats.msg_cnt,
            stats.msg_size,
            0,
            0,
            0,
            Some(stats.msg_size_max),
            None,
        )
    };
    Ok(NativeQueueSample {
        records,
        bytes,
        partitions,
        active_fetch_partitions,
        max_partition_bytes,
        committed_lag,
        configured_producer_queue_max_bytes: limit,
        generated_unix_seconds: generated,
        received_unix_seconds: now,
        callback_delay_seconds: callback_delay,
    })
}

pub fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Callback work is bounded: one typed decode every 10 seconds, no raw JSON
/// logging and only three fixed role labels. A failed sample invalidates the
/// prior queue gauge through `available=0`; consumers must also check age.
pub struct NativeObserver {
    role: NativeRole,
    topic: Option<String>,
}

impl NativeObserver {
    pub fn new(role: NativeRole, topic: Option<String>) -> Self {
        Self { role, topic }
    }
    pub fn observe(&self, raw: &[u8]) {
        match parse_native_stats(raw, self.role, self.topic.as_deref(), unix_seconds()) {
            Ok(sample) => {
                let labels = &[self.role.label()];
                crate::metrics::NATIVE_QUEUE_AVAILABLE
                    .with_label_values(labels)
                    .set(0.0);
                crate::metrics::NATIVE_QUEUE_RECORDS
                    .with_label_values(labels)
                    .set(sample.records as f64);
                crate::metrics::NATIVE_QUEUE_BYTES
                    .with_label_values(labels)
                    .set(sample.bytes as f64);
                crate::metrics::NATIVE_QUEUE_SAMPLE_UNIX_SECONDS
                    .with_label_values(labels)
                    .set(sample.generated_unix_seconds as f64);
                crate::metrics::NATIVE_QUEUE_CALLBACK_UNIX_SECONDS
                    .with_label_values(labels)
                    .set(sample.received_unix_seconds as f64);
                crate::metrics::NATIVE_QUEUE_CALLBACK_DELAY_SECONDS
                    .with_label_values(labels)
                    .set(sample.callback_delay_seconds as f64);
                if self.role == NativeRole::Consumer {
                    crate::metrics::CONSUMER_LAG_AVAILABLE.set(if sample.committed_lag.is_some() {
                        1.0
                    } else {
                        0.0
                    });
                    if let Some(lag) = sample.committed_lag {
                        crate::metrics::CONSUMER_LAG.set(lag as f64);
                    }
                    crate::metrics::NATIVE_FETCH_PARTITIONS.set(sample.partitions as f64);
                    crate::metrics::NATIVE_ACTIVE_FETCH_PARTITIONS
                        .set(sample.active_fetch_partitions as f64);
                    crate::metrics::NATIVE_MAX_PARTITION_FETCH_BYTES
                        .set(sample.max_partition_bytes as f64);
                } else if let Some(limit) = sample.configured_producer_queue_max_bytes {
                    crate::metrics::NATIVE_PRODUCER_QUEUE_LIMIT_BYTES
                        .with_label_values(labels)
                        .set(limit as f64);
                }
                crate::metrics::NATIVE_QUEUE_AVAILABLE
                    .with_label_values(labels)
                    .set(1.0);
            }
            Err(_) => {
                if self.role == NativeRole::Consumer {
                    crate::metrics::CONSUMER_LAG_AVAILABLE.set(0.0);
                }
                crate::metrics::NATIVE_QUEUE_AVAILABLE
                    .with_label_values(&[self.role.label()])
                    .set(0.0);
                crate::metrics::NATIVE_STATS_ERRORS
                    .with_label_values(&[self.role.label()])
                    .inc();
            }
        }
    }
}

pub struct ProducerStatsContext(pub NativeObserver);
impl rdkafka::client::ClientContext for ProducerStatsContext {
    fn stats_raw(&self, raw: &[u8]) {
        self.0.observe(raw);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::statistics::{Partition, Topic};

    #[test]
    fn checked_owned_arithmetic_and_capacity() {
        let mut bytes = Bytes::new();
        bytes.add(7);
        assert_eq!(bytes.value(), Some(7));
        bytes.add(usize::MAX);
        if usize::BITS == 64 {
            assert_eq!(bytes.value(), None);
        }
        let mut tags = Vec::with_capacity(4);
        tags.push((String::from("a"), String::from("b")));
        assert!(string_pairs(&tags).value().unwrap() >= 4 * size_of::<(String, String)>() as u64);
    }

    #[test]
    fn committed_lag_requires_all_active_partitions_to_report_offsets() {
        let mut stats = Statistics {
            client_type: "consumer".into(),
            time: 100,
            ..Default::default()
        };
        let mut topic = Topic::default();
        topic.partitions.insert(
            0,
            Partition {
                fetch_state: "active".into(),
                consumer_lag: 25,
                ..Default::default()
            },
        );
        topic.partitions.insert(
            1,
            Partition {
                fetch_state: "active".into(),
                consumer_lag: 5,
                ..Default::default()
            },
        );
        stats.topics.insert("raw".into(), topic);
        let read = |stats: &Statistics| {
            parse_native_stats(
                &serde_json::to_vec(stats).unwrap(),
                NativeRole::Consumer,
                Some("raw"),
                100,
            )
            .unwrap()
        };
        assert_eq!(read(&stats).committed_lag, Some(30));
        stats
            .topics
            .get_mut("raw")
            .unwrap()
            .partitions
            .get_mut(&1)
            .unwrap()
            .consumer_lag = -1;
        assert_eq!(read(&stats).committed_lag, None);
    }

    #[test]
    fn native_queue_sample_availability_and_freshness() {
        let mut stats = Statistics {
            client_type: "consumer".into(),
            time: 100,
            ..Default::default()
        };
        let mut topic = Topic::default();
        topic.partitions.insert(
            0,
            Partition {
                fetchq_cnt: 2,
                fetchq_size: 300,
                ..Default::default()
            },
        );
        topic.partitions.insert(
            1,
            Partition {
                fetchq_cnt: 1,
                fetchq_size: 60,
                ..Default::default()
            },
        );
        stats.topics.insert("raw".into(), topic);
        let raw = serde_json::to_vec(&stats).unwrap();
        let sample = parse_native_stats(&raw, NativeRole::Consumer, Some("raw"), 100).unwrap();
        assert_eq!(
            (sample.records, sample.bytes, sample.max_partition_bytes),
            (3, 360, 300)
        );
        assert!(sample.fresh_at(120, 20));
        assert!(!sample.fresh_at(121, 20));
        assert!(!sample.fresh_at(99, 20));
        assert!(parse_native_stats(&raw, NativeRole::Consumer, Some("other"), 100).is_err());
        assert!(parse_native_stats(b"{", NativeRole::Consumer, Some("raw"), 100).is_err());
        assert!(parse_native_stats(&raw, NativeRole::Alerts, None, 100).is_err());
        assert!(parse_native_stats(
            &vec![b' '; 1_048_577],
            NativeRole::Consumer,
            Some("raw"),
            100
        )
        .is_err());
        let mut malformed: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        malformed["topics"]["raw"]["partitions"]["0"]["fetchq_cnt"] = (-1).into();
        assert!(parse_native_stats(
            &serde_json::to_vec(&malformed).unwrap(),
            NativeRole::Consumer,
            Some("raw"),
            100
        )
        .is_err());
        let producer = Statistics {
            client_type: "producer".into(),
            time: 100,
            msg_cnt: 3,
            msg_size: 900,
            msg_size_max: 1_000_000,
            ..Default::default()
        };
        let sample = parse_native_stats(
            &serde_json::to_vec(&producer).unwrap(),
            NativeRole::Alerts,
            None,
            101,
        )
        .unwrap();
        assert_eq!(
            [
                NativeRole::Consumer.label(),
                NativeRole::Alerts.label(),
                NativeRole::Dlq.label()
            ],
            ["consumer", "alerts", "dlq"]
        );
        assert_eq!(
            (
                sample.records,
                sample.bytes,
                sample.configured_producer_queue_max_bytes
            ),
            (3, 900, Some(1_000_000))
        );
    }

    #[test]
    fn original_generation_time_survives_callback_delay_and_rejects_bad_clock() {
        let mut stats = Statistics {
            client_type: "producer".into(),
            time: 100,
            msg_cnt: 1,
            msg_size: 64,
            ..Default::default()
        };
        let raw = serde_json::to_vec(&stats).unwrap();
        let sample = parse_native_stats(&raw, NativeRole::Alerts, None, 120).unwrap();
        assert_eq!(
            (
                sample.generated_unix_seconds,
                sample.received_unix_seconds,
                sample.callback_delay_seconds
            ),
            (100, 120, 20)
        );
        assert!(sample.fresh_at(130, 30));
        assert!(!sample.fresh_at(131, 30));
        assert!(parse_native_stats(&raw, NativeRole::Alerts, None, 131).is_err());
        stats.time = 0;
        assert!(parse_native_stats(
            &serde_json::to_vec(&stats).unwrap(),
            NativeRole::Alerts,
            None,
            120
        )
        .is_err());
        stats.time = -1;
        assert!(parse_native_stats(
            &serde_json::to_vec(&stats).unwrap(),
            NativeRole::Alerts,
            None,
            120
        )
        .is_err());
        stats.time = 121;
        assert!(parse_native_stats(
            &serde_json::to_vec(&stats).unwrap(),
            NativeRole::Alerts,
            None,
            120
        )
        .is_err());
    }

    #[test]
    fn temporary_and_request_guards_clear_on_error_path() {
        crate::metrics::init();
        let category = &["flush_clones"];
        let before = crate::metrics::CLICKHOUSE_INFLIGHT_REQUESTS.get();
        let result: Result<(), ()> = (|| {
            let _temporary = TemporaryEstimate::new("flush_clones", Some(8192));
            let _request = ClickHouseRequestGuard::new();
            assert_eq!(
                crate::metrics::OWNED_ESTIMATE_BYTES
                    .with_label_values(category)
                    .get(),
                8192.0
            );
            assert_eq!(
                crate::metrics::CLICKHOUSE_INFLIGHT_REQUESTS.get(),
                before + 1.0
            );
            Err(())
        })();
        assert!(result.is_err());
        assert_eq!(
            crate::metrics::OWNED_ESTIMATE_BYTES
                .with_label_values(category)
                .get(),
            0.0
        );
        assert_eq!(crate::metrics::CLICKHOUSE_INFLIGHT_REQUESTS.get(), before);
        {
            let temporary = TemporaryEstimate::new("flush_clones", Some(12));
            temporary.update(None);
            assert_eq!(
                crate::metrics::OWNED_ESTIMATE_AVAILABLE
                    .with_label_values(category)
                    .get(),
                0.0
            );
        }
        assert_eq!(
            crate::metrics::OWNED_ESTIMATE_BYTES
                .with_label_values(category)
                .get(),
            0.0
        );
        assert_eq!(
            crate::metrics::OWNED_ESTIMATE_AVAILABLE
                .with_label_values(category)
                .get(),
            0.0
        );
    }
}
