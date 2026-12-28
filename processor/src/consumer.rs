// Kafka consumer loop. Owns batching, ClickHouse persistence and offset
// commits so that an offset is NEVER committed before its row is durable.
//
// The restructure: delete the mpsc channel for metrics. The consumer
// accumulates rows in a per-partition batch, and on flush it writes to
// ClickHouse AND WAITS, then commits the exact offsets it just persisted.
// If the write fails, it does not commit, and the messages are replayed.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use futures_util::StreamExt;
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::message::{Headers, Message};
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::watch;
use tracing::{debug, error, info, warn};

use crate::config::Config;
use crate::detector::registry::DetectorRegistry;
use crate::dlq::{DlqProducer, DlqReason};
use crate::envelope::{Envelope, SourceRecord};
use crate::ledger::AttemptRow;
use crate::model::{Alert, AlertRow, MetricRow, ProcessedMetric};
use crate::producer::{alert_id, AlertProducer};
use crate::resource_accounting::{self, Bytes, NativeObserver, NativeRole};
use crate::storage::clickhouse::{
    backend_exception, is_permanent_clickhouse_error, ClickHouseWriter,
};

/// Rows accumulated for one partition, plus the highest offset they cover.
struct PartitionBatch {
    attempts: Vec<AttemptRow>,
    originals: HashMap<i64, RecordEvidence>,
    original_bytes: usize,
    rows: Vec<MetricRow>,
    alert_rows: Vec<AlertRow>,
    last_offset: i64,
    /// Number of Kafka records (not rows) this batch accounts for.
    records: usize,
    /// Kafka CreateTime of each accounted record, for freshness measurement.
    created_ms: Vec<i64>,
}

impl PartitionBatch {
    fn new() -> Self {
        PartitionBatch {
            attempts: Vec::new(),
            originals: HashMap::new(),
            original_bytes: 0,
            rows: Vec::new(),
            alert_rows: Vec::new(),
            last_offset: -1,
            records: 0,
            created_ms: Vec::new(),
        }
    }

    fn account_record(&mut self, offset: i64, created_ms: Option<i64>) {
        // Consumed offsets need not be numerically consecutive.
        self.last_offset = self.last_offset.max(offset);
        self.records += 1;
        if let Some(ts) = created_ms {
            self.created_ms.push(ts);
        }
    }

    fn next_commit_offset(&self) -> Result<Option<i64>> {
        if self.last_offset < 0 {
            return Ok(None);
        }
        Ok(Some(
            self.last_offset
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("Kafka offset overflow"))?,
        ))
    }

    /// Sample capacities and nested owned allocations. HashMap bucket/control
    /// bytes are an estimate; allocator metadata and native buffers are absent.
    fn estimated_owned_bytes(&self) -> Bytes {
        let mut out = Bytes::new();
        out.add_bytes(resource_accounting::attempt_rows_heap(&self.attempts));
        out.add_bytes(resource_accounting::metric_rows_heap(&self.rows));
        out.add_bytes(resource_accounting::alert_rows_heap(&self.alert_rows));
        if let Some(n) = self
            .created_ms
            .capacity()
            .checked_mul(std::mem::size_of::<i64>())
        {
            out.add(n);
        } else {
            return Bytes::new().overflowed();
        }
        // Include the key, value and one bucket-control byte per reserved slot.
        if let Some(n) = self
            .originals
            .capacity()
            .checked_mul(std::mem::size_of::<i64>() + std::mem::size_of::<RecordEvidence>() + 1)
        {
            out.add(n);
        } else {
            return Bytes::new().overflowed();
        }
        for evidence in self.originals.values() {
            out.add(evidence.payload.capacity());
            for field in [&evidence.tenant_id, &evidence.generation] {
                if let Some(value) = field {
                    out.add(value.capacity());
                }
            }
        }
        out
    }
}

fn requires_admission_flush(buffered: usize, incoming: usize, cap: usize) -> bool {
    // A single over-cap payload follows the awaited oversized-record DLQ path.
    incoming <= cap && buffered > cap - incoming
}

fn record_exceeds_budget(bytes: usize, budget: usize) -> bool {
    bytes > budget
}

/// A synchronous local ownership filter. Broker generation fencing still
/// decides whether a commit racing with a group change is accepted.
fn release_unowned_batches(
    batches: &mut HashMap<i32, PartitionBatch>,
    owned: &HashSet<i32>,
    revoked: &HashSet<i32>,
) -> Vec<(i32, PartitionBatch)> {
    let drop: Vec<i32> = batches
        .keys()
        .copied()
        .filter(|p| revoked.contains(p) || !owned.contains(p))
        .collect();
    drop.into_iter()
        .filter_map(|partition| batches.remove(&partition).map(|batch| (partition, batch)))
        .collect()
}

struct RecordEvidence {
    payload: Vec<u8>,
    tenant_id: Option<String>,
    generation: Option<String>,
}

impl RecordEvidence {
    fn from_envelope(envelope: &Envelope, payload: &[u8]) -> Self {
        Self {
            payload: payload.to_vec(),
            tenant_id: envelope.metric.tenant_id.clone(),
            generation: envelope.source.as_ref().and_then(|s| s.generation.clone()),
        }
    }
}

/// Consumer context that records rebalance events for the consumer loop.
///
/// librdkafka invokes these callbacks from inside `poll`, on the task that is
/// driving the stream, so they must be quick and must not touch the loop's
/// state directly. They only record which partitions were revoked; the loop
/// drains that list before it next writes or commits.
///
/// Why it matters: rows buffered for a partition we no longer own must not
/// have their offsets committed by us. The broker does not check partition
/// ownership on OffsetCommit, so a late commit from the previous owner can
/// move the new owner's committed position backwards (duplicate replay) or
/// interleave with its commits. Releasing the batch is always safe: nothing
/// in it was committed, so the new owner replays it from the last commit.
pub struct RebalanceTracker {
    revoked: Mutex<Vec<i32>>,
    revoke_epoch: AtomicU64,
    assigned: Mutex<HashSet<i32>>,
    native: NativeObserver,
}

impl RebalanceTracker {
    fn new(topic: &str) -> Self {
        Self {
            revoked: Mutex::new(Vec::new()),
            revoke_epoch: AtomicU64::new(0),
            assigned: Mutex::new(HashSet::new()),
            native: NativeObserver::new(NativeRole::Consumer, Some(topic.to_string())),
        }
    }
}

// rdkafka 0.36.2 constructs a slice from a possibly null elems pointer in
// elements(). librdkafka uses null for an empty assignment/revocation list.
fn rebalance_partitions(tpl: &TopicPartitionList) -> Vec<i32> {
    if tpl.count() == 0 {
        Vec::new()
    } else {
        tpl.elements().iter().map(|e| e.partition()).collect()
    }
}

fn owned_topic_partitions(tpl: &TopicPartitionList, topic: &str) -> HashSet<i32> {
    if tpl.count() == 0 {
        HashSet::new()
    } else {
        tpl.elements()
            .iter()
            .filter(|e| e.topic() == topic)
            .map(|e| e.partition())
            .collect()
    }
}

impl RebalanceTracker {
    fn has_revoked(&self) -> bool {
        !self
            .revoked
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_empty()
    }

    fn take_revoked(&self) -> Vec<i32> {
        std::mem::take(&mut *self.revoked.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

impl ClientContext for RebalanceTracker {
    fn stats_raw(&self, raw: &[u8]) {
        self.native.observe(raw);
    }
}

impl ConsumerContext for RebalanceTracker {
    fn pre_rebalance(&self, rebalance: &Rebalance<'_>) {
        match rebalance {
            Rebalance::Revoke(tpl) => {
                self.revoke_epoch.fetch_add(1, Ordering::SeqCst);
                crate::metrics::REBALANCE_EVENTS
                    .with_label_values(&["revoke"])
                    .inc();
                let parts = rebalance_partitions(tpl);
                info!(partitions = ?parts, "partitions revoked");
                let mut assigned = self.assigned.lock().unwrap_or_else(|e| e.into_inner());
                for p in &parts {
                    assigned.remove(p);
                }
                crate::metrics::ASSIGNED_PARTITIONS.set(assigned.len() as f64);
                self.revoked
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .extend(parts);
            }
            Rebalance::Assign(tpl) => {
                crate::metrics::KAFKA_GROUP_READY.set(1.0);
                crate::metrics::REBALANCE_EVENTS
                    .with_label_values(&["assign"])
                    .inc();
                let parts = rebalance_partitions(tpl);
                info!(partitions = ?parts, "partitions assigned");
                let mut assigned = self.assigned.lock().unwrap_or_else(|e| e.into_inner());
                assigned.extend(parts);
                crate::metrics::ASSIGNED_PARTITIONS.set(assigned.len() as f64);
            }
            Rebalance::Error(e) => {
                crate::metrics::KAFKA_GROUP_READY.set(0.0);
                crate::metrics::REBALANCE_EVENTS
                    .with_label_values(&["error"])
                    .inc();
                warn!(error = %e, "rebalance error");
            }
        }
    }
}

type PipelineConsumer = StreamConsumer<RebalanceTracker>;

pub struct ConsumerLoop {
    consumer: Arc<PipelineConsumer>,
    writer: Arc<ClickHouseWriter>,
    alerts: Arc<AlertProducer>,
    dlq: Arc<DlqProducer>,
    config: Arc<Config>,
    batches: HashMap<i32, PartitionBatch>,
    detectors: DetectorRegistry,
    buffered: usize,
    buffered_bytes: usize,
    adaptive: Option<crate::adaptive::Controller>,
}

impl ConsumerLoop {
    fn observe_owned(&self) {
        let mut total = Bytes::new();
        if let Some(n) = self
            .batches
            .capacity()
            .checked_mul(std::mem::size_of::<(i32, PartitionBatch)>() + 1)
        {
            total.add(n);
        } else {
            total = total.overflowed();
        }
        for batch in self.batches.values() {
            total.add_bytes(batch.estimated_owned_bytes());
        }
        let sample = total.value();
        resource_accounting::record_owned_estimate("batch", sample);
        crate::metrics::BUFFERED_RECORDS.set(self.buffered as f64);
        crate::metrics::LOGICAL_BUFFERED_PAYLOAD_BYTES.set(self.buffered_bytes as f64);
        if self.buffered_bytes as f64 > crate::metrics::LOGICAL_BUFFERED_PAYLOAD_PEAK_BYTES.get() {
            crate::metrics::LOGICAL_BUFFERED_PAYLOAD_PEAK_BYTES.set(self.buffered_bytes as f64);
        }
        let detector = self.detectors.estimated_owned_bytes();
        resource_accounting::record_owned_estimate("detector", detector);
    }
    pub fn new(
        config: Arc<Config>,
        writer: Arc<ClickHouseWriter>,
        alerts: Arc<AlertProducer>,
        dlq: Arc<DlqProducer>,
    ) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        config.kafka_security.apply(&mut client_config);
        if config.adaptive.is_some() {
            // Client queue targets can be exceeded by a fetch response, including
            // Kafka's first-batch exception. They are not a process memory limit.
            client_config
                .set("queued.min.messages", "1000")
                .set("queued.max.messages.kbytes", "8192")
                .set("fetch.max.bytes", "4194304");
        }
        let consumer: PipelineConsumer = client_config
            .set("bootstrap.servers", &config.kafka_brokers)
            .set("group.id", &config.kafka_consumer_group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", &config.kafka_auto_offset_reset)
            .set("allow.auto.create.topics", "false")
            .set("session.timeout.ms", "30000")
            // Must exceed worst-case flush time or the broker evicts us
            // mid-write and hands our partitions to someone else. Worst case
            // is max_write_attempts x clickhouse_timeout plus backoff; the
            // defaults (5 x 30s) stay well under this.
            .set("max.poll.interval.ms", "300000")
            .set("partition.assignment.strategy", "cooperative-sticky")
            // C1 overrides this process-local setting to 2000 ms for its
            // preregistered measurement protocol; production keeps 10000 ms.
            .set(
                "statistics.interval.ms",
                std::env::var("PROCESSOR_NATIVE_STATS_INTERVAL_MS")
                    .unwrap_or_else(|_| "10000".to_owned()),
            )
            .create_with_context(RebalanceTracker::new(&config.kafka_topic_raw))?;

        consumer.subscribe(&[&config.kafka_topic_raw])?;

        Ok(ConsumerLoop {
            consumer: Arc::new(consumer),
            writer,
            alerts,
            dlq,
            detectors: DetectorRegistry::new(
                config.detector_capacity,
                config.ewma_alpha,
                config.zscore_window,
                config.anomaly_threshold,
            ),
            adaptive: config.adaptive.map(crate::adaptive::Controller::new),
            config,
            batches: HashMap::new(),
            buffered: 0,
            buffered_bytes: 0,
        })
    }

    pub async fn run(&mut self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let flush_interval = Duration::from_millis(self.config.flush_interval_ms);
        let mut ticker = tokio::time::interval(flush_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Once a flush fails, pause assigned partitions. We must still call
        // recv while paused so librdkafka continues polling and heartbeating;
        // otherwise max.poll.interval.ms evicts this member during an outage.
        let mut flush_blocked = false;
        let mut paused = false;
        crate::metrics::ADAPTIVE_ENABLED.set(if self.adaptive.is_some() { 1.0 } else { 0.0 });
        self.sample_pressure();
        // Keep one stream alive for the lifetime of the loop. Recreating a
        // recv future whenever the flush timer fires can cancel it before
        // librdkafka's scheduled wake-up polls the consumer.
        let polling_consumer = Arc::clone(&self.consumer);
        let mut messages = polling_consumer.stream();

        info!(
            topic = %self.config.kafka_topic_raw,
            group = %self.config.kafka_consumer_group,
            "consumer started"
        );

        loop {
            if *shutdown.borrow() {
                info!(buffered = self.buffered, "shutdown: draining");
                return self.flush_with_budget().await;
            }
            // A paused consumer can still yield prefetched records. If the
            // uncommitted batch reaches its byte/record budget during a
            // downstream outage, exit and let the supervisor restart from
            // Kafka's committed frontier. Continuing to poll and retain
            // records would grow memory without bound.
            if flush_blocked
                && (self.buffered_bytes >= self.config.batch_max_bytes
                    || self.buffered >= self.config.batch_size)
            {
                return Err(anyhow::anyhow!("uncommitted batch reached memory budget"));
            }
            // Do not bias the periodic flush over recv. During an outage the
            // flush branch can be ready repeatedly; fairness is required so
            // the stream consumer gets a chance to poll and heartbeat.
            tokio::select! {

                changed = shutdown.changed() => {
                    if changed.is_err() {
                        return self.flush_with_budget().await;
                    }
                    // The top of the loop checks shutdown before touching Kafka.
                }

                _ = ticker.tick() => {
                    self.observe_owned();
                    self.sample_pressure();
                    // Reapply pause to the current assignment after rebalances.
                    if flush_blocked || self.memory_pressure() {
                        self.set_paused(true, &mut paused)?;
                    }
                    if self.buffered > 0 {
                        flush_blocked = !self.flush_observed().await;
                    } else {
                        flush_blocked = false;
                    }
                    self.update_pause(flush_blocked, &mut paused)?;
                }

                // Continue receiving while partitions are paused. This keeps
                // group heartbeats and rebalance handling alive. librdkafka
                // can return records it prefetched before pause; retaining
                // those in the same uncommitted batch is safe and bounded.
                msg = messages.next() => {
                    match msg {
                        Some(Ok(m)) => {
                            // Separate buffered work from any newly assigned
                            // delivery before accounting its offset.
                            if self.consumer.context().has_revoked() {
                                self.release_unowned()?;
                            }
                            if self.adaptive.is_some() {
                                let size = m.payload().map_or(0, |payload| payload.len());
                                let cap = self.config.batch_max_bytes;
                                if requires_admission_flush(self.buffered_bytes, size, cap) {
                                    let epoch = self.consumer.context().revoke_epoch.load(Ordering::SeqCst);
                                    // Do not skip this delivered record if the prior batch
                                    // cannot be drained. Restart from committed offsets.
                                    anyhow::ensure!(!flush_blocked && self.flush_observed().await,
                                        "cannot admit record within uncommitted byte budget");
                                    anyhow::ensure!(epoch == self.consumer.context().revoke_epoch.load(Ordering::SeqCst),
                                        "assignment revoked while admitting a fetched record");
                                    self.update_pause(false, &mut paused)?;
                                }
                            }
                            if self.oversized_payload(m.payload()) {
                                // Send directly from the broker-owned message.
                                // Do not allocate a second oversized payload.
                                self.handle(&m).await?;
                            } else {
                                let owned = m.detach();
                                let mut detached_bytes = Bytes::new();
                                if let Some(payload) = owned.payload() { detached_bytes.add(payload.len()); }
                                if let Some(key) = owned.key() { detached_bytes.add(key.len()); }
                                if let Some(headers) = owned.headers() {
                                    for header in headers.iter() {
                                        detached_bytes.add(header.key.len());
                                        if let Some(value) = header.value { detached_bytes.add(value.len()); }
                                    }
                                }
                                let _detached = resource_accounting::TemporaryEstimate::new("detached_message", detached_bytes.value());
                                self.handle(&owned).await?;
                                drop(owned);
                                drop(_detached);
                            }
                            if !flush_blocked && (self.buffered >= self.batch_target()
                                || self.buffered_bytes >= self.config.batch_max_bytes)
                            {
                                flush_blocked = !self.flush_observed().await;
                                self.update_pause(flush_blocked, &mut paused)?;
                            }
                        }
                        Some(Err(e)) => {
                            error!(error = %e, "kafka recv error");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                        None => return Err(anyhow::anyhow!("kafka message stream ended")),
                    }
                }
            }
        }
    }

    fn batch_target(&self) -> usize {
        self.adaptive
            .as_ref()
            .map_or(self.config.batch_size, |policy| policy.target())
    }

    fn memory_pressure(&self) -> bool {
        self.adaptive
            .as_ref()
            .is_some_and(|policy| policy.pressure())
    }

    fn sample_pressure(&mut self) {
        if let Some(policy) = &mut self.adaptive {
            let rss = crate::adaptive::resident_bytes();
            crate::metrics::RSS_AVAILABLE.set(if rss.is_some() { 1.0 } else { 0.0 });
            if let Some(bytes) = rss {
                crate::metrics::RSS_BYTES.set(bytes as f64);
                crate::metrics::RSS_SAMPLE_TIMESTAMP
                    .set(resource_accounting::unix_seconds() as f64);
            }
            policy.sample(rss);
        }
        crate::metrics::BATCH_TARGET.set(self.batch_target() as f64);
        crate::metrics::MEMORY_PRESSURE.set(if self.memory_pressure() { 1.0 } else { 0.0 });
    }

    async fn flush_with_budget(&mut self) -> Result<()> {
        if self.adaptive.is_none() {
            return self.flush_all().await;
        }
        // Bound the combined async write path and retry sleeps, leaving poll
        // interval headroom. Kafka's synchronous commit has its own timeout.
        // If an INSERT succeeded before cancellation, a retry may add another
        // physical attempt. Keep the batch and replay through the same barrier.
        match tokio::time::timeout(Duration::from_secs(120), self.flush_all()).await {
            Ok(outcome) => outcome,
            Err(_) => {
                crate::metrics::FLUSH_DEADLINES.inc();
                Err(anyhow::anyhow!("adaptive flush exceeded its deadline"))
            }
        }
    }

    async fn flush_observed(&mut self) -> bool {
        let records = self.buffered;
        let byte_pressure = self.buffered_bytes >= self.config.batch_max_bytes / 2;
        let started = Instant::now();
        let retries_before = crate::metrics::CLICKHOUSE_WRITE_RETRIES.get();
        // Obtain a fresh RSS observation after the operation for the next
        // batch. Missing RSS forces the minimum target.
        let outcome = self.flush_with_budget().await;
        let elapsed = started.elapsed();
        self.sample_pressure();
        if let Some(policy) = &mut self.adaptive {
            let no_retry = crate::metrics::CLICKHOUSE_WRITE_RETRIES.get() == retries_before;
            policy.flush(records, elapsed, outcome.is_ok() && no_retry, byte_pressure);
        }
        crate::metrics::BATCH_TARGET.set(self.batch_target() as f64);
        if outcome.is_err() {
            crate::metrics::FLUSH_FAILURES.inc();
            warn!(
                records,
                "flush failed; uncommitted records retained for retry"
            );
        }
        outcome.is_ok()
    }

    fn update_pause(&self, flush_blocked: bool, paused: &mut bool) -> Result<()> {
        let desired = flush_blocked || self.memory_pressure();
        if desired != *paused {
            self.set_paused(desired, paused)?;
        }
        Ok(())
    }

    fn set_paused(&self, desired: bool, paused: &mut bool) -> Result<()> {
        let assignment = self.consumer.assignment()?;
        if assignment.count() != 0 {
            if desired {
                self.consumer.pause(&assignment)?;
            } else {
                self.consumer.resume(&assignment)?;
            }
        }
        if desired != *paused {
            let action = if desired { "pause" } else { "resume" };
            crate::metrics::BACKPRESSURE_TRANSITIONS
                .with_label_values(&[action])
                .inc();
            info!(
                action,
                partitions = assignment.count(),
                "consumer backpressure changed"
            );
        }
        *paused = desired;
        crate::metrics::BACKPRESSURE_ACTIVE.set(if desired { 1.0 } else { 0.0 });
        Ok(())
    }

    fn oversized_payload(&self, payload: Option<&[u8]>) -> bool {
        (self.config.event_ledger_v2 || self.adaptive.is_some())
            && payload
                .is_some_and(|body| record_exceeds_budget(body.len(), self.config.batch_max_bytes))
    }

    async fn handle(&mut self, msg: &impl Message) -> Result<()> {
        let start = Instant::now();
        let partition = msg.partition();
        let offset = msg.offset();
        anyhow::ensure!(
            offset >= 0
                && self
                    .batches
                    .get(&partition)
                    .is_none_or(|batch| offset > batch.last_offset),
            "non-increasing source offset within an uncommitted partition batch"
        );
        let created_ms = match msg.timestamp() {
            rdkafka::Timestamp::CreateTime(ms) => Some(ms),
            _ => None,
        };

        let payload = match msg.payload() {
            Some(p) => p,
            None => {
                // Route to DLQ and only then account for the offset.
                self.dlq
                    .send(&[], DlqReason::EmptyPayload, partition, offset)
                    .await?;
                self.account(partition, offset, created_ms, None, None, None);
                return Ok(());
            }
        };

        if self.oversized_payload(Some(payload)) {
            // Do not clone an unbounded single record into the attempt and
            // original-byte buffers. If the DLQ rejects its size, leave the
            // source offset uncommitted for operator intervention.
            self.dlq
                .send(payload, DlqReason::OversizedPayload, partition, offset)
                .await?;
            self.account(partition, offset, created_ms, None, None, None);
            return Ok(());
        }

        let envelope = match Envelope::decode_record(
            payload,
            SourceRecord {
                topic: msg.topic().to_string(),
                generation: None,
                partition,
                offset,
            },
            msg.headers()
                .into_iter()
                .flat_map(|h| h.iter())
                .map(|h| (h.key, h.value)),
        ) {
            Ok(m) => m,
            Err(e) => {
                self.dlq
                    .send(
                        payload,
                        DlqReason::Deserialize(e.to_string()),
                        partition,
                        offset,
                    )
                    .await?;
                self.account(partition, offset, created_ms, None, None, None);
                return Ok(());
            }
        };

        let _decoded = resource_accounting::TemporaryEstimate::new(
            "decoded_message",
            resource_accounting::envelope_heap(&envelope).value(),
        );

        if self.config.event_ledger_v2 {
            // Deployment mismatch is transient configuration failure, not a
            // permanently bad record. Stop without DLQ or offset accounting.
            envelope
                .require_expected_generation(self.config.expected_topic_generation.as_deref())
                .map_err(anyhow::Error::msg)?;
        }

        crate::metrics::MESSAGES_CONSUMED
            .with_label_values(&[&partition.to_string()])
            .inc();

        let attempt = if self.config.event_ledger_v2 {
            match AttemptRow::from_envelope(&envelope, payload) {
                Ok(row) => Some(row),
                Err(error) => {
                    self.dlq
                        .send_with_context(
                            payload,
                            DlqReason::Deserialize(error),
                            partition,
                            offset,
                            envelope.metric.tenant_id.as_deref(),
                            envelope
                                .source
                                .as_ref()
                                .and_then(|s| s.generation.as_deref()),
                        )
                        .await?;
                    self.account(partition, offset, created_ms, None, None, None);
                    return Ok(());
                }
            }
        } else {
            None
        };
        let evidence = RecordEvidence::from_envelope(&envelope, payload);
        let raw = envelope.metric;

        // Guard against non-finite values
        if !raw.value.is_finite() {
            self.dlq
                .send_with_context(
                    payload,
                    DlqReason::ValueNotFinite,
                    partition,
                    offset,
                    evidence.tenant_id.as_deref(),
                    evidence.generation.as_deref(),
                )
                .await?;
            self.account(partition, offset, created_ms, None, None, None);
            return Ok(());
        }

        let verdict = self.detectors.evaluate(&raw);

        let processed = ProcessedMetric {
            name: raw.name.clone(),
            value: raw.value,
            unit: raw.unit.clone(),
            tags: raw.tags.clone(),
            timestamp: raw.timestamp,
            host: raw.host.clone(),
            tenant_id: raw.tenant_id.clone(),
            anomaly_score: verdict.score,
            is_anomaly: verdict.is_anomaly,
            detector_type: verdict.detector_type.clone(),
        };
        let _processed = resource_accounting::TemporaryEstimate::new(
            "processed_message",
            resource_accounting::processed_metric_heap(&processed).value(),
        );

        let mut alert_row = None;
        if verdict.is_anomaly {
            crate::metrics::ANOMALIES_DETECTED
                .with_label_values(&[verdict.detector_type.as_str(), verdict.severity.as_str()])
                .inc();
            let alert = Alert {
                timestamp: raw.timestamp,
                metric_name: raw.name.clone(),
                host: raw.host.clone(),
                tenant_id: raw.tenant_id.clone(),
                value: raw.value,
                anomaly_score: verdict.score,
                detector_type: verdict.detector_type,
                severity: verdict.severity,
                tags: raw.tags.clone(),
            };
            let _alert = resource_accounting::TemporaryEstimate::new(
                "alert_object",
                resource_accounting::alert_heap(&alert).value(),
            );
            let id = alert_id(&self.config.kafka_topic_raw, partition, offset);
            if let Err(e) = self.alerts.publish_alert(&alert, &id).await {
                warn!(error = %e, "alert fan-out failed");
                crate::metrics::FANOUT_ERRORS.inc();
            }
            alert_row = Some(AlertRow::from_alert(&alert, partition, offset));

            info!(partition, offset, score = verdict.score, "Anomaly detected");
        }

        let row = MetricRow::from_processed(&processed, partition, offset);
        self.account(partition, offset, created_ms, Some(row), alert_row, attempt);
        if let Some(batch) = self.batches.get_mut(&partition) {
            batch.original_bytes += evidence.payload.len();
            batch.originals.insert(offset, evidence);
            self.buffered_bytes += payload.len();
        }
        if self.buffered % 32 == 0 {
            self.observe_owned();
        }

        crate::metrics::PROCESSING_LATENCY.observe(start.elapsed().as_secs_f64());
        debug!(
            partition,
            offset,
            latency_us = start.elapsed().as_micros(),
            "processed"
        );
        Ok(())
    }

    /// Record that `offset` on `partition` has been accounted for, optionally
    /// with rows that must be persisted before the offset may be committed.
    ///
    /// `buffered` counts Kafka records, not ClickHouse rows: DLQ-only records
    /// still require an offset commit after their DLQ publish succeeds.
    fn account(
        &mut self,
        partition: i32,
        offset: i64,
        created_ms: Option<i64>,
        row: Option<MetricRow>,
        alert_row: Option<AlertRow>,
        attempt: Option<AttemptRow>,
    ) {
        let b = self
            .batches
            .entry(partition)
            .or_insert_with(PartitionBatch::new);
        b.account_record(offset, created_ms);
        self.buffered += 1;
        if let Some(r) = row {
            b.rows.push(r);
        }
        if let Some(a) = alert_row {
            b.alert_rows.push(a);
        }
        if let Some(a) = attempt {
            b.attempts.push(a);
        }
        if self.buffered % 32 == 0 {
            self.observe_owned();
        }
    }

    /// Persist every buffered row, then commit the covered offsets.
    /// Returns Err WITHOUT committing if the write does not succeed.
    async fn flush_all(&mut self) -> Result<()> {
        self.release_unowned()?;
        self.observe_owned();
        if self.batches.is_empty() {
            return Ok(());
        }

        let rows: Vec<MetricRow> = self
            .batches
            .values()
            .flat_map(|b| b.rows.iter().cloned())
            .collect();

        let attempts: Vec<AttemptRow> = self
            .batches
            .values()
            .flat_map(|b| b.attempts.iter().cloned())
            .collect();

        let mut clone_bytes = Bytes::new();
        clone_bytes.add_bytes(resource_accounting::metric_rows_heap(&rows));
        clone_bytes.add_bytes(resource_accounting::attempt_rows_heap(&attempts));
        let flush_estimate =
            resource_accounting::TemporaryEstimate::new("flush_clones", clone_bytes.value());

        // The ledger is a separate durable barrier. A lost response may
        // append physical retries; read-time canonicalization removes their
        // logical effect. No source offset is committed on an error.
        if !attempts.is_empty() {
            self.writer.write_attempts(&attempts).await?;
        }

        let alert_rows: Vec<AlertRow> = self
            .batches
            .values()
            .flat_map(|b| b.alert_rows.iter().cloned())
            .collect();
        clone_bytes.add_bytes(resource_accounting::alert_rows_heap(&alert_rows));
        flush_estimate.update(clone_bytes.value());

        if !rows.is_empty() {
            // Blocks until durable or exhausted. A deterministic row rejection
            // must not freeze its partition forever: isolate it, publish the
            // original row to the DLQ, and durably retain every good sibling.
            // Transport and circuit-breaker errors still propagate unchanged,
            // so their offsets remain uncommitted for retry.
            if let Err(error) = self.writer.write_metrics(&rows).await {
                if is_permanent_clickhouse_error(&error) {
                    warn!(exception_code = ?backend_exception(&error), rows = rows.len(), "isolating permanent ClickHouse row rejection");
                    self.bisect_metrics_or_send_to_dlq().await?;
                } else {
                    return Err(error);
                }
            }
        }

        if !alert_rows.is_empty() {
            // Alert audit rows share the source offset durability boundary.
            if let Err(error) = self.writer.write_alerts(&alert_rows).await {
                if is_permanent_clickhouse_error(&error) {
                    warn!(exception_code = ?backend_exception(&error), rows = alert_rows.len(), "isolating permanent ClickHouse alert rejection");
                    self.bisect_alerts_or_send_to_dlq().await?;
                } else {
                    return Err(error);
                }
            }
        }

        if std::env::var("PROCESSOR_FAILPOINT").as_deref() == Ok("after_write_before_commit") {
            error!("failpoint after_write_before_commit triggered; aborting before offset commit");
            std::process::abort();
        }
        if std::env::var("PROCESSOR_FAILPOINT").as_deref()
            == Ok("barrier_after_write_before_commit")
        {
            let dir = std::env::var("PROCESSOR_BARRIER_DIR").map_err(|_| {
                anyhow::anyhow!("PROCESSOR_BARRIER_DIR required for barrier failpoint")
            })?;
            let marker = std::path::Path::new(&dir).join("durable");
            let release = std::path::Path::new(&dir).join("release");
            std::fs::write(&marker, b"ledger write returned successfully")?;
            // Keep polling the group while the test controls the commit
            // boundary. Unexpected records fail closed and remain uncommitted.
            let mut barrier_messages = self.consumer.stream();
            let wait_release = async {
                while !release.exists() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            tokio::pin!(wait_release);
            loop {
                tokio::select! {
                    _ = &mut wait_release => break,
                    result = barrier_messages.next() => {
                        match result {
                            Some(Ok(_)) => return Err(anyhow::anyhow!("unexpected record at commit barrier")),
                            Some(Err(e)) => warn!(error = %e, "consumer poll at commit barrier"),
                            None => return Err(anyhow::anyhow!("consumer stream ended at commit barrier")),
                        }
                    }
                }
            }
        }

        // Rebalance callbacks may run while the ClickHouse futures await.
        // Discard revoked batches and rebuild the commit frontier from only
        // partitions currently assigned to this consumer. This check does
        // not fence a revoke racing with the following broker commit.
        self.release_unowned()?;

        let mut tpl = TopicPartitionList::new();
        for (partition, b) in self.batches.iter() {
            if let Some(next_offset) = b.next_commit_offset()? {
                tpl.add_partition_offset(
                    &self.config.kafka_topic_raw,
                    *partition,
                    Offset::Offset(next_offset),
                )?;
            }
        }

        // Sync commit: we want to know it landed.
        if tpl.count() != 0 {
            if let Err(error) = self.consumer.commit(&tpl, CommitMode::Sync) {
                crate::metrics::OFFSET_COMMIT_FAILURES.inc();
                return Err(error.into());
            }
        }

        let committed_rows: usize = self.batches.values().map(|b| b.rows.len()).sum();
        crate::metrics::ROWS_COMMITTED.inc_by(committed_rows as f64);
        if tpl.count() != 0 {
            crate::metrics::SOURCE_RECORDS_COMMITTED.inc_by(self.buffered as f64);
            crate::metrics::COMMITTED_BATCH_RECORDS.observe(self.buffered as f64);
            self.observe_freshness();
        }
        self.batches.clear();
        self.buffered = 0;
        self.buffered_bytes = 0;
        self.observe_owned();
        Ok(())
    }

    /// Drop buffered records for partitions already known to be revoked.
    /// An ownership change during the subsequent commit remains a separate
    /// broker-generation/fault-injection acceptance gate. See `RebalanceTracker`.
    ///
    /// Two sources: partitions the rebalance callback reported as revoked,
    /// and — as a belt-and-braces check right before a write — anything not
    /// in the consumer's current assignment.
    fn release_unowned(&mut self) -> Result<()> {
        // Fetch the fallible assignment before draining callback evidence.
        // Otherwise an assignment error erases a revoke and a later retry
        // could mistake an old batch for a newly assigned partition's work.
        let owned: HashSet<i32> = if self.batches.is_empty() {
            HashSet::new()
        } else {
            owned_topic_partitions(&self.consumer.assignment()?, &self.config.kafka_topic_raw)
        };
        let revoked: HashSet<i32> = self.consumer.context().take_revoked().into_iter().collect();
        for (partition, batch) in release_unowned_batches(&mut self.batches, &owned, &revoked) {
            self.buffered = self.buffered.saturating_sub(batch.records);
            self.buffered_bytes = self.buffered_bytes.saturating_sub(batch.original_bytes);
            crate::metrics::REVOKED_RECORDS_DROPPED.inc_by(batch.records as f64);
            warn!(
                partition,
                records = batch.records,
                "released uncommitted batch for a partition we no longer own; new owner replays it"
            );
        }
        self.observe_owned();
        Ok(())
    }

    /// Observe eligible Kafka CreateTime timestamps after offset commit.
    fn observe_freshness(&self) {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let missing: usize = self
            .batches
            .values()
            .map(|b| b.records - b.created_ms.len())
            .sum();
        crate::metrics::DISPOSITION_TIMESTAMP_EXCLUDED.inc_by(missing as f64);
        let mut oldest: Option<i64> = None;
        for ts in self.batches.values().flat_map(|b| b.created_ms.iter()) {
            if *ts <= 0 || *ts > now_ms {
                crate::metrics::DISPOSITION_TIMESTAMP_EXCLUDED.inc();
                continue;
            }
            let lag_s = (now_ms - *ts) as f64 / 1000.0;
            crate::metrics::END_TO_END_LAG.observe(lag_s);
            oldest = Some(oldest.map_or(*ts, |o: i64| o.min(*ts)));
        }
        crate::metrics::OLDEST_COMMITTED_AGE
            .set(oldest.map_or(f64::NAN, |ts| (now_ms - ts) as f64 / 1000.0));
        crate::metrics::LAST_COMMIT_TIMESTAMP.set(now_ms as f64 / 1000.0);
    }

    /// Re-insert subsets until a ClickHouse rejection can be attributed to a
    /// single source row. Good subsets are already durable on return. A poison
    /// row is written to the DLQ before its source offset is eligible to be
    /// committed. This is iterative to avoid recursive async futures.
    async fn bisect_metrics_or_send_to_dlq(&self) -> Result<()> {
        let records: Vec<(i32, MetricRow)> = self
            .batches
            .iter()
            .flat_map(|(partition, batch)| batch.rows.iter().cloned().map(|row| (*partition, row)))
            .collect();
        let mut pending = vec![records];
        let bisection = resource_accounting::TemporaryEstimate::new("bisection_clones", Some(0));

        while let Some(records) = pending.pop() {
            if records.is_empty() {
                continue;
            }
            let rows: Vec<MetricRow> = records.iter().map(|(_, row)| row.clone()).collect();
            let mut bytes = resource_accounting::metric_pairs_heap(&records);
            for part in &pending {
                bytes.add_bytes(resource_accounting::metric_pairs_heap(part));
            }
            bytes.add_bytes(resource_accounting::metric_rows_heap(&rows));
            bisection.update(bytes.value());
            match self.writer.write_metrics(&rows).await {
                Ok(()) => {}
                Err(error) if is_permanent_clickhouse_error(&error) && records.len() == 1 => {
                    let (partition, row) = &records[0];
                    let evidence = self
                        .batches
                        .get(partition)
                        .and_then(|b| b.originals.get(&(row.kafka_offset as i64)))
                        .ok_or_else(|| anyhow::anyhow!("missing original metric evidence"))?;
                    self.dlq
                        .send_with_context(
                            &evidence.payload,
                            DlqReason::ClickHousePermanent(format!(
                                "exception_code={:?}",
                                backend_exception(&error)
                            )),
                            *partition,
                            row.kafka_offset as i64,
                            evidence.tenant_id.as_deref(),
                            evidence.generation.as_deref(),
                        )
                        .await?;
                }
                Err(error) if is_permanent_clickhouse_error(&error) => {
                    let midpoint = records.len() / 2;
                    let (left, right) = records.split_at(midpoint);
                    pending.push(right.to_vec());
                    pending.push(left.to_vec());
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Apply the same source-offset safety rule to alert audit rows. Alert
    /// storage must not make an otherwise valid raw metric unrecoverable.
    async fn bisect_alerts_or_send_to_dlq(&self) -> Result<()> {
        let records: Vec<(i32, AlertRow)> = self
            .batches
            .iter()
            .flat_map(|(partition, batch)| {
                batch
                    .alert_rows
                    .iter()
                    .cloned()
                    .map(|row| (*partition, row))
            })
            .collect();
        let mut pending = vec![records];
        let bisection = resource_accounting::TemporaryEstimate::new("bisection_clones", Some(0));

        while let Some(records) = pending.pop() {
            if records.is_empty() {
                continue;
            }
            let rows: Vec<AlertRow> = records.iter().map(|(_, row)| row.clone()).collect();
            let mut bytes = resource_accounting::alert_pairs_heap(&records);
            for part in &pending {
                bytes.add_bytes(resource_accounting::alert_pairs_heap(part));
            }
            bytes.add_bytes(resource_accounting::alert_rows_heap(&rows));
            bisection.update(bytes.value());
            match self.writer.write_alerts(&rows).await {
                Ok(()) => {}
                Err(error) if is_permanent_clickhouse_error(&error) && records.len() == 1 => {
                    let (partition, row) = &records[0];
                    let evidence = self
                        .batches
                        .get(partition)
                        .and_then(|b| b.originals.get(&(row.kafka_offset as i64)))
                        .ok_or_else(|| anyhow::anyhow!("missing original alert evidence"))?;
                    self.dlq
                        .send_with_context(
                            &evidence.payload,
                            DlqReason::ClickHousePermanent(format!(
                                "exception_code={:?}",
                                backend_exception(&error)
                            )),
                            *partition,
                            row.kafka_offset as i64,
                            evidence.tenant_id.as_deref(),
                            evidence.generation.as_deref(),
                        )
                        .await?;
                }
                Err(error) if is_permanent_clickhouse_error(&error) => {
                    let midpoint = records.len() / 2;
                    let (left, right) = records.split_at(midpoint);
                    pending.push(right.to_vec());
                    pending.push(left.to_vec());
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_flushes_only_when_next_record_would_cross_the_cap() {
        assert!(!requires_admission_flush(40, 60, 100));
        assert!(requires_admission_flush(40, 61, 100));
        assert!(!requires_admission_flush(40, usize::MAX, 100));
    }

    #[test]
    fn empty_assignment_and_revoke_lists_never_touch_rdkafka_elements() {
        let empty = TopicPartitionList::new();
        assert_eq!(empty.count(), 0);
        assert!(rebalance_partitions(&empty).is_empty());
        assert!(owned_topic_partitions(&empty, "metrics.raw").is_empty());
        let mut assigned = TopicPartitionList::new();
        assigned.add_partition("metrics.raw", 3);
        assert_eq!(rebalance_partitions(&assigned), vec![3]);
        assert_eq!(
            owned_topic_partitions(&assigned, "metrics.raw"),
            HashSet::from([3])
        );
        assert!(owned_topic_partitions(&assigned, "other").is_empty());
    }

    #[test]
    fn sparse_consumed_offsets_advance_only_to_accounted_frontier() {
        let mut batch = PartitionBatch::new();
        assert_eq!(batch.next_commit_offset().unwrap(), None);
        batch.account_record(3, Some(10));
        batch.account_record(9, None); // Kafka compaction can leave numeric gaps.
        assert_eq!(batch.records, 2);
        assert_eq!(batch.created_ms, vec![10]);
        assert_eq!(batch.next_commit_offset().unwrap(), Some(10));
        batch.account_record(i64::MAX, None);
        assert!(batch.next_commit_offset().is_err());
    }

    #[test]
    fn oversized_record_check_has_exact_boundary() {
        assert!(!record_exceeds_budget(0, 8));
        assert!(!record_exceeds_budget(8, 8));
        assert!(record_exceeds_budget(9, 8));
        assert!(record_exceeds_budget(usize::MAX, 8));
    }

    #[test]
    fn rejection_evidence_keeps_original_bytes_and_broker_generation() {
        let payload = br#"{"name":"cpu","value":1,"timestamp":1,"host":"h","tenant_id":"t","source":{"offset":999}}"#;
        let envelope = Envelope::decode(
            payload,
            SourceRecord {
                topic: "metrics.raw".into(),
                generation: Some("g1".into()),
                partition: 2,
                offset: 7,
            },
        )
        .unwrap();
        let evidence = RecordEvidence::from_envelope(&envelope, payload);
        assert_eq!(evidence.payload, payload);
        assert_eq!(evidence.tenant_id.as_deref(), Some("t"));
        assert_eq!(evidence.generation.as_deref(), Some("g1"));
    }

    #[test]
    fn revocation_releases_uncommitted_work_at_each_local_barrier() {
        // The same filter runs before writes and again before commit. A
        // callback recorded during the write removes only that partition.
        for revoke_after_write in [false, true] {
            let mut batches = HashMap::new();
            let mut a = PartitionBatch::new();
            a.account_record(3, None);
            let mut b = PartitionBatch::new();
            b.account_record(9, None);
            batches.insert(0, a);
            batches.insert(1, b);
            let owned = HashSet::from([0, 1]);
            let revoked = HashSet::from([1]);
            if revoke_after_write {
                assert!(release_unowned_batches(&mut batches, &owned, &HashSet::new()).is_empty());
            }
            let dropped = release_unowned_batches(&mut batches, &owned, &revoked);
            assert_eq!(dropped.len(), 1);
            assert_eq!(dropped[0].0, 1);
            assert_eq!(dropped[0].1.next_commit_offset().unwrap(), Some(10));
            assert_eq!(
                batches.get(&0).unwrap().next_commit_offset().unwrap(),
                Some(4)
            );
            assert!(!batches.contains_key(&1));
        }
        // A partition lost without a callback is also excluded by the
        // assignment snapshot. A revoke during commit cannot be modeled by
        // this local function and remains a broker-backed gate.
        let mut batches = HashMap::from([(1, PartitionBatch::new())]);
        assert_eq!(
            release_unowned_batches(&mut batches, &HashSet::new(), &HashSet::new()).len(),
            1
        );
    }

    #[test]
    fn owned_estimate_tracks_capacity_clones_and_revoked_release() {
        let mut batch = PartitionBatch::new();
        let empty = batch.estimated_owned_bytes().value().unwrap();
        let mut payload = Vec::with_capacity(4096);
        payload.extend_from_slice(&[7u8; 10]);
        batch.account_record(5, Some(10));
        batch.original_bytes = payload.len();
        batch.originals.insert(
            5,
            RecordEvidence {
                payload,
                tenant_id: Some("tenant-a".into()),
                generation: Some("g".into()),
            },
        );
        let owned = batch.estimated_owned_bytes().value().unwrap();
        assert!(owned >= empty + 4096);
        let mut batches = HashMap::from([(0, batch)]);
        let dropped = release_unowned_batches(&mut batches, &HashSet::new(), &HashSet::from([0]));
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].1.records, 1);
        assert!(batches.is_empty());
        // Cloning a row retains a distinct string allocation. Accounting
        // observes each retained copy, not only the original payload length.
        let mut rows = Vec::new();
        rows.push(MetricRow {
            ts: 1,
            tenant_id: "t".into(),
            name: "cpu".into(),
            host: "h".into(),
            value: 1.0,
            unit: "count".into(),
            tags: vec![],
            anomaly_score: 0.0,
            is_anomaly: 0,
            kafka_partition: 0,
            kafka_offset: 5,
        });
        let one = resource_accounting::metric_rows_heap(&rows)
            .value()
            .unwrap();
        let cloned = rows.clone();
        let mut total = Bytes::new();
        total.add_bytes(resource_accounting::metric_rows_heap(&rows));
        total.add_bytes(resource_accounting::metric_rows_heap(&cloned));
        assert_eq!(
            total.value(),
            Some(
                one + resource_accounting::metric_rows_heap(&cloned)
                    .value()
                    .unwrap()
            )
        );
    }
}
