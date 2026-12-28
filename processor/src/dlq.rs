// Dead-letter producer. A message reaches here only when it cannot be
// parsed; the original bytes are preserved verbatim so the payload can be
// replayed after a producer-side fix.

use std::time::Duration;

use crate::kafka_security::KafkaSecurity;
use crate::resource_accounting::{
    Bytes, NativeObserver, NativeRole, ProducerStatsContext, TemporaryEstimate,
};
use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use tracing::warn;

#[derive(Debug, Clone)]
pub enum DlqReason {
    EmptyPayload,
    OversizedPayload,
    Deserialize(String),
    ValueNotFinite,
    ClickHousePermanent(String),
}

impl DlqReason {
    pub fn code(&self) -> &'static str {
        match self {
            DlqReason::EmptyPayload => "empty_payload",
            DlqReason::OversizedPayload => "oversized_payload",
            DlqReason::Deserialize(_) => "deserialize_error",
            DlqReason::ValueNotFinite => "value_not_finite",
            DlqReason::ClickHousePermanent(_) => "clickhouse_permanent_error",
        }
    }

    fn detail(&self) -> String {
        match self {
            DlqReason::Deserialize(d) | DlqReason::ClickHousePermanent(d) => {
                d.chars().take(512).collect()
            }
            _ => String::new(),
        }
    }
}

pub struct DlqProducer {
    producer: FutureProducer<ProducerStatsContext>,
    topic: String,
    /// Recorded in every DLQ header so a replay tool knows where the record
    /// came from even when topics are renamed per environment.
    source_topic: String,
}

impl DlqProducer {
    pub fn new(
        brokers: &str,
        topic: &str,
        source_topic: &str,
        security: &KafkaSecurity,
    ) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        security.apply(&mut client_config);
        let producer: FutureProducer<ProducerStatsContext> = client_config
            .set("bootstrap.servers", brokers)
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("compression.type", "lz4")
            .set("message.timeout.ms", "30000")
            .set("statistics.interval.ms", "10000")
            .create_with_context(ProducerStatsContext(NativeObserver::new(
                NativeRole::Dlq,
                None,
            )))
            .context("failed to create DLQ producer")?;
        Ok(DlqProducer {
            producer,
            topic: topic.to_string(),
            source_topic: source_topic.to_string(),
        })
    }

    /// Awaited to completion. The caller must not commit the source offset
    /// until this returns Ok, or a poison message would vanish silently —
    /// which is exactly the bug this file exists to fix.
    pub async fn send(
        &self,
        payload: &[u8],
        reason: DlqReason,
        source_partition: i32,
        source_offset: i64,
    ) -> Result<()> {
        self.send_with_context(payload, reason, source_partition, source_offset, None, None)
            .await
    }

    /// Context values must come from a validated envelope, never from an
    /// arbitrary malformed record or a current deployment default.
    pub async fn send_with_context(
        &self,
        payload: &[u8],
        reason: DlqReason,
        source_partition: i32,
        source_offset: i64,
        tenant_id: Option<&str>,
        generation: Option<&str>,
    ) -> Result<()> {
        let detail = reason.detail();
        let part = source_partition.to_string();
        let off = source_offset.to_string();
        let now = chrono::Utc::now().to_rfc3339();

        let mut headers = OwnedHeaders::new()
            .insert(Header {
                key: "dlq.reason",
                value: Some(reason.code()),
            })
            .insert(Header {
                key: "dlq.detail",
                value: Some(&detail),
            })
            .insert(Header {
                key: "dlq.source_topic",
                value: Some(self.source_topic.as_str()),
            })
            .insert(Header {
                key: "dlq.source_partition",
                value: Some(&part),
            })
            .insert(Header {
                key: "dlq.source_offset",
                value: Some(&off),
            })
            .insert(Header {
                key: "dlq.timestamp",
                value: Some(&now),
            });

        if let Some(tenant) = tenant_id {
            headers = headers.insert(Header {
                key: "dlq.tenant_id",
                value: Some(tenant),
            });
        }
        if let Some(generation) = generation {
            headers = headers.insert(Header {
                key: "dlq.source_generation",
                value: Some(generation),
            });
        }

        let key = format!("{source_partition}:{source_offset}");
        // `payload` is borrowed from the detached message or retained batch;
        // count only new strings here. Native producer copies are separate.
        let mut owned = Bytes::new();
        for n in [
            detail.capacity(),
            part.capacity(),
            off.capacity(),
            now.capacity(),
            key.capacity(),
        ] {
            owned.add(n);
        }
        let _temporary = TemporaryEstimate::new("producer_temp", owned.value());
        let record = FutureRecord::to(&self.topic)
            .key(&key)
            .payload(payload)
            .headers(headers);

        self.producer
            .send(record, Duration::from_secs(30))
            .await
            .map_err(|(error, _)| {
                crate::metrics::DLQ_SEND_FAILURES.inc();
                error
            })
            .context("DLQ send failed")?;

        crate::metrics::DLQ_MESSAGES
            .with_label_values(&[reason.code()])
            .inc();
        warn!(
            reason = reason.code(),
            source_partition, source_offset, "routed to DLQ"
        );
        Ok(())
    }
}
