//! M1B attempt contract. Each successful INSERT appends physical rows; a lost
//! response may append the same source record again. Canonicalization is by
//! tenant and logical key, never by insertion order or physical row count.
#[cfg(test)]
use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::envelope::Envelope;

#[derive(Debug, Clone, Serialize, clickhouse::Row)]
pub struct AttemptRow {
    pub tenant_id: String,
    pub logical_key: String,
    pub identity_kind: String,
    pub event_id: String,
    pub semantic_fingerprint: String,
    pub payload_hash: String,
    pub schema_version: u16,
    pub source_topic: String,
    pub source_generation: String,
    pub generation_known: u8,
    pub source_partition: i32,
    pub source_offset: i64,
    pub event_ts_ms: i64,
    pub ingestion_ts_ms: i64,
    pub name: String,
    pub value: f64,
    pub unit: String,
    pub host: String,
    pub tags: Vec<(String, String)>,
    pub payload_json: String,
}

impl AttemptRow {
    pub fn from_envelope(envelope: &Envelope, payload: &[u8]) -> Result<Self, String> {
        let source = envelope
            .source
            .as_ref()
            .ok_or("missing broker provenance")?;
        let tenant = envelope.metric.tenant_id.as_deref().unwrap_or("default");
        let client = envelope.identity_kind.as_deref() == Some("client");
        let logical_key = if client {
            format!(
                "client:{}",
                envelope.event_id.as_deref().ok_or("missing event id")?
            )
        } else {
            // Length-prefix strings prevent delimiter collisions. An absent
            // generation remains explicit and has only a bounded legacy scope.
            format!(
                "source:{}:{}:{}:{}:{}:{}",
                source.topic.len(),
                source.topic,
                source.generation.as_deref().unwrap_or("").len(),
                source.generation.as_deref().unwrap_or(""),
                source.partition,
                source.offset
            )
        };
        let payload_json = std::str::from_utf8(payload)
            .map_err(|_| "non-UTF8 metric payload")?
            .to_string();
        let payload_hash = envelope.payload_hash.clone().unwrap_or_default();
        // Legacy records have no trusted semantic hash. Raw-byte equality is
        // deliberately weaker than V2 semantic equality, and documented.
        let semantic_fingerprint = if payload_hash.is_empty() {
            format!("legacy-bytes:{payload_json}")
        } else {
            payload_hash.clone()
        };
        let mut tags: Vec<_> = envelope
            .metric
            .tags
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        tags.sort();
        Ok(Self {
            tenant_id: tenant.to_string(),
            logical_key,
            identity_kind: if client { "client" } else { "source" }.into(),
            event_id: envelope.event_id.clone().unwrap_or_default(),
            semantic_fingerprint,
            payload_hash,
            schema_version: envelope.schema_version.unwrap_or(1),
            source_topic: source.topic.clone(),
            source_generation: source.generation.clone().unwrap_or_default(),
            generation_known: u8::from(source.generation.is_some()),
            source_partition: source.partition,
            source_offset: source.offset,
            event_ts_ms: envelope
                .metric
                .timestamp
                .checked_mul(1000)
                .ok_or("event timestamp overflow")?,
            ingestion_ts_ms: envelope.ingested_at_ms.unwrap_or_default(),
            name: envelope.metric.name.clone(),
            value: envelope.metric.value,
            unit: envelope.metric.unit.clone(),
            host: envelope.metric.host.clone(),
            tags,
            payload_json,
        })
    }
}

/// Reference oracle for the SQL projection. The source row ordering is stable
/// even when a ClickHouse response was lost and the same block was retried.
#[cfg(test)]
type LogicalKey = (String, String);

#[cfg(test)]
type CanonicalResult<'a> = (BTreeMap<LogicalKey, &'a AttemptRow>, BTreeSet<LogicalKey>);

#[cfg(test)]
pub fn canonicalize(rows: &[AttemptRow]) -> CanonicalResult<'_> {
    let mut groups: BTreeMap<(String, String), Vec<&AttemptRow>> = BTreeMap::new();
    for row in rows {
        groups
            .entry((row.tenant_id.clone(), row.logical_key.clone()))
            .or_default()
            .push(row);
    }
    let mut canonical = BTreeMap::new();
    let mut conflicts = BTreeSet::new();
    for (key, mut candidates) in groups {
        if candidates
            .iter()
            .map(|r| &r.semantic_fingerprint)
            .collect::<BTreeSet<_>>()
            .len()
            != 1
        {
            conflicts.insert(key);
            continue;
        }
        candidates.sort_by(|a, b| {
            (
                &a.source_topic,
                &a.source_generation,
                a.source_partition,
                a.source_offset,
                &a.payload_json,
            )
                .cmp(&(
                    &b.source_topic,
                    &b.source_generation,
                    b.source_partition,
                    b.source_offset,
                    &b.payload_json,
                ))
        });
        canonical.insert(key, candidates[0]);
    }
    (canonical, conflicts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::{Envelope, SourceRecord};
    fn row(tenant: &str, id: &str, hash: &str, generation: &str, offset: i64) -> AttemptRow {
        AttemptRow {
            tenant_id: tenant.into(),
            logical_key: format!("client:{id}"),
            identity_kind: "client".into(),
            event_id: id.into(),
            semantic_fingerprint: hash.into(),
            payload_hash: hash.into(),
            schema_version: 2,
            source_topic: "metrics.raw".into(),
            source_generation: generation.into(),
            generation_known: 1,
            source_partition: 0,
            source_offset: offset,
            event_ts_ms: 1,
            ingestion_ts_ms: 2,
            name: "cpu".into(),
            value: 1.0,
            unit: "1".into(),
            host: "h".into(),
            tags: Vec::new(),
            payload_json: format!("{{\"hash\":\"{hash}\"}}"),
        }
    }
    #[test]
    fn retries_conflicts_tenants_and_order_are_deterministic() {
        let a = row("t", "same", "a", "g1", 1);
        let retry = row("t", "same", "a", "g1", 9);
        let retry_again = retry.clone();
        let independent = row("t", "other", "a", "g1", 10);
        let other_tenant = row("u", "same", "a", "g1", 11);
        let mut rows = vec![retry, a, retry_again, independent, other_tenant];
        let (canonical, conflicts) = canonicalize(&rows);
        assert!(conflicts.is_empty());
        assert_eq!(canonical.len(), 3);
        assert_eq!(
            canonical[&("t".into(), "client:same".into())].source_offset,
            1
        );
        rows.push(row("t", "same", "b", "g1", 12));
        let (canonical, conflicts) = canonicalize(&rows);
        assert_eq!(canonical.len(), 2);
        assert!(conflicts.contains(&("t".into(), "client:same".into())));
        let keys: Vec<_> = canonical.keys().cloned().collect();
        rows.reverse();
        let (reordered, reordered_conflicts) = canonicalize(&rows);
        assert_eq!(reordered.keys().cloned().collect::<Vec<_>>(), keys);
        assert_eq!(reordered_conflicts, conflicts);
    }
    #[test]
    fn source_generation_distinguishes_recreated_topic() {
        let mut first = row("t", "", "legacy", "g1", 4);
        first.logical_key = "source:11:metrics.raw:2:g1:0:4".into();
        let mut second = first.clone();
        second.source_generation = "g2".into();
        second.logical_key = "source:11:metrics.raw:2:g2:0:4".into();
        assert_eq!(canonicalize(&[first, second]).0.len(), 2);
    }

    #[test]
    fn production_decoder_populates_attempt_without_payload_provenance_spoofing() {
        let vectors: serde_json::Value =
            serde_json::from_str(include_str!("../../contracts/scalar-v2-golden.json")).unwrap();
        let mut wire = vectors[0]["envelope"].clone();
        wire["source"] = serde_json::json!({"topic":"spoof", "partition":999, "offset":999});
        let bytes = serde_json::to_vec(&wire).unwrap();
        let source = SourceRecord {
            topic: "metrics.raw".into(),
            generation: Some("g1".into()),
            partition: 3,
            offset: 42,
        };
        let envelope = Envelope::decode(&bytes, source).unwrap();
        let row = AttemptRow::from_envelope(&envelope, &bytes).unwrap();
        assert_eq!(row.source_topic, "metrics.raw");
        assert_eq!(row.source_partition, 3);
        assert_eq!(row.source_offset, 42);
        assert_eq!(row.payload_hash, vectors[0]["hash"].as_str().unwrap());
        assert_eq!(row.tenant_id, wire["tenant_id"].as_str().unwrap());
        assert_eq!(row.schema_version, 2);
        assert_eq!(row.generation_known, 1);
        assert!(row.logical_key.starts_with("client:"));
        assert!(row.payload_json.contains("spoof")); // Original wire bytes are evidence, not broker coordinates.
    }

    #[test]
    fn legacy_source_identity_is_bounded_by_generation() {
        let bytes = br#"{"name":"cpu","value":1,"timestamp":1700000000,"host":"h"}"#;
        let source = |generation: Option<&str>| SourceRecord {
            topic: "metrics.raw".into(),
            generation: generation.map(str::to_string),
            partition: 0,
            offset: 7,
        };
        let old = AttemptRow::from_envelope(
            &Envelope::decode(bytes, source(Some("old"))).unwrap(),
            bytes,
        )
        .unwrap();
        let new = AttemptRow::from_envelope(
            &Envelope::decode(bytes, source(Some("new"))).unwrap(),
            bytes,
        )
        .unwrap();
        let unknown =
            AttemptRow::from_envelope(&Envelope::decode(bytes, source(None)).unwrap(), bytes)
                .unwrap();
        assert_eq!(canonicalize(&[old.clone(), old]).0.len(), 1);
        assert_eq!(canonicalize(&[new, unknown.clone()]).0.len(), 2);
        assert_eq!(unknown.generation_known, 0);
        assert_eq!(unknown.tenant_id, "default");
        assert_eq!(unknown.schema_version, 1);
    }
}
