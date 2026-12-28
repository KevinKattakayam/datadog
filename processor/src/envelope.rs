//! Additive wire contract; Go ingestion owns semantic hashing. M1B must persist
//! this metadata before claiming canonicalization. No independent Rust hasher.
use crate::model::RawMetric;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceRecord {
    pub topic: String,
    // None explicitly means historical topic generation is unknown.
    pub generation: Option<String>,
    pub partition: i32,
    pub offset: i64,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)] // M1A wire contract; ledger persistence belongs to M1B.
pub struct Envelope {
    #[serde(flatten)]
    pub metric: RawMetric,
    #[serde(default)]
    pub schema_version: Option<u16>,
    #[serde(default)]
    pub event_id: Option<String>,
    #[serde(default)]
    pub payload_hash: Option<String>,
    #[serde(default)]
    pub identity_kind: Option<String>,
    #[serde(default)]
    pub ingested_at_ms: Option<i64>,
    // Never trust coordinates from a payload. Attach actual broker coordinates.
    #[serde(skip)]
    pub source: Option<SourceRecord>,
}

pub fn valid_identifier(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-.:".contains(&c))
}

impl Envelope {
    /// A configured broker topic ID is a consistency fence, not Kafka writer
    /// authentication. Legacy retained records without a header remain valid.
    pub fn require_expected_generation(&self, expected: Option<&str>) -> Result<(), String> {
        let Some(expected) = expected else {
            return Ok(());
        };
        let actual = self.source.as_ref().and_then(|s| s.generation.as_deref());
        if actual.is_some_and(|g| g != expected)
            || (self.schema_version == Some(2) && actual != Some(expected))
        {
            return Err("topic generation differs from configured broker incarnation".into());
        }
        Ok(())
    }

    // Reserved headers are transport assertions, never tenant overrides.
    pub fn decode_record<'a>(
        payload: &[u8],
        mut source: SourceRecord,
        headers: impl Iterator<Item = (&'a str, Option<&'a [u8]>)>,
    ) -> Result<Self, String> {
        let mut tenant = None;
        let mut version = None;
        let mut generation = None;
        for (key, value) in headers {
            let slot = match key {
                "tenant_id" => &mut tenant,
                "schema_version" => &mut version,
                "source_topic_generation" => &mut generation,
                _ => continue,
            };
            if slot.is_some() {
                return Err(format!("duplicate {key} header"));
            }
            let value = value.ok_or_else(|| format!("null {key} header"))?;
            *slot = Some(
                std::str::from_utf8(value)
                    .map_err(|e| e.to_string())?
                    .to_string(),
            );
        }
        // Header absence explicitly means unknown, never a deployment default.
        source.generation = generation;
        let out = Self::decode(payload, source)?;
        if let Some(tenant) = tenant {
            if out.metric.tenant_id.as_deref() != Some(tenant.as_str()) {
                return Err("tenant header/payload mismatch".into());
            }
        }
        if let Some(version) = version {
            let expected = if out.schema_version == Some(2) {
                "2"
            } else {
                "1"
            };
            if version != expected {
                return Err("schema header/payload mismatch".into());
            }
        }
        Ok(out)
    }

    pub fn decode(payload: &[u8], source: SourceRecord) -> Result<Self, String> {
        if source
            .generation
            .as_deref()
            .is_some_and(|g| !valid_identifier(g))
        {
            return Err("invalid source topic generation".into());
        }
        let mut out: Self = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
        match out.schema_version {
            None | Some(0) => {
                // Retained records predate the logical-identity contract.
                if out.event_id.is_some()
                    || out.payload_hash.is_some()
                    || out.identity_kind.is_some()
                    || out.ingested_at_ms.is_some()
                {
                    return Err("unversioned identity metadata".into());
                }
            }
            Some(2) => {
                let valid_hash = out
                    .payload_hash
                    .as_deref()
                    .and_then(|h| h.strip_prefix("sha256:scalar-v2:"))
                    .is_some_and(|h| {
                        h.len() == 64
                            && h.bytes()
                                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
                    });
                let identity_ok = match out.identity_kind.as_deref() {
                    Some("client") => out.event_id.as_deref().is_some_and(valid_identifier),
                    Some("legacy") => out.event_id.as_deref().unwrap_or("").is_empty(),
                    _ => false,
                };
                if !valid_hash
                    || !identity_ok
                    || out.metric.tenant_id.as_deref().unwrap_or("").is_empty()
                    || out.ingested_at_ms.is_none()
                {
                    return Err("invalid v2 boundary metadata".into());
                }
            }
            _ => return Err("unsupported schema_version".into()),
        }
        out.source = Some(source);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn source() -> SourceRecord {
        SourceRecord {
            topic: "metrics.raw".into(),
            generation: Some("prod-epoch-1".into()),
            partition: 2,
            offset: 42,
        }
    }
    #[test]
    fn expected_broker_incarnation_fails_closed_without_rejecting_retained_legacy() {
        let v2 = br#"{"name":"cpu","value":1,"timestamp":1700000000,"host":"h","schema_version":2,"event_id":"id","identity_kind":"client","tenant_id":"t","payload_hash":"sha256:scalar-v2:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ingested_at_ms":1700000000}"#;
        let e = Envelope::decode(v2, source()).unwrap();
        assert!(e.require_expected_generation(Some("prod-epoch-1")).is_ok());
        assert!(e.require_expected_generation(Some("prod-epoch-2")).is_err());
        let mut absent = source();
        absent.generation = None;
        let e = Envelope::decode(v2, absent.clone()).unwrap();
        assert!(e.require_expected_generation(Some("prod-epoch-1")).is_err());
        let legacy = Envelope::decode(
            br#"{"name":"cpu","value":1,"timestamp":1700000000,"host":"h"}"#,
            absent,
        )
        .unwrap();
        assert!(legacy
            .require_expected_generation(Some("prod-epoch-1"))
            .is_ok());
    }
    #[test]
    fn legacy_and_broker_provenance() {
        let payload = br#"{"name":"cpu","value":0,"timestamp":1700000000,"host":"h","source":{"offset":999}}"#;
        let e = Envelope::decode(payload, source()).unwrap();
        assert!(e.event_id.is_none());
        assert_eq!(e.source, Some(source()));
        assert_eq!(
            serde_json::from_str::<SourceRecord>(&serde_json::to_string(&source()).unwrap())
                .unwrap(),
            source()
        );
    }
    #[test]
    fn reads_shared_golden_vectors_without_rehashing() {
        let vectors: serde_json::Value =
            serde_json::from_str(include_str!("../../contracts/scalar-v2-golden.json")).unwrap();
        for v in vectors.as_array().unwrap() {
            let bytes = serde_json::to_vec(&v["envelope"]).unwrap();
            let tenant = v["envelope"]["tenant_id"].as_str().unwrap();
            let e = Envelope::decode_record(
                &bytes,
                source(),
                [
                    ("tenant_id", Some(tenant.as_bytes())),
                    ("schema_version", Some(b"2".as_slice())),
                    ("source_topic_generation", Some(b"prod-epoch-1".as_slice())),
                ]
                .into_iter(),
            )
            .unwrap();
            assert_eq!(e.payload_hash.as_deref(), v["hash"].as_str());
            assert_eq!(
                e.metric.timestamp,
                v["envelope"]["timestamp"].as_i64().unwrap()
            );
            // Existing consumers can still deserialize the additive envelope.
            let legacy: RawMetric = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(legacy.value.to_bits(), e.metric.value.to_bits());
        }
    }
    #[test]
    fn v2_rejects_malformed_boundary_metadata() {
        let vectors: serde_json::Value =
            serde_json::from_str(include_str!("../../contracts/scalar-v2-golden.json")).unwrap();
        for (key, value) in [
            ("event_id", "bad/id"),
            ("payload_hash", "untrusted"),
            ("tenant_id", ""),
            ("identity_kind", "unknown"),
        ] {
            let mut e = vectors[0]["envelope"].clone();
            e[key] = value.into();
            assert!(Envelope::decode(&serde_json::to_vec(&e).unwrap(), source()).is_err());
        }
        let old = br#"{"name":"cpu","value":1,"ts":1700000000,"host":"h"}"#;
        assert_eq!(
            Envelope::decode(old, source()).unwrap().metric.timestamp,
            1700000000
        );
    }
    #[test]
    fn reserved_headers_cannot_override_or_conflict() {
        let payload = br#"{"name":"cpu","value":1,"timestamp":1,"host":"h","tenant_id":"auth","source":{"topic":"spoof","generation":"spoof","partition":99,"offset":999}}"#;
        for headers in [
            vec![("tenant_id", Some(b"spoof".as_slice()))],
            vec![("schema_version", Some(b"2".as_slice()))],
            vec![("source_topic_generation", None)],
            vec![
                ("source_topic_generation", Some(b"a".as_slice())),
                ("source_topic_generation", Some(b"b".as_slice())),
            ],
        ] {
            assert!(Envelope::decode_record(payload, source(), headers.into_iter()).is_err());
        }
        let e = Envelope::decode_record(payload, source(), std::iter::empty()).unwrap();
        assert_eq!(e.metric.tenant_id.as_deref(), Some("auth"));
        let attached = e.source.unwrap();
        assert_eq!(attached.generation, None); // never use a current deployment default
        assert_eq!(
            (attached.topic.as_str(), attached.partition, attached.offset),
            ("metrics.raw", 2, 42)
        );
        let inconsistent =
            br#"{"name":"cpu","value":1,"timestamp":1,"host":"h","ingested_at_ms":1}"#;
        assert!(Envelope::decode(inconsistent, source()).is_err());
    }
    #[test]
    fn generation_is_explicit_and_validated() {
        let payload = br#"{"name":"cpu","value":1,"timestamp":1,"host":"h"}"#;
        let mut s = source();
        s.generation = None;
        assert_eq!(
            Envelope::decode(payload, s)
                .unwrap()
                .source
                .unwrap()
                .generation,
            None
        );
        let mut s = source();
        s.generation = Some("bad/generation".into());
        assert!(Envelope::decode(payload, s).is_err());
    }
    #[test]
    fn rejects_bad_version_and_identity() {
        assert!(!valid_identifier("bad/id"));
        assert!(!valid_identifier(""));
        assert!(valid_identifier("client:abc-1"));
        assert!(Envelope::decode(
            br#"{"schema_version":9,"name":"cpu","value":1,"timestamp":1,"host":"h"}"#,
            source()
        )
        .is_err());
    }
}
