-- Run after ledger_v2.sql in a disposable database. Reorder all source
-- records and append a second physical delivery/write of each one.
INSERT INTO observability.metric_event_attempts_v2
    (tenant_id, logical_key, identity_kind, event_id, semantic_fingerprint,
     payload_hash, schema_version, source_topic, source_generation,
     generation_known, source_partition, source_offset, event_ts_ms,
     ingestion_ts_ms, name, value, unit, host, tags, payload_json)
SELECT tenant_id, logical_key, identity_kind, event_id, semantic_fingerprint,
       payload_hash, schema_version, source_topic, source_generation,
       generation_known, source_partition, source_offset, event_ts_ms,
       ingestion_ts_ms, name, value, unit, host, tags, payload_json
FROM observability.metric_event_attempts_v2
ORDER BY source_offset DESC;
