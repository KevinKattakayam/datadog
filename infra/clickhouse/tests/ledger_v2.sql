-- Run only against a fresh, isolated ClickHouse 24.3 instance after schema.sql.
-- Synthetic fingerprints isolate the SQL projection from the wire hasher.
INSERT INTO observability.metric_event_attempts_v2
    (tenant_id, logical_key, identity_kind, event_id, semantic_fingerprint,
     payload_hash, schema_version, source_topic, source_generation,
     generation_known, source_partition, source_offset, event_ts_ms,
     ingestion_ts_ms, name, value, unit, host, payload_json)
VALUES ('t','client:a','client','a','h1','h1',2,'raw','g1',1,0,1,1700000000000,1,'cpu',1,'1','h','{"name":"cpu"}'), ('t','client:a','client','a','h1','h1',2,'raw','g1',1,0,2,1700000000000,1,'cpu',1,'1','h','{"name":"cpu"}'), ('t','client:a','client','a','h1','h1',2,'raw','g1',1,0,2,1700000000000,1,'cpu',1,'1','h','{"name":"cpu"}'), ('t','client:b','client','b','h1','h1',2,'raw','g1',1,0,3,1700000000000,1,'cpu',1,'1','h','{"name":"cpu"}'), ('u','client:a','client','a','h1','h1',2,'raw','g1',1,0,4,1700000000000,1,'cpu',1,'1','h','{"name":"cpu"}'), ('t','source:3:raw:2:g1:0:5','source','','legacy','',1,'raw','g1',1,0,5,1700000000000,0,'cpu',1,'1','h','{"name":"cpu"}'), ('t','source:3:raw:2:g2:0:5','source','','legacy','',1,'raw','g2',1,0,5,1700000000000,0,'cpu',1,'1','h','{"name":"cpu"}'), ('t','client:c','client','c','h1','h1',2,'raw','g1',1,0,6,1700000000000,1,'cpu',1,'1','h','{"name":"cpu"}'), ('t','client:c','client','c','h2','h2',2,'raw','g1',1,0,7,1700000000000,1,'cpu',2,'1','h','{"name":"cpu"}');

SELECT throwIf((SELECT count() FROM observability.metric_events_canonical_v2) != 5, 'wrong canonical count');
SELECT throwIf((SELECT count() FROM observability.metric_event_conflicts_v2) != 1, 'missing conflict');
SELECT throwIf((SELECT source_records FROM observability.metric_events_canonical_v2 WHERE tenant_id='t' AND logical_key='client:a') != 2, 'wrong source membership');
SELECT throwIf((SELECT physical_writes FROM observability.metric_events_canonical_v2 WHERE tenant_id='t' AND logical_key='client:a') != 3, 'physical retry not retained');
SELECT throwIf((SELECT count() FROM observability.metric_events_canonical_v2 WHERE tenant_id='u' AND logical_key='client:a') != 1, 'tenant collision');

-- A conflict arriving after a canonical row was visible excludes it on the
-- next read, without dependence on merge order or source insertion order.
INSERT INTO observability.metric_event_attempts_v2
    (tenant_id, logical_key, identity_kind, event_id, semantic_fingerprint,
     payload_hash, schema_version, source_topic, source_generation,
     generation_known, source_partition, source_offset, event_ts_ms,
     ingestion_ts_ms, name, value, unit, host, payload_json)
VALUES ('t','client:a','client','a','h2','h2',2,'raw','g1',1,0,8,1700000000000,1,'cpu',2,'1','h','{"name":"cpu"}');
SELECT throwIf((SELECT count() FROM observability.metric_events_canonical_v2) != 4, 'late conflict left canonical effect');
SELECT throwIf((SELECT count() FROM observability.metric_event_conflicts_v2) != 2, 'late conflict not visible');
