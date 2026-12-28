# ReplayLens résumé and interview evidence

## Strongest two résumé bullets

- Engineered and validated a Go/Rust Kafka-to-ClickHouse pipeline that recovered from a write-before-commit crash and reconciled seven Kafka source records across eight physical ledger writes, preserving tenant-scoped canonical results.
- Secured Kafka and ClickHouse with TLS, broker ACLs and tenant-scoped access, validating nine Kafka ACL denials and ten denied tenant SQL operations with successful authorized processing.

## Additional résumé bullets

- Implemented authenticated OTLP/HTTP JSON gauge ingestion with stable observation identities, bounded request concurrency and payload limits. Verified authentication, tenant attribution and malformed-input rejection in Go handler and race tests.
- Instrumented Kafka CreateTime-to-commit freshness with Prometheus and Grafana. In a broker-backed smoke fixture, reconciled 96 of 96 committed dispositions within five seconds and verified the signal under a deliberate 22-second storage-response hold.
- Diagnosed and fixed reconciliation and clock-alignment defects in a hosted test harness. Independently reconciled all 1,024 acknowledged events in the retained Kafka, ClickHouse and reducer evidence from its first C2 task.

## Interview details

- The ingestor authenticates the tenant and acknowledges after Kafka accepts the write. Kafka topic incarnation, partition and offset identify delivery. Tenant plus client event ID identifies the observation across retries. The processor awaits durable storage or DLQ disposition before committing the covered offset.
- In C5, the fault aborts the processor after durable writes and before the offset commit. The rerun checks broker membership, replayed physical rows, the canonical source set, reducer results, conflict isolation and publication rollback. At the final boundary, eight ledger attempts covered seven source coordinates. The implementation retains physical retry evidence.
- The security fixture used a trusted TLS path and verified ten rejected transport or credential configurations. Two tenant read roles each saw their own rows and zero foreign rows across five table checks per role. Both isolated security tasks passed cleanup.
- The OTLP adapter accepts authenticated uncompressed HTTP JSON scalar gauges. It incorporates nanosecond time into the observation ID and preserves second-precision timestamps in scalar storage. Runtime protobuf, gRPC, traces and logs are outside the implemented subset.
- Explain the five-second SLI as a completed-disposition observation. The histogram begins at Kafka CreateTime and ends at successful offset commit. S0 met five seconds for 96 of 96 eligible observations. The S1 response-hold fixture had zero of 1,024 eligible observations within five seconds. Both had zero timestamp exclusions. The proposed service objective is 99% over 30 days.
- The size-0 task used one tenant, one partition and a registered 40 offers/s. Its 1,024 one-event HTTP requests recorded 4.58 ms p99. The hosted run failed its evidence gate. Offline reconciliation after correcting the oracle established the exact durable membership for that task. The other four planned conditions remain unexecuted.
- Adaptive batching is opt-in. Focused controller and executable Rust regressions are available. A matched performance comparison and integrated pressure and recovery evidence are separate approval items.

[Candidate and observed results](HOSTED.md) · [Proposed fault and comparison registrations](REGISTRATIONS.md)
