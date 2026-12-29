# Interview and portfolio notes

## Résumé bullets

- Built an authenticated Go and Rust metrics pipeline backed by Kafka and ClickHouse, with Prometheus and Grafana for operational and historical queries. Reconciled all 12 accepted events against broker records and durable storage in a controlled Codespace test.
- Verified a real Kafka offset reset, stable Grafana aggregates across replay, recovery from a processor crash after a durable write, and cross-tenant read denials through Grafana and ClickHouse.

## Thirty-second walkthrough

ReplayLens takes telemetry over HTTP, resolves the tenant in Go, and acknowledges after Kafka accepts the record. A Rust consumer batches ClickHouse writes before it commits offsets. I tested the gap between those operations by resetting a real Kafka group and later crashing the processor after a write. Replays added physical rows, while the selected Grafana queries kept the logical count and sum stable. [Evidence and scope](PORTFOLIO_EVIDENCE.md)

## Technical prompts

1. **What did replay actually prove?** Committed next offset went from 11 to 0 and back to 11. Rust processed the original 11 broker records again, and physical ClickHouse rows grew from 11 to 22. Tenant A retained count 10 and sum 55. Appending a new value of 11 raised those to 11 and 66.
2. **How did you show the crash happened after storage?** The processor logged a completed ClickHouse write and the failpoint, then exited with status 139. Independent storage reads found an extra copy at source offset 11, while Kafka's committed next offset stayed at 11. Restart replayed that source and advanced the commit to 12.
3. **Was ClickHouse taken offline?** ClickHouse stayed available during the final Codespace test. An earlier M2A-1 fixture stopped and restarted the database at a different revision. The outage case remains unverified for the final Codespace revision. [Earlier outage evidence](v2/M2A1_RESOURCE_ACCOUNTING_VALIDATION.md)
4. **How did you verify tenant isolation?** The ingestor used the bearer key to derive the tenant even though the request supplied the opposite tenant. Each Grafana organization used a distinct ClickHouse reader. Cross-organization datasource queries returned 403, each scoped reader saw zero foreign rows, and both were denied direct access to the V2 ledger.
5. **What are the limits of the result?** The test used one Kafka partition and two synthetic tenants, with the V2 ledger disabled. Queries using `FINAL` can collapse same-sort-key replays. Client resends at new coordinates, materialized rollups and in-memory detector state have separate semantics. The Codespace run passed 13 gates, and the manual Actions workflow remains **NOT RUN**.

## Portfolio description

ReplayLens is a Go, Kafka, Rust and ClickHouse metrics pipeline with Prometheus instrumentation and Grafana dashboards. Its controlled runtime evidence traces authenticated requests through broker acknowledgement, durable storage, an actual Kafka offset reset, and processor recovery. [Final acceptance record](v2/evidence/replaylens-final-2026-12-29/README.md)
