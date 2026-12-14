# M1B run 12 acceptance evidence and security boundary

Revision: `786ee8920b0e876a67bade6d1cbd8917314ca0e7` on `validation/m1b-ci`.
Run: `https://github.com/KevinKattakayam/datadog/actions/runs/49148504246`.

The developer supplied an independent review of both downloaded archives, including SHA-256 and ZIP-integrity verification and inspection of broker, ledger, DLQ, test and cleanup evidence. The archives were not available in this workspace, so the hosted results below are **supplied verified-artifact findings**, not a fresh local inspection of their bytes. No credentials, private keys, generated binaries or raw logs are copied here.

| Artifact | ID | SHA-256 |
| --- | --- | --- |
| Distributed | `16691407518` | `69228e386bd7cde9fe656bfeef6828f5874f73ef81e43fde568c7f5997ae66b6` |
| Infrastructure | `16690607296` | `9ed3e58400eec69fb32fe63d9494d92a79c3dca578824c007c6e2dae9a8e385d` |

The independent infrastructure smoke passed 13/13 assertions. The distributed job passed all nine scenarios, 33/33 lightweight regressions, 68 Rust tests (zero failed, two ignored), four Go ingestor test packages and the Go SDK tests. All nine host-process cleanup gates, Docker cleanup steps and the final acceptance-matrix step passed. The outcome is specific to this exact revision and run; the fixtures used loopback SASL/PLAIN plus broker ACLs, not production SASL_SSL.

| Scenario | Physical attempts | Distinct sources | Canonical identities | Other decisive result |
| --- | ---: | ---: | ---: | --- |
| Crash recovery | 2 | 1 | 1 | Durable-before-commit replay |
| Lost ClickHouse acknowledgement | 2 | 1 | 1 | Persisted reply loss and replay |
| Lost OffsetCommit request | 2 | 1 | 1 | Request did not reach broker; replay |
| Lost OffsetCommit response | 1 | 1 | 1 | Broker committed before recovery |
| Stale-generation rejection | 2 | 1 | 1 | Actual broker rejected stale group commit |
| In-flight rebalance | 3 | 2 | 2 | Both partition frontiers 1, zero lag |
| Topic recreation | 3 | 3 | 1 | Two broker UUIDs; final commit 1/end 2, forged record uncommitted, DLQ end 0 |
| Compatibility | 3 valid | 3 | 3 | One unsupported record in DLQ with exact original bytes |
| Writer and administration ACL | — | — | — | Unauthorized writes and application topic administration denied |

These counts are summaries of the exact source-membership, payload, broker-frontier and rejection oracles reported in the supplied review. Counts alone are not the acceptance oracle. The generation fixture's three legitimate coordinates span two topic generations; its forged record at recreated-topic partition 0 offset 1 remains uncommitted. The compatibility fixture has three valid sources plus one distinct DLQ rejection.

## Local review commands and admission

On 2026-12-14, local `git rev-parse HEAD` returned the revision above and `git status --short` was empty before documentation edits. `python3 scripts/resource_preflight.py static` exited 0. `python3 scripts/resource_preflight.py m1b-distributed-small` exited 2: effective headroom 4,461,465,600 bytes was below the unchanged 4.5 GiB envelope, and Docker inventory failed with socket permission denial. No local Kafka, ClickHouse, Go/Rust compilation, TLS integration or distributed fixture was run. `helm lint helm/observability-pipeline` exited 0; a V2 SASL_SSL render with distinct principals, CA Secret, expected UUID and verified-ACL assertion exited 0, while the same render without that assertion exited 1 with the expected guard message. All 25 `bench/results/` SHA-256 entries matched `docs/v2/evidence/tracked-inventory.json` (zero mismatches).

## Remaining production-equivalent validation

The existing Helm V2 gate requires `SASL_SSL`, `PLAIN`, a CA Secret, distinct ingestor and processor usernames and password Secrets, broker-ID generation, an expected processor UUID, and an explicit verified-ACL assertion. That assertion is an operator claim, not broker proof. Go franz-go loads a CA and uses TLS 1.2 minimum; Rust librdkafka receives `security.protocol=SASL_SSL` and `ssl.ca.location`. Neither client path was exercised against a TLS broker in run 12.

Prepare one **separate, disposable** pinned Kafka 7.6.0 security fixture on an admitted host or a free standard hosted runner. Run `python3 scripts/resource_preflight.py m1b-distributed-small` immediately before any service startup; exit 2 blocks the fixture. Use task-owned network/storage, existing caps and cleanup, a loopback-only SASL_SSL client listener, ephemeral CA and server certificate with `localhost` and `127.0.0.1` subject alternative names, separate file-backed principals, and the same explicit ACL set as the successful writer-auth fixture. Keep CA public certificate only in retained sanitized evidence; private keys, passwords and JAAS files remain mode-restricted in task storage and are removed by task-owned cleanup. Do not place their contents in Docker inspect output, logs or artifacts.

The focused fixture must positively prove that current Go ingestion acknowledges a record and current Rust processing persists its exact source, tenant, semantic hash and payload under TLS. It must negatively prove untrusted CA, wrong hostname and wrong password fail before any append or commit, with no plaintext fallback. It must test ingestor raw Write/Describe and processor raw Read/group Read/alerts Write/DLQ Write, then deny processor/outsider raw writes, anonymous writes, ingestor topic create/delete, and unauthorized group or output-topic access. Query broker offsets and ACLs with the separate admin observer after every denial; retain sanitized command exit codes and exact before/after frontiers. Confirm each application actually used its own password-file path and that logs/artifacts contain no credential values. An isolated fixture pass is production-equivalent client/broker evidence, **not** proof of deployed listener, certificate, Secret or ACL state.

Deployment activation separately requires a reviewed broker ACL export and negative probes against the intended deployment; live SASL_SSL certificate/hostname and credential checks; resolved Kubernetes Secret references and file permissions; and ClickHouse processor writer access plus a tenant-scoped read role or query service with positive own-tenant and negative other-tenant assertions. The isolated ClickHouse test already denied `grafana_ro` access to V2 attempts and canonical views, but its six legacy dashboard table grants remain cross-tenant. `infra/clickhouse/init.sh` and `bootstrap.sh` still grant the internal `processor` role SELECT and INSERT on `observability.*`; deployment must keep that role inaccessible to tenant queries and review a narrower writer role before activation. A tenant-leading sort key or dashboard filter is not access control. No tenant-scoped production query boundary has been demonstrated. Keep `PROCESSOR_EVENT_LEDGER_V2=false` and do not set the verified-ACL assertion until these checks are recorded.

Kafka 7.6 topic-ID metadata lookup and Produce are separate operations. Run 12 proves sequential stop/recreate/restart with two UUIDs, not atomic fencing of a concurrent privileged recreation. Only the admin principal may recreate topics after draining applications, recording old UUID/frontiers, and reconciling the ledger; record the new UUID and update both client settings before restart. This remains an explicit operational limitation.

The two ignored Rust tests retain their documented scopes: NAB evaluation needs an external NAB dataset, and `production_attempt_row_writes_to_clickhouse` needs an isolated, resource-admitted ClickHouse 24.3 instance. They were not silently counted as passing tests.
