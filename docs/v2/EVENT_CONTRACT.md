# Scalar event contract — M1A candidate

Status: source candidate, **not accepted**. Runtime tests are blocked by resource admission. M0 findings remain open until their specific acceptance evidence exists. Architecture research was absent during initial implementation and is now present. The focused review read its logical-identity section (lines 90–138); pre-attempt IDs, trusted hashing and topic-incarnation headers agree with this scalar contract. Its larger ledger/OTLP proposals remain outside M1A.

## Wire and identity

The existing `/ingest` object and `/ingest/batch` array remain flat. Kafka retains the same fields `name`, `value`, `unit`, `tags`, `timestamp`, `host`, `tenant_id`. Additive fields are:

| Field | Contract |
| --- | --- |
| `schema_version` | HTTP absent/0 is legacy-compatible input; 2 requires event_id. Unsupported versions are rejected. Boundary emits 2 for both kinds. Kafka retained records without version (or 0) remain readable. Existing Kafka schema-version header 1 was not a payload version. |
| `event_id` | Client logical ID, 1–128 ASCII bytes in `[A-Za-z0-9_.:-]`; opaque, tenant-scoped, independent of content. Absent on legacy clients. Unversioned input with an ID opts into the logical-ID capability. |
| `identity_kind` | Boundary-generated `client` or `legacy`; client cannot assert this field. Legacy boundary output has no logical ID. |
| `tenant_id` | Always replaced by authenticated tenant at Kafka serialization. Payload tenant never determines quota, routing or hash authority. |
| `payload_hash` | Boundary computes `sha256:scalar-v2:<64 lowercase hex>`. Client value is discarded, not trusted. |
| `ingested_at_ms` | Boundary wall-clock Unix milliseconds for this attempt, overwritten on every HTTP attempt; excluded from semantic hash. |
| `timestamp` | Existing signed integer Unix seconds, retained without new precision inference; validation's existing 24h/1min admission window remains. Fractional seconds rejected. Future nanosecond/OTLP representations require a new semantic contract. |

Existing SDK Gauge/Counter/Histogram/Timer/Record methods generate 128 random bits as lowercase hex once, before enqueueing. Two identical observations get different IDs. The existing buffer/requeue/send paths retain the same Metric and ID across retries, connection errors, malformed/ambiguous 207 and retryable partial items. Attributes are copied on enqueue. SDK strings and attributes must be valid UTF-8 before JSON encoding (otherwise Go would silently replace bytes). Caller maps must not be concurrently mutated while Record/RecordMetric is copying them. `RecordMetric(Metric) error` permits caller-provided IDs and explicit timestamp/host for durable caller workflows. With absent ID it generates one for that call; independent calls generate distinct observations. The SDK buffer remains volatile and bounded: IDs do not eliminate drops or persist across process restart unless the caller stores an explicit ID and payload. Random-source failures return/report an error rather than falling back to content or clock identity.

For 207, accepted count and every error index/retryable flag must be explicitly present and non-null, with unique in-range indices and complete item accounting. Incomplete/malformed metadata or a response read error is ambiguous: requeue with original IDs and backoff, without marking items rejected or sent. HTTP 202 retains its existing status-based acknowledgment semantics.

No lookup or deduplication is added to HTTP. 202 still means Kafka acknowledged the attempt; 207 still reports item-index validation and broker outcomes. Ambiguous broker outcomes may already be written. Same-ID conflicts are not detected at ingestion or in current storage. Invalid identity is a normal validation error (400 single; nonretryable item error in mixed 207). Invalid JSON/Unicode remains a request decode error.

## Semantic hash, scalar-v2

There is one production hasher, `ingestor/internal/model/envelope.go`. Rust parses boundary metadata and checks its shape, but does not independently recompute a potentially incompatible hash. Kafka producer ACLs must restrict authority to trusted ingestion; hash format checks do not authenticate arbitrary Kafka publishers. M1B must establish and validate its trust/persistence boundary.

Hash SHA-256 over these exact bytes, in sequence:

1. UTF-8 domain prefix `dop.scalar.v2` then one NUL byte.
2. Tenant, metric name, host and unit, each as unsigned 32-bit big-endian UTF-8 byte length followed by bytes.
3. Timestamp as signed 64-bit big-endian Unix seconds (two's complement).
4. Value as big-endian IEEE-754 binary64 bits, with both signs of zero normalized to positive zero.
5. Attribute count as unsigned 32-bit big-endian integer, then each key/value encoded as length-prefixed strings; keys sorted by UTF-8 bytes.

JSON numeric spellings such as 1, 1.0 and 1e0 resolve to the same binary64. Values beyond exact binary64 precision round as existing float64 ingestion does; this is a scalar float contract, not arbitrary decimal/integer preservation. NaN, infinities and overflow are rejected. Unit spelling is exact and existing accepted units are preserved; no conversion (1s and 1000ms remain distinct payloads). Missing/null/empty unit is empty; missing/null/empty tags is the empty map, matching existing decoding. Other existing required fields remain required. Unicode is UTF-8 with no normalization: composed/decomposed text is distinct. Invalid UTF-8 and unpaired UTF-16 escapes are rejected before Go JSON can replace them; valid surrogate pairs decode normally. JSON string escape spelling and object/map ordering do not affect meaning. Go JSON decoding resolves repeated scalar keys to the last value and may merge repeated object-valued fields (such as tags); known struct keys are also case-insensitive. Hashing uses the resolved metric, and the trusted producer emits one normalized set of fields. Callers should send unique, correctly cased keys. Unknown fields have no scalar-v2 semantics; future meaningful fields require a versioned hash domain rather than silently changing this one.

Logical ID, version marker, ingestion time, Kafka headers/coordinates and client-supplied hashes are excluded. Tenant is included. Name, value, unit, event time, host and attributes are included. `contracts/scalar-v2-golden.json` freezes canonical bytes and expected hashes (fixture generation used Python struct/hashlib, not a production alternative hasher). Go tests compare production canonical bytes and hashes and exercise production Kafka record serialization followed by semantic rehashing. Rust tests interpret the same envelopes through the production reserved-header decoder and verify retained hash/seconds/legacy decoding; Rust does not recompute the hash. These tests are written but **not executed**.

## Required M1B conflict classification

| Comparison | Required meaning |
| --- | --- |
| Same tenant + ID + semantic hash | Same logical event, another attempt; canonicalize once while retaining attempts. |
| Same tenant + ID, different semantic hash | Conflict; preserve both attempts and evidence, apply an explicit deterministic policy, never silently last-write-wins. |
| Different tenants, same ID | Distinct events. |
| Same telemetry, different IDs | Distinct legitimate observations. |
| No persistent logical ID | Legacy, no client retry-safety claim; broker replay identity may classify the same delivery only. |

`ClassifyIdentity` specifies comparison only; it performs no query or conflict enforcement. M1B must define first-seen/new versus existing, hash-domain compatibility, canonicalization policy and auditability. Semantic hashes cannot replace logical IDs.

## Source-record provenance and topic incarnation

`SourceRecord` in `processor/src/envelope.rs` represents `{topic, generation: string|null, partition: i32, offset: i64}`. Topic, partition and offset come from the consumed Kafka record, never HTTP payload. The consumer ignores payload `source` and attaches broker coordinates. A logical event may have multiple different source records. The current processor keeps envelope metadata transiently and still writes the old ClickHouse rows; no durable preservation or storage deduplication is claimed in M1A.

`KAFKA_TOPIC_GENERATION` can be omitted (unknown legacy scope), set to a manually managed token, set to `broker-id`, or set to an expected `kafka-id:<32 lowercase hex>` token. Broker mode fetches the pinned Kafka topic UUID at startup and before each publish; missing topic IDs, metadata failures and mismatches fail closed. Ordinary restarts retain the UUID, while recreation changes it. The producer stamps `source_topic_generation` with the observed UUID. A check before produce is not atomic with a concurrent topic recreation, so strict processor expectations and a Kafka ACL restricting raw-topic writes remain activation requirements. Helm passes `kafka.rawTopicGeneration`; Compose needs an explicit ingestor environment override. No random token is generated.

The consumer reads generation from each retained Kafka header, **never from current deployment configuration**: otherwise replay after topic recreation could silently relabel old data. Header absence stays null; configured current generation cannot repair unknown history. Reserved generation/tenant/schema headers must be unique, non-null UTF-8 when supplied. Tenant and schema headers must agree with the payload; they cannot override it. Legacy schema header 1 and missing headers remain supported. Missing generation remains unknown; a present empty, invalid, null or duplicated generation is rejected. Invalid or conflicting supplied header values route through existing awaited parse DLQ handling. Unversioned records with ingestion/identity metadata are rejected as inconsistent. Manual tokens still cannot be checked against topic incarnation. The opt-in broker UUID mode and processor expected-generation fence are M1B candidates awaiting Kafka runtime validation. Unknown historical generations cannot be reconstructed, and DLQ repair must retain original lineage; the administrative repair path is not implemented.

## Rollout and limits

Deploy readers first (legacy and versioned envelopes), then upgrade all ingestors with the agreed incarnation configuration, then SDKs. Old Rust readers ignore additive fields and still process scalar telemetry; old ingestors discard new IDs, so do not claim retry-safe identity through a mixed old-ingestor fleet. During rollback keep the capable ingestion boundary wherever clients require identity. Retained pre-version Kafka JSON still decodes, including timestamp alias `ts`. Invalid/unsupported envelopes use the existing awaited DLQ path rather than silently skipping records. Reposting a legacy boundary envelope with schema 2 but no ID through HTTP requires a legacy-input adapter; direct broker replay is distinct from new HTTP submission.

M1B prerequisites: accepted M1A executable tests and compatibility suites; trusted Kafka writer scope; incarnation registry and legacy policy; ledger schema/migration retaining original bytes, envelope and source; durable attempt-before-commit protocol; deterministic tenant/ID/hash conflict policy; exact acknowledged-ID test oracle; DLQ lineage/repair; tenant-scoped authorization and query isolation. M1C then owns authoritative recomputation/manifests. Current materialized views, anomaly state and alert fanout remain unchanged and retain the M0 limitations.

## Implementation map

| Area | Changed source / regression source |
| --- | --- |
| Boundary contract/hash | `ingestor/internal/model/{metric.go,envelope.go,envelope_test.go}`, `internal/validator/metric.go` |
| Kafka authority/generation | `ingestor/internal/producer/{kafka.go,envelope_test.go}` |
| HTTP compatibility regression | `ingestor/internal/handler/identity_test.go`; existing handlers/auth remain in place |
| SDK identity/retry | `sdk/go/{sdk.go,identity_test.go}` |
| Consumer wire/provenance | `processor/src/{envelope.rs,consumer.rs,main.rs}`; module tests in envelope.rs |
| Shared fixture | `contracts/scalar-v2-golden.json` |
| Configuration | `helm/observability-pipeline/{values.yaml,templates/ingestor.yaml}`, `.env.example` comments |

Validation commands and actual exit statuses: `evidence/m1a/commands.txt`. Preflight reports 3,696,697,344 bytes available versus the 4 GiB Go profile including reserve, plus unavailable cgroup limits (exit 2). Go/Rust tests, vet/race/clippy and Helm rendering remain unexecuted. All 25 historical bench/results files match their M0 inventory hashes.


Focused adversarial review: `M1A_REVIEW.md` records confirmed defects, exact pre-fix references, corrections, static evidence and unresolved limits. M1A acceptance remains **BLOCKED / NOT ACCEPTED**.

M1A validation update: source and unit contract gate accepted under the hardware-aware `rust-focused` profile. Six Rust envelope tests, 56 existing Rust unit tests, full Go ingestor/SDK suites and Helm lint/renders passed; one NAB data test remained ignored. See `HANDOVER.md` and `evidence/m1a-resume/resource-bounded.txt`. No distributed compatibility, canonical storage or end-to-end deduplication is implied.

M1B source candidate now maps client IDs to tenant-scoped `client:` keys and legacy records to broker-coordinate `source:` keys. The append-only ClickHouse attempt schema retains original Kafka JSON and trusted scalar metadata; read-time views exclude identities with divergent fingerprints. Physical ClickHouse retries remain as multiple rows. `PROCESSOR_EVENT_LEDGER_V2=false` until pinned ClickHouse and recovery tests pass. The detailed conflict, provenance, rollback and retention limits are in `M1B_LEDGER.md`; no runtime deduplication or query authorization claim is made.
