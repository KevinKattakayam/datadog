# M1C Phase 0 acceptance and independent oracle matrix

Status: **specified, not executed**. `M1C_ARCHITECTURE_CONTRACT.md` is the proposed contract. The independent oracle must operate on synthetic sealed attempt files and exact-rational arithmetic, separate from production SQL/reducer code. It verifies ordered membership and SHA-256 bytes as well as values. For every positive row, also alter one byte of the source or manifest and require rejection. Test two authenticated tenant reader identities against any eventual authoritative read path; a caller-supplied tenant filter must not widen access.

| Case | Exact expected outcome / required evidence | First gate |
| --- | --- | --- |
| Baseline | Three distinct accepted IDs with values `1,2,3` in one tenant/name/unit/host/hour: count 3, sum 6, min 1, max 3, average 2. Day row agrees. Exact three-key membership and checksum. | C1 |
| Physical duplicate | Repeat one attempt at the same source coordinate: physical count rises, distinct source and canonical membership and all output bytes stay fixed. | C1–C2 |
| Producer retry/replay | Same tenant/ID/fingerprint at a second source coordinate and replay again: source set expands once; one canonical contribution; repeated rebuild of identical sealed manifest has same output hash. | C1–C5 |
| Same-ID conflict | Same tenant/ID with changed semantic payload: identity enters conflict set, contributes zero to every window. Neither payload wins by arrival order. | C1–C2 |
| Late conflict | Publish a prior as-of revision, then introduce a different fingerprint for its ID. Old snapshot stays immutable; new snapshot excludes ID; active-current path refuses stale revision until validated replacement. | C2–C6 |
| Out of order | Reverse physical insert order for identical set and add late event time: exact canonical and aggregate bytes remain equal. | C1–C3 |
| Window boundaries | Events at `-1`, `0`, `3_599_999`, `3_600_000` ms occupy correct half-open UTC hours; midnight/day boundaries use UTC, not local time. | C1–C3 |
| Cross-tenant same ID | Tenant A and B use identical ID and scalar payload: two independent canonical effects; A and B readers each see only own group; direct SQL/forged filter cannot cross. | C1, C4, C6 |
| Dimensional identity | Different name, unit, host or configured tag value yields separate group. Missing tag sentinel differs from empty. Unsupported tag configuration fails. | C1–C3 |
| Floating values | `0.1,0.2,0.3`, cancellation and signed-zero vectors match exact-rational final-round bits; input ordering has no effect. NaN, infinity, overflow and count overflow fail. | C1–C3 |
| Concurrent arrival | Broker receives new record during quiet-point export while processor is stopped: recorded broker frontier advances, sealed ledger/source membership does not; resumed processing yields a later snapshot. Two ledger scans must match; mismatch aborts. | C2, C5 |
| Interrupted capture/rebuild | Kill at each chunk/write boundary: no sealed snapshot or publication from incomplete work; task-owned stage and failure evidence retained; retry with same immutable inputs converges. | C2–C5 |
| Interrupted publication | Kill before and after validated marker insert: readers see old or complete new revision, never a partial stage; retry idempotent, conflicting marker rejected. | C4–C5 |
| Concurrent publishers | Two tasks target same tenant/range: one holds verified ownership, other fails without publishing; no ambiguous current revision. | C4–C5 |
| Rollback and rebuild | Append rollback marker to retained prior validated revision, then rebuild newer snapshot: reader pins exact revision each request; all three states reconcile to their manifests. | C4–C6 |
| Source corruption | Omit a source coordinate, change topic generation, substitute payload, alter physical attempt bytes, truncate chunk, or reuse rebuild ID with different body: validation fails before publication. | C1–C5 |
| Tenant authorization | Positive own-tenant reads for A and B; negative other-tenant, direct SQL, V2 ledger and staged-output reads. Administrative and publication roles remain separate. | C4–C6 |

**Acceptance rule:** C1–C4 need admitted offline/pinned-version execution before the read path can exist. C5 must prove exact acknowledged source membership, physical attempts, canonical/conflict sets, published rows and broker frontiers under replay and fault injection. C6 must prove tenant-negative access and stale-revision refusal. A live M1B view, HTTP 202, matching aggregate count, successful SQL insert or green Helm render alone is insufficient. The existing M1B nine-scenario and security results remain accepted for their exact revisions; this matrix adds M1C-specific evidence rather than restating them.
