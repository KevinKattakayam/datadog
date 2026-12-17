# M2A-2 C1-3 independent correctness oracle

Run the evaluator only on a retained C1 fixture evidence directory:

```bash
python3 scripts/m2a2_c1_oracle.py /path/to/evidence-c1-steady
python3 scripts/m2a2_c1_oracle.py /path/to/evidence-c1-burst --output /path/to/c1-burst-reconciliation.json
```

The default report is `EVIDENCE_DIR/reconciliation.json`. Exit status 0 means **correctness PASS for this fixture**; 1 means `INCOMPLETE`, `FAIL`, or contradictory evidence; 2 means the requested report path itself is unsafe. This report does not classify calibration feasibility, measurement validity, formal repeats, budgets, or overall M2A-2 acceptance.

## Independent checks

The oracle regenerates the frozen 1,600-identity manifest from the registered seed, task suffix and timestamp, verifies the unchanged manifest configuration digest, and checks the steady or four-window burst schedule. It reclassifies retained HTTP responses and checks response hashes, actual offer timing and the 250 ms lateness limit. Ambiguous and retryable outcomes remain visible and cannot count toward definitive acknowledgements.

Broker membership comes only from `broker-records.jsonl`: actual topic, partition, offset, original Kafka payload bytes and trusted base64 headers. The evaluator verifies tenant and topic-generation metadata, semantic scalar hashes, exact identity membership, unique coordinates, decoded payload limits, and the retained capture summary. It never maps event ordinal to broker offset. It compares the broker frontier from drain and final capture with the sealed snapshot frontier and requires all 1,600 offsets, committed-next equal to log-end, and empty alert/DLQ topics.

It independently runs the accepted M1C snapshot verifier over the sealed snapshot; binds snapshot tenant, window and source revision; compares every durable source coordinate and physical ledger attempt to raw broker evidence; and checks canonical identity membership and conflict absence. Repeated physical attempts at an existing source coordinate are counted as physical retries while retaining one canonical logical effect.

Expected hour/day aggregate rows are calculated by the accepted exact-rational M1C reference implementation from the independently reconciled sealed attempts. The sealed reducer package is validated separately and its count, sum, minimum, maximum, average and semantic checksum are compared to the reference output. A successful reducer command alone is never treated as an oracle result.

## Outcomes

- `PASS`: all 1,600 identities are definitively acknowledged and independently present in broker, durable source, canonical, sealed snapshot and reducer evidence; frontiers and aggregates reconcile exactly.
- `INCOMPLETE`: required execution evidence or population coverage is absent, or HTTP responses remain partial/ambiguous. No correctness PASS is issued.
- `FAIL`: evidence is malformed, stale, contradictory, crosses tenant/topic/revision scope, contains unexpected effects, has incorrect aggregates, or fails an integrity check.

The report records fixture and manifest identity, SHA-256 provenance for retained receipts and reducer outputs, individual invariant results, expected and observed counts, missing/unexpected identities, duplicate coordinates, physical retries, conflicts, frontiers, snapshot component hashes, and aggregate rows. The aggregate block itself binds tenant, window, source revision, topic generation, partition and observed committed/log-end frontier. The oracle does not infer FEASIBLE/INCONCLUSIVE/BLOCKED/FAIL calibration classifications.

`scripts/test_m2a2_c1_oracle.py` creates explicitly synthetic fixtures, including a full 1,600-identity case. These command-free fixtures validate reconciliation logic and are not runtime evidence. Broker-backed validation still requires separately admitted production binaries and hosted raw-artifact review.
