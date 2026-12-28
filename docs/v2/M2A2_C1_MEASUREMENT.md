# M2A-2 C1 measurement evaluator

`scripts/m2a2_c1_measure.py` validates retained C1 measurements independently
of the processor and reducer. It consumes the fixture directory produced by
`scripts/m2a2_c1_fixture.py` and the independent reconciliation report from
`scripts/m2a2_c1_oracle.py`.

```sh
python3 scripts/m2a2_c1_measure.py arm evidence-dir \
  --correctness-report evidence-dir/reconciliation.json
python3 scripts/m2a2_c1_measure.py pair steady-evidence-dir burst-evidence-dir
```

The arm report is version 1 (`m2a2-c1-independent-measurement-v1`); the pair
report is version 1 (`m2a2-c1-matched-calibration-v1`). Both commands write
machine-readable JSON. The pair command re-evaluates each arm and binds task,
manifest, source revision, registered manifest configuration, harness digests,
binary digests, fixed processor settings, sampler settings, and task limits.

## Registered conditions and measurement rules

Each arm must retain exactly 1,600 offers for one authenticated tenant and one
partition, over the common 80-second window. Steady offers 20/s throughout;
burst offers 40/s in [0,10), [20,30), [40,50), and [60,70). Actual sender
lateness may not exceed 250 ms. Offer scheduling uses the registered monotonic
clock receipts and a bracketed monotonic-to-wall-clock anchor. Scheduled and
observed rates are reported separately. Acknowledgement timing is HTTP
acknowledgement latency and is never called durable latency.

The evaluator requires at least 80% qualifying one-second processor/cgroup and
host-resource samples, no sample gap above 2.5 seconds, fresh native statistics
for each role, and at least two distinct consumer statistics generations.
Native generation time is preserved from the client callback and is not
refreshed by sampler receipt time. A fresh zero queue is valid in steady state;
burst needs at least one positive fresh consumer queue observation during an
active burst window. Otherwise stimulus is insufficient and the outcome is
INCONCLUSIVE.

The evaluator validates process identity against the bounded-runner lifecycle,
per-sample RSS/CPU, shared cgroup observations and event counters, host-wide
swap and memory PSI, owned accounting estimates, logical payload occupancy,
detector cardinality, ClickHouse request counters/concurrency/duration, drain
frontiers, cleanup receipts, and evidence caps. Shared cgroup memory is not
described as task-exclusive. Owned categories may overlap. Amplification ratios
are emitted only for aligned observations with a positive logical payload
denominator; lifetime peaks are not combined across instants.

Some quantities are not captured by the registered instrumentation. In
particular, per-source durable timestamps and ClickHouse request duration
percentiles are unavailable. Drain-only distinct-source growth is reported as
such; end-to-end durable throughput and latency remain unavailable. Host swap
is host-wide, and the bounded runner retains a stop reason rather than a
baseline swap delta. No unavailable field is estimated or synthesized.

## Outcomes

Per-arm measurement outcomes are `PASS`, `INCONCLUSIVE`, `BLOCKED`, or `FAIL`.
Failure has precedence over admission blockage and incomplete evidence:
contradictory/malformed evidence, correctness FAIL, resource-limit events,
unsafe cleanup, or evidence-cap violations produce `FAIL`. Admission denied
before task creation produces `BLOCKED`. Missing qualifying observations or
insufficient stimulus produces `INCONCLUSIVE`. Correctness `INCOMPLETE` can
never pass an arm.

Matched-pair outcomes are `FEASIBLE`, `INCONCLUSIVE`, `BLOCKED`, or `FAIL`.
`FEASIBLE` requires correctness PASS and measurement PASS for both arms,
matched provenance and settings, registered stimulus, complete cleanup, and no
resource or evidence-cap violation. A failure in either arm or pair binding
produces `FAIL`; otherwise documented pre-execution admission denial produces
`BLOCKED`; remaining coverage/stimulus gaps produce `INCONCLUSIVE`.

The pair is descriptive and contributes zero formal baseline repetitions. A
`FEASIBLE` calibration is not overall M2A-2 acceptance and does not establish
production resource budgets or adaptive thresholds.
