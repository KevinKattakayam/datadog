# M2A-2 C1 production adapter

The fixture CLI invokes the task-owned helper operations in `scripts/m2a2_c1_infra.sh`. It runs one condition per invocation and always reports successful fixture work as `FIXTURE_COMPLETE_UNRECONCILED`; independent correctness reconciliation and formal measurement acceptance remain separate gates.

## Registered workload

Use `scripts/m2a2_c1_manifest_config.json` unchanged. It registers 1,600 identities for one authenticated tenant and partition, steady offers at 20/s for 80 seconds, or four 10-second bursts at 40/s beginning at seconds 0, 20, 40 and 60. Both conditions retain a common 80-second observation period and 10-second Kafka native-statistics interval. The sender records scheduled and actual monotonic times plus each complete bounded HTTP response, and fails if actual offer lateness exceeds 250 ms. Source payload, raw broker evidence and total retained evidence caps are 8, 16 and 32 MiB; drain is bounded to 180 seconds.

## Preconditions

Use prebuilt executable binaries. This command does not compile or download them. The ingestor and processor are the production clients; topic identity, group offset and raw observer tools are the authenticated broker evidence clients; reducer is the prebuilt M1C reducer. Every binary must be an absolute, executable regular file and not a symlink. The source revision must be a 40-character lowercase Git revision.

The `m2a2-c1` preflight independently runs immediately before task creation. It retains the 2 GiB host reserve and zero-swap-as-capacity policy. Existing task ceilings remain Kafka 768 MiB, ClickHouse 768 MiB, ingestor process-group 128 MiB RSS cancellation, processor 384 MiB and sampler 64 MiB. The C1 incremental estimate is 2.75 GiB: 1.5 GiB combined service cgroup limits, 0.5625 GiB application/sampler process cancellation ceilings, and 0.6875 GiB for concurrent broker capture, snapshot/reducer and client/daemon overhead. This is a conservative planning envelope, not measured capacity; each run still needs its own successful admission.

Example invocations (replace paths with the reviewed prebuilt binaries and use a fresh six-character suffix and current epoch timestamp for each condition):

```bash
python3 scripts/m2a2_c1_fixture.py steady --task-namespace m2a2-c1-steady-ci.Ab12Cd \
  --timestamp 1797436800 --evidence-dir /tmp/evidence-c1-steady \
  --ingestor /opt/replaylens/bin/ingestor --processor /opt/replaylens/bin/processor \
  --topicid /opt/replaylens/bin/topicid --groupoffset /opt/replaylens/bin/groupoffset \
  --rawobserver /opt/replaylens/bin/rawobserver --reducer /opt/replaylens/bin/m1c-reducer \
  --manifest-config scripts/m2a2_c1_manifest_config.json \
  --source-revision f5921dba4ec007855e1aab8045fed545f6d7d46b

python3 scripts/m2a2_c1_fixture.py burst --task-namespace m2a2-c1-burst-ci.Qr78St \
  --timestamp 1797436800 --evidence-dir /tmp/evidence-c1-burst \
  --ingestor /opt/replaylens/bin/ingestor --processor /opt/replaylens/bin/processor \
  --topicid /opt/replaylens/bin/topicid --groupoffset /opt/replaylens/bin/groupoffset \
  --rawobserver /opt/replaylens/bin/rawobserver --reducer /opt/replaylens/bin/m1c-reducer \
  --manifest-config scripts/m2a2_c1_manifest_config.json \
  --source-revision f5921dba4ec007855e1aab8045fed545f6d7d46b
```

Optional deadlines are `--readiness-seconds` (1–90), `--drain-seconds` (1–180), `--cleanup-seconds` (1–60), and `--sampler-seconds` (600–1,200). Command timeout defaults to 300 seconds; HTTP submission timeout defaults to 10 seconds. Any admission, readiness, process liveness, HTTP timing, drain, frontier, capture, snapshot verification, reducer, sampler, cleanup or evidence-cap failure makes the fixture fail and retains bounded diagnostics where safe. Cleanup failure prevents success and preserves task resources for investigation.

The adapter has only been exercised through host command-substitute regressions. Docker/Kafka/ClickHouse execution and the prebuilt reducer are not validated by those tests. A completed fixture is not correctness acceptance, a formal repeat, or permission to enable V2.
