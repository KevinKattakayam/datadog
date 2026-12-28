"""Synthetic C1 oracle fixtures; these are test data, never runtime evidence."""
import base64
import contextlib
import copy
import hashlib
import json
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0,str(Path(__file__).parent))
from m1c_publication import reference_from_c2, _rollup_bytes
from m1c_snapshot_export import capture, verify
from m2a2_c1_oracle import reconcile
from m2a2_c1_schedule import generate, schedule
from m2a2_smoke_fixture import semantic_hash
from test_m1c_reference import attempt

REV="a"*40
GEN="kafka-id:"+"0"*32
TASK="m2a2-c1-steady-ci.Ab12Cd"

def compact(obj): return json.dumps(obj,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()
def sha(data): return hashlib.sha256(data).hexdigest()

class Scan:
    def __init__(self,rows): self.rows_data=rows;self.calls=0
    def count(self): return len(self.rows_data)
    def rows(self):
        self.calls+=1
        yield from copy.deepcopy(self.rows_data)

class Guard:
    def __init__(self,topic,frontier,task=TASK): self.topic=topic;self.frontier=frontier;self.boundary={"kind":"broker-quiet-v1","task_id":task,
      "active_ledger_inserts":0,"stopped_processors":[{"monitor_pid":123,"group_id":456,"group_stopped":True}]}
    def verify(self): return self.boundary
    @contextlib.contextmanager
    def hold(self): yield self.boundary
    def frontiers(self): return [copy.deepcopy(self.frontier)]

def make_reducer(snapshot, directory, revision=REV):
    c2=verify(snapshot); reference=reference_from_c2(snapshot,c2,[])
    rows=[]
    for row in reference["rows"]:
        result={key:row[key] for key in ("tenant_id","name","unit","host","tag_dimensions","window","start_ms","count")}
        for field in ("sum","min","max","average"):
            value=float.fromhex(row[field+"_hex"])
            result[field+"_bits"]=struct.pack(">d",0.0 if value==0 else value).hex()
        rows.append(result)
    output=compact({"rows":rows,"semantic_sha256":reference["semantic_sha256"]})+b"\n"
    ident={"format_version":1,"snapshot_id":c2["snapshot_id"],"aggregation_contract_version":1,
           "code_revision":revision,"dimension_tags":[]}
    identity_bytes=json.dumps(ident,ensure_ascii=False,separators=(",",":")).encode()
    rebuild_id=sha(b"m1c.rebuild.v1\0"+identity_bytes)
    semantic={**ident,"row_count":len(rows),"output_sha256":sha(output),
              "semantic_sha256":reference["semantic_sha256"]}
    directory.mkdir(parents=True,exist_ok=True)
    rebuild=directory/("rebuild-"+rebuild_id);rebuild.mkdir()
    (rebuild/"manifest.json").write_bytes(compact({"format_version":1,"status":"sealed","rebuild_id":rebuild_id,"semantic":semantic})+b"\n")
    (rebuild/"rows.json").write_bytes(output)
    (directory.parent/"reducer-result-path.txt").write_text("/tmp/task/rebuilds-c1/"+rebuild.name+"\n")
    return rebuild

def build_fixture(root, *, arm="steady", retry=False, permute_offsets=False,
                  alter_ledger_payload=False):
    root.mkdir(parents=True)
    task=TASK if arm=="steady" else "m2a2-c1-burst-ci.Ab12Cd"
    run=task.rsplit(".",1)[1];timestamp=1_700_000_000;topic=task+".raw"
    manifest=generate(run,timestamp,now=timestamp);manifest.update({"task_id":task,"arm":arm,
      "schedule_seconds":schedule(arm),"source_revision":REV,
      "manifest_config_sha256":sha((Path(__file__).with_name("m2a2_c1_manifest_config.json")).read_bytes())})
    (root/"manifest.json").write_bytes(compact(manifest)+b"\n")
    config=Path(__file__).with_name("m2a2_c1_manifest_config.json").read_bytes()
    (root/"registered-manifest-config.json").write_bytes(config)
    start=1000.0;offers=[];broker=[];ledger=[];coord_by_id={}
    clock_anchor={"unix_ns":timestamp*1_000_000_000,
                  "monotonic_ns":int(start*1_000_000_000),"uncertainty_ns":1000}
    for i,item in enumerate(manifest["records"]):
        event=json.loads(item["body"]);digest=semantic_hash(event,"tenant-a")
        response=b'{"accepted":1}'
        offset=(1599-i if permute_offsets else i)
        offset_seconds=schedule(arm)[i];sent=start+offset_seconds;completed=sent+0.010
        ingested_at_ms=timestamp*1000+int(offset_seconds*1000)+5
        full={**event,"tenant_id":"tenant-a","payload_hash":digest,
              "identity_kind":"client","ingested_at_ms":ingested_at_ms}
        payload=compact(full)+b"\n"
        headers={k:base64.b64encode(v.encode()).decode() for k,v in {
          "tenant_id":"tenant-a","schema_version":"2","source_topic_generation":GEN}.items()}
        broker.append({"topic":topic,"partition":0,"offset":offset,
          "payload_base64":base64.b64encode(payload).decode(),"headers_base64":headers})
        coord_by_id[item["event_id"]]=offset
        event_row=attempt(i+1,item["event_id"],float(event["value"]),tenant="tenant-a",offset=offset,
          generation=GEN,timestamp=timestamp*1000,name=event["name"],unit=event["unit"],host=event["host"],
          tags=event["tags"],topic=topic)
        event_row["ingestion_ts_ms"]=ingested_at_ms
        ledger_payload=payload.decode()
        if alter_ledger_payload and i==0:
            ledger_payload=ledger_payload.replace(",", ", ", 1)
        event_row["payload_json"]=ledger_payload
        ledger.append(event_row)
        offers.append({"event_id":item["event_id"],"scheduled_offset_seconds":offset_seconds,
          "scheduled_monotonic":sent,"offered_monotonic":sent,"completed_monotonic":completed,
          "acknowledgement":"acknowledged","http_status":202,"response_bytes_observed":len(response),
          "response_sha256":sha(response),"response_complete":True,
          "response_body_base64":base64.b64encode(response).decode(),"sender_error":None})
    if retry:
        duplicate=copy.deepcopy(ledger[0]);duplicate["attempt_row_id"]="00000000-0000-0000-0000-00000000ffff";duplicate["written_at_ms"]+=1
        ledger.append(duplicate)
    receipt={"version":1,"task_id":task,"arm":arm,"window_seconds":80,"start_monotonic":start,"receipts":offers}
    (root/"offer-receipts.json").write_bytes(compact(receipt)+b"\n")
    (root/"broker-records.jsonl").write_bytes(b"".join(compact(r)+b"\n" for r in broker))
    raw_path=root/"broker-records.jsonl"
    (root/"broker-records-summary.json").write_bytes(compact({"version":1,"records":len(broker),
       "source_bytes":sum(len(base64.b64decode(r["payload_base64"])) for r in broker),
       "evidence_bytes":raw_path.stat().st_size,"coordinates_unique":True,"topic":topic,"partition":0})+b"\n")
    (root/"topic-generation.txt").write_text(GEN+"\n")
    alertgen="kafka-id:"+"1"*32;dlqgen="kafka-id:"+"2"*32
    frontiers=[{"topic":topic,"generation":GEN,"partition":0,"log_end_next_offset":1600,"committed_next_offset":1600},
      {"topic":task+".alerts","generation":alertgen,"partition":0,"log_end_next_offset":0},
      {"topic":task+".dlq","generation":dlqgen,"partition":0,"log_end_next_offset":0}]
    (root/"frontier-current.json").write_bytes(compact({"version":1,"task_id":task,
      "observed_unix_ns":2_100_000_000,"frontiers":frontiers})+b"\n")
    ledger_observed=1_500_000_000
    (root/"drain-result.json").write_bytes(compact({"version":1,"task_id":task,"drained":True,
      "drain_started_unix_ns":1_000_000_000,"completed_unix_ns":2_000_000_000,"final_frontiers":frontiers,
      "ledger":{"version":1,"task_id":task,"observed_unix_ns":ledger_observed,
                "physical_attempts":len(ledger),"distinct_sources":1600}})+b"\n")
    (root/"ledger-count-final.json").write_bytes(compact({"version":1,"task_id":task,
      "observed_unix_ns":ledger_observed,"physical_attempts":len(ledger),"distinct_sources":1600})+b"\n")
    stages=[{"name":name,"status":"PASS"} for name in ("admission","manifest","task","services","readiness",
      "clients","sampler","offer","drain","capture","sampler_shutdown")]
    outcome={"version":1,"task_id":task,"arm":arm,"status":"FIXTURE_COMPLETE_UNRECONCILED","cleanup":"PASS",
      "manifest":"manifest.json","stages":stages,
      "schedule_clock_anchor":clock_anchor,
      "schedule_elapsed_seconds":80.0,
      "receipts":"offer-receipts.json","capture":{"topic_generation":GEN,"partition_count":1,
      "coordinates":[{"partition":0,"offset":i} for i in range(1600)]}}
    (root/"outcome.json").write_bytes(compact(outcome)+b"\n")
    for i,row in enumerate(ledger): row["attempt_row_id"]="00000000-0000-0000-0000-"+f"{i+1:012x}"
    snapshot=capture(Scan(ledger),Guard(topic,{"source_topic":topic,"source_generation":GEN,
       "generation_known":1,"source_partition":0,"committed_next_offset":1600,"log_end_next_offset":1600},task),
       root/"snapshots",["tenant-a"],(timestamp*1000,timestamp*1000+80000),source_revision=REV)
    c2=verify(snapshot)
    (root/"snapshot-capture.json").write_bytes(compact({"snapshot_id":c2["snapshot_id"],"snapshot_dir":str(snapshot)})+b"\n")
    (root/"snapshot-verified.json").write_bytes(compact({"snapshot_id":c2["snapshot_id"],"verified":True})+b"\n")
    (root/"ingestor-runner-status.json").write_bytes(compact({"monitor_pid":122,"group_id":455,"group_stopped":True})+b"\n")
    (root/"ingestor-identity.json").write_bytes(compact({"task_id":task,"role":"ingestor","monitor_pid":122,
      "monitor_start_ticks":"1","status_file":"/tmp/"+task+"/ingestor-runner-status.json"})+b"\n")
    (root/"processor-runner-status.json").write_bytes(compact({"monitor_pid":123,"group_id":456,"group_stopped":True})+b"\n")
    (root/"processor-identity.json").write_bytes(compact({"task_id":task,"role":"processor","monitor_pid":123,
      "monitor_start_ticks":"1","status_file":"/tmp/"+task+"/processor-runner-status.json"})+b"\n")
    (root/"sampler-runner-status.json").write_bytes(compact({"monitor_pid":321,"group_id":654,"group_stopped":True})+b"\n")
    (root/"sampler-identity.json").write_bytes(compact({"task_id":task,"role":"sampler","monitor_pid":321,
      "monitor_start_ticks":"1","status_file":"/tmp/"+task+"/sampler-runner-status.json"})+b"\n")
    (root/"host-process-registered.tsv").write_text("".join(
      f"{pid}{chr(9)}/tmp/{task}/{role}-runner-status.json{chr(10)}"
      for role,pid in (("ingestor",122),("processor",123),("sampler",321))))
    make_reducer(snapshot,root/"rebuilds-c1")
    return root


def mutate_first_broker_event(root, update):
    path=root/"broker-records.jsonl"
    rows=[json.loads(line) for line in path.read_text().splitlines()]
    event=json.loads(base64.b64decode(rows[0]["payload_base64"]))
    update(event)
    rows[0]["payload_base64"]=base64.b64encode(compact(event)+b"\n").decode()
    path.write_bytes(b"".join(compact(row)+b"\n" for row in rows))


def mutate_first_broker_raw(root, update):
    path=root/"broker-records.jsonl"
    rows=[json.loads(line) for line in path.read_text().splitlines()]
    raw=base64.b64decode(rows[0]["payload_base64"])
    rows[0]["payload_base64"]=base64.b64encode(update(raw)).decode()
    path.write_bytes(b"".join(compact(row)+b"\n" for row in rows))


def snapshot_payloads(root):
    snapshot=next((root/"snapshots").glob("snapshot-*"))
    manifest=json.loads((snapshot/"manifest.json").read_text())
    result={}
    for item in manifest["semantic"]["chunks"]:
        for line in (snapshot/item["path"]).read_text().splitlines():
            row=json.loads(line)
            coord=(row["source_partition"],row["source_offset"])
            result[coord]=row["payload_json"].encode("utf-8")
    return result


class C1IndependentOracleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp=tempfile.TemporaryDirectory(prefix="c1-oracle-synthetic-")
        cls.base=Path(cls.temp.name)/"complete"
        build_fixture(cls.base)
    @classmethod
    def tearDownClass(cls): cls.temp.cleanup()
    def copy(self):
        td=tempfile.TemporaryDirectory(prefix="c1-oracle-case-");self.addCleanup(td.cleanup)
        out=Path(td.name)/"evidence";shutil.copytree(self.base,out);return out
    def eval(self,root): return reconcile(root)
    def test_valid_complete_full_size_1600_identity_fixture_passes(self):
        root=self.copy(); report=self.eval(root)
        self.assertEqual(report["correctness_outcome"],"PASS",report["reasons"])
        rows=[json.loads(line) for line in (root/"broker-records.jsonl").read_text().splitlines()]
        event=json.loads(base64.b64decode(rows[0]["payload_base64"]))
        self.assertEqual(event["identity_kind"],"client")
        self.assertIs(type(event["ingested_at_ms"]),int)
        self.assertEqual(len(rows),1600)
        self.assertEqual(report["membership"]["broker_count"],1600)
        self.assertEqual(report["membership"]["canonical_count"],1600)
        self.assertEqual(report["aggregates"]["windows"],["day","hour"])
        self.assertEqual(len(report["aggregates"]["expected_rows"]),2)
        for aggregate in report["aggregates"]["expected_rows"]:
            self.assertEqual(aggregate["count"],1600)
            self.assertEqual(aggregate["sum_hex"],float(1600).hex())
            self.assertEqual(aggregate["min_hex"],float(1).hex())
            self.assertEqual(aggregate["max_hex"],float(1).hex())
            self.assertEqual(aggregate["average_hex"],float(1).hex())
        scope=report["aggregates"]["scope"]
        self.assertEqual(scope,{"tenant":"tenant-a","window":{"start_ms":1_700_000_000_000,
          "end_ms":1_700_000_080_000},"source_revision":REV,"topic":TASK+".raw",
          "topic_generation":GEN,"partition":0,"committed_next_offset":1600,
          "log_end_next_offset":1600})
        provenance=report["provenance"]["evidence_sha256"]
        self.assertIn("broker-records-summary.json",provenance)
        self.assertEqual(provenance["manifest.json"],sha((self.base/"manifest.json").read_bytes()))
        self.assertEqual(provenance["rebuilds-c1/"+next((self.base/"rebuilds-c1").glob("rebuild-*")).name+
          "/rows.json"],sha((next((self.base/"rebuilds-c1").glob("rebuild-*"))/"rows.json").read_bytes()))
    def test_event_identity_is_joined_to_observed_coordinates_not_ordinal(self):
        td=tempfile.TemporaryDirectory();self.addCleanup(td.cleanup)
        root=build_fixture(Path(td.name)/"permuted",permute_offsets=True)
        self.assertEqual(self.eval(root)["correctness_outcome"],"PASS")
    def test_burst_condition_uses_registered_four_window_schedule(self):
        td=tempfile.TemporaryDirectory();self.addCleanup(td.cleanup);root=build_fixture(Path(td.name)/"burst",arm="burst")
        report=self.eval(root)
        self.assertEqual(report["correctness_outcome"],"PASS",report["reasons"])
        self.assertEqual(report["fixture"]["arm"],"burst")

    def test_synthetic_broker_events_match_actual_production_wire_and_ledger_bytes(self):
        root=self.copy()
        report=self.eval(root)
        self.assertEqual(report["correctness_outcome"],"PASS",report["reasons"])
        snapshot=snapshot_payloads(root)
        broker={}
        for line in (root/"broker-records.jsonl").read_text().splitlines():
            row=json.loads(line)
            broker[(row["partition"],row["offset"])]=base64.b64decode(row["payload_base64"])
        self.assertEqual(snapshot,broker)

    def test_missing_and_invalid_production_identity_kind_fail(self):
        mutations=(lambda event:event.pop("identity_kind"),
                   lambda event:event.update(identity_kind="legacy"),
                   lambda event:event.update(identity_kind=2))
        for mutate in mutations:
            root=self.copy();mutate_first_broker_event(root,mutate)
            report=self.eval(root)
            self.assertEqual(report["correctness_outcome"],"FAIL")

    def test_missing_and_invalid_ingested_at_ms_fail_closed(self):
        mutations=(lambda event:event.pop("ingested_at_ms"),
                   lambda event:event.update(ingested_at_ms="1797520568542"),
                   lambda event:event.update(ingested_at_ms=True),
                   lambda event:event.update(ingested_at_ms=1.5),
                   lambda event:event.update(ingested_at_ms=None),
                   lambda event:event.update(ingested_at_ms=0),
                   lambda event:event.update(ingested_at_ms=-1),
                   lambda event:event.update(ingested_at_ms=253402300800000),
                   lambda event:event.update(ingested_at_ms=10**100))
        for mutate in mutations:
            root=self.copy();mutate_first_broker_event(root,mutate)
            self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")

    def test_ingested_at_ms_must_fall_inside_offer_ack_clock_bridge(self):
        root=self.copy()
        mutate_first_broker_event(root,lambda event:event.update(ingested_at_ms=1700000010000))
        report=self.eval(root)
        self.assertEqual(report["correctness_outcome"],"FAIL")
        self.assertIn("outside its authenticated offer/ack interval",report["reasons"][0])

    def test_unexpected_missing_semantic_fields_and_changed_trust_values_fail(self):
        mutations=(lambda event:event.update(unregistered="field"),
                   lambda event:event.pop("name"),
                   lambda event:event.update(tenant_id="tenant-b"),
                   lambda event:event.update(payload_hash="sha256:scalar-v2:"+"0"*64),
                   lambda event:event.update(timestamp=True),
                   lambda event:event.update(tags={"shape":1}))
        for mutate in mutations:
            root=self.copy();mutate_first_broker_event(root,mutate)
            self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")

    def test_duplicate_json_keys_in_broker_payload_fail(self):
        root=self.copy()
        mutate_first_broker_raw(root,lambda raw:raw.replace(
            b'"identity_kind":"client"',
            b'"identity_kind":"client","identity_kind":"client"',1))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")

    def test_changed_physical_ledger_payload_bytes_fail_against_original_broker_bytes(self):
        with tempfile.TemporaryDirectory() as td:
            root=build_fixture(Path(td)/"altered-ledger",alter_ledger_payload=True)
            report=self.eval(root)
            self.assertEqual(report["correctness_outcome"],"FAIL")
            self.assertIn("physical ledger attempt differs from original broker source",report["reasons"][0])
    def test_physical_retry_attempt_does_not_create_duplicate_logical_effect(self):
        td=tempfile.TemporaryDirectory();self.addCleanup(td.cleanup);root=build_fixture(Path(td.name)/"retry",retry=True)
        report=self.eval(root)
        self.assertEqual(report["correctness_outcome"],"PASS",report["reasons"])
        self.assertEqual(report["membership"]["physical_attempt_count"],1601)
        self.assertEqual(report["membership"]["physical_retry_attempts"],1)
        self.assertEqual(report["membership"]["canonical_count"],1600)
    def test_missing_acknowledged_identity_retained_as_incomplete(self):
        root=self.copy();p=root/"offer-receipts.json";r=json.loads(p.read_text());row=r["receipts"][4]
        row.update({"acknowledgement":"ambiguous","http_status":None,"response_bytes_observed":None,
                    "response_sha256":None,"response_body_base64":None,"response_complete":False})
        p.write_text(json.dumps(r));out=self.eval(root)
        self.assertEqual(out["correctness_outcome"],"INCOMPLETE")
    def test_unexpected_broker_identity_fails(self):
        root=self.copy();p=root/"broker-records.jsonl";rows=[json.loads(x) for x in p.read_text().splitlines()]
        event=json.loads(base64.b64decode(rows[0]["payload_base64"]));event["event_id"]="m2a2:c1:Ab12Cd:9999"
        rows[0]["payload_base64"]=base64.b64encode(compact(event)+b"\n").decode();p.write_text("".join(json.dumps(x)+"\n" for x in rows))
        out=self.eval(root);self.assertEqual(out["correctness_outcome"],"FAIL")
    def test_duplicate_source_coordinate_fails(self):
        root=self.copy();p=root/"broker-records.jsonl";rows=p.read_text().splitlines();rows.append(rows[0]);p.write_text("\n".join(rows)+"\n")
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_missing_broker_identity_is_incomplete_not_acknowledged_by_http(self):
        root=self.copy();p=root/"broker-records.jsonl";rows=[json.loads(x) for x in p.read_text().splitlines()][:-1]
        data=b"".join(compact(x)+b"\n" for x in rows);p.write_bytes(data)
        summary=root/"broker-records-summary.json";s=json.loads(summary.read_text());s["records"]=1599
        s["source_bytes"]=sum(len(base64.b64decode(r["payload_base64"])) for r in rows);s["evidence_bytes"]=len(data)
        summary.write_text(json.dumps(s))
        self.assertEqual(self.eval(root)["correctness_outcome"],"INCOMPLETE")
    def test_wrong_trusted_tenant_fails(self):
        root=self.copy();p=root/"broker-records.jsonl";rows=[json.loads(x) for x in p.read_text().splitlines()]
        headers=rows[0]["headers_base64"];headers["tenant_id"]=base64.b64encode(b"tenant-b").decode()
        rows[0]["headers_base64"]=headers;p.write_text("".join(json.dumps(x)+"\n" for x in rows))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_semantic_payload_mismatch_fails(self):
        root=self.copy();p=root/"broker-records.jsonl";rows=[json.loads(x) for x in p.read_text().splitlines()]
        event=json.loads(base64.b64decode(rows[0]["payload_base64"]));event["value"]=9
        rows[0]["payload_base64"]=base64.b64encode(compact(event)+b"\n").decode();p.write_text("".join(json.dumps(x)+"\n" for x in rows))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_wrong_topic_generation_or_partition_fails(self):
        for field,value in (("generation","kafka-id:"+"f"*32),("partition",1)):
            root=self.copy();p=root/"frontier-current.json";d=json.loads(p.read_text());d["frontiers"][0][field]=value;p.write_text(json.dumps(d))
            self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_partial_and_ambiguous_acknowledgement_are_not_pass(self):
        for disposition,status,body in (("retryable",503,b'{"busy":true}'),("ambiguous",None,None)):
            root=self.copy();p=root/"offer-receipts.json";d=json.loads(p.read_text());r=d["receipts"][0]
            r["acknowledgement"]=disposition;r["http_status"]=status;r["response_complete"]=body is not None
            r["response_bytes_observed"]=len(body) if body is not None else None
            r["response_sha256"]=sha(body) if body is not None else None
            r["response_body_base64"]=base64.b64encode(body).decode() if body is not None else None
            p.write_text(json.dumps(d));self.assertEqual(self.eval(root)["correctness_outcome"],"INCOMPLETE")
    def test_missing_durable_source_fails(self):
        root=self.copy();p=root/"ledger-count-final.json";d=json.loads(p.read_text());d["distinct_sources"]=1599;p.write_text(json.dumps(d))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_duplicate_canonical_logical_effect_fails(self):
        root=self.copy();snapshot=next((root/"snapshots").glob("snapshot-*"));p=snapshot/"canonical.json"
        rows=json.loads(p.read_text());rows.append(copy.deepcopy(rows[0]));p.write_text(json.dumps(rows))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_unexpected_dlq_observation_fails(self):
        root=self.copy();p=root/"frontier-current.json";d=json.loads(p.read_text());d["frontiers"][2]["log_end_next_offset"]=1;p.write_text(json.dumps(d))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_unexpected_conflict_component_is_rejected(self):
        root=self.copy();snapshot=next((root/"snapshots").glob("snapshot-*"));p=snapshot/"conflicts.json"
        p.write_text(json.dumps([{"tenant_id":"tenant-a","logical_key":"client:unexpected","variant_count":2}]))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_premature_or_incomplete_committed_frontier_is_incomplete(self):
        root=self.copy();p=root/"frontier-current.json";d=json.loads(p.read_text());d["frontiers"][0]["committed_next_offset"]=1599
        p.write_text(json.dumps(d));p=root/"drain-result.json";r=json.loads(p.read_text());r["final_frontiers"][0]["committed_next_offset"]=1599;p.write_text(json.dumps(r))
        self.assertEqual(self.eval(root)["correctness_outcome"],"INCOMPLETE")

    def test_durable_count_observation_timestamps_are_required_and_reconciled(self):
        root=self.copy();p=root/"drain-result.json";d=json.loads(p.read_text())
        d["ledger"].pop("observed_unix_ns");p.write_text(json.dumps(d))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
        root=self.copy();p=root/"ledger-count-final.json";d=json.loads(p.read_text())
        d["observed_unix_ns"]+=1;p.write_text(json.dumps(d))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_incorrect_count_sum_min_max_average_reducer_outputs_fail(self):
        for field,value in (("count",1599),("sum_bits","0000000000000000"),("min_bits","0000000000000000"),
                            ("max_bits","0000000000000000"),("average_bits","0000000000000000")):
            root=self.copy();rebuild=next((root/"rebuilds-c1").glob("rebuild-*"));p=rebuild/"rows.json";d=json.loads(p.read_text())
            d["rows"][0][field]=value;p.write_text(json.dumps(d))
            self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL",field)
    def test_corrupted_snapshot_component_and_invalid_provenance_fail(self):
        root=self.copy();snap=next((root/"snapshots").glob("snapshot-*"));chunk=next((snap/"chunks").glob("*.jsonl"));chunk.write_bytes(chunk.read_bytes()+b"x")
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
        root=self.copy();snap=next((root/"snapshots").glob("snapshot-*"));p=snap/"manifest.json";d=json.loads(p.read_text());d["semantic"]["source_revision"]="b"*40;p.write_text(json.dumps(d))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_incorrect_reducer_provenance_fails(self):
        root=self.copy();rebuild=next((root/"rebuilds-c1").glob("rebuild-*"));p=rebuild/"manifest.json";d=json.loads(p.read_text());d["semantic"]["code_revision"]="b"*40;p.write_text(json.dumps(d))
        self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_missing_and_malformed_evidence_fail_closed(self):
        root=self.copy();(root/"broker-records.jsonl").unlink();self.assertEqual(self.eval(root)["correctness_outcome"],"INCOMPLETE")
        root=self.copy();(root/"manifest.json").write_text("{");self.assertEqual(self.eval(root)["correctness_outcome"],"FAIL")
    def test_repeated_evaluation_is_deterministic(self):
        root=self.copy();self.assertEqual(self.eval(root),self.eval(root))
    def test_cli_writes_machine_readable_report_and_exit_status(self):
        root=self.copy();output=root/"oracle-report.json"
        result=subprocess.run([sys.executable,str(Path(__file__).with_name("m2a2_c1_oracle.py")),
          str(root),"--output",str(output)],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr+result.stdout)
        first=output.read_bytes()
        self.assertEqual(json.loads(first)["correctness_outcome"],"PASS")
        result=subprocess.run([sys.executable,str(Path(__file__).with_name("m2a2_c1_oracle.py")),
          str(root),"--output",str(output)],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr+result.stdout)
        self.assertEqual(output.read_bytes(),first)


if __name__=="__main__": unittest.main()
