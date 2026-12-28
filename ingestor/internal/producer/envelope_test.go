package producer

import (
	"encoding/json"
	"github.com/KevinKattakayam/datadog/ingestor/internal/model"
	"os"
	"strings"
	"testing"
)

func TestBrokerTopicIncarnationResolution(t *testing.T) {
	id := [16]byte{1, 2, 3}
	want := "kafka-id:010203" + strings.Repeat("00", 13)
	for _, configured := range []string{"broker-id", want} {
		got, err := resolveConfiguredGeneration(configured, id)
		if err != nil || got != want {
			t.Fatalf("%q: got %q, %v", configured, got, err)
		}
	}
	for _, configured := range []string{"kafka-id:" + strings.Repeat("00", 16), "manual"} {
		if _, err := resolveConfiguredGeneration(configured, id); err == nil {
			t.Fatalf("accepted mismatched incarnation %q", configured)
		}
	}
	if _, err := resolveConfiguredGeneration("broker-id", [16]byte{}); err == nil {
		t.Fatal("accepted missing broker UUID")
	}
}

func TestRecordUsesAuthenticatedTenantAndDoesNotInventOffsets(t *testing.T) {
	p := &KafkaProducer{topic: "metrics.raw", topicGeneration: "prod:epoch-1"}
	m := model.Metric{Name: "cpu", Host: "h", Value: 1, Timestamp: 1, SchemaVersion: 2, EventID: "id", TenantID: "spoof", PayloadHash: "spoof"}
	r, err := p.record("auth", &m)
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	if err = json.Unmarshal(r.Value, &wire); err != nil {
		t.Fatal(err)
	}
	if wire["tenant_id"] != "auth" || wire["payload_hash"] == "spoof" || wire["schema_version"] != float64(2) {
		t.Fatal(wire)
	}
	for _, k := range []string{"source", "kafka_offset", "kafka_partition"} {
		if _, ok := wire[k]; ok {
			t.Fatal("invented provenance", k)
		}
	}
	found := false
	for _, h := range r.Headers {
		if h.Key == "source_topic_generation" && string(h.Value) == "prod:epoch-1" {
			found = true
		}
	}
	if !found {
		t.Fatal("generation not retained in record headers")
	}
	if m.TenantID != "spoof" {
		t.Fatal("caller mutated")
	}
}

func TestGoldenVectorsThroughProductionKafkaSerialization(t *testing.T) {
	data, err := os.ReadFile("../../../contracts/scalar-v2-golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var vs []struct {
		Hash     string          `json:"hash"`
		Envelope json.RawMessage `json:"envelope"`
	}
	if err = json.Unmarshal(data, &vs); err != nil {
		t.Fatal(err)
	}
	p := &KafkaProducer{topic: "metrics.raw", topicGeneration: "prod:epoch-1"}
	for _, v := range vs {
		var m model.Metric
		if err = json.Unmarshal(v.Envelope, &m); err != nil {
			t.Fatal(err)
		}
		var expected struct {
			Tenant string `json:"tenant_id"`
		}
		if err = json.Unmarshal(v.Envelope, &expected); err != nil {
			t.Fatal(err)
		}
		r, err := p.record(expected.Tenant, &m)
		if err != nil {
			t.Fatal(err)
		}
		var wire struct {
			Hash   string `json:"payload_hash"`
			ID     string `json:"event_id"`
			Tenant string `json:"tenant_id"`
		}
		if err = json.Unmarshal(r.Value, &wire); err != nil {
			t.Fatal(err)
		}
		if wire.Hash != v.Hash || wire.ID != m.EventID || wire.Tenant != expected.Tenant {
			t.Fatal(wire)
		}
		var decoded model.Metric
		if err = json.Unmarshal(r.Value, &decoded); err != nil {
			t.Fatal(err)
		}
		hash, err := model.SemanticHash(decoded, wire.Tenant)
		if err != nil || hash != v.Hash {
			t.Fatal("serialization changed semantics", err)
		}
	}
}
