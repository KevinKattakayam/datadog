package model

import (
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
	"time"
)

func TestSharedGoldenHashes(t *testing.T) {
	data, err := os.ReadFile("../../../contracts/scalar-v2-golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Hash         string          `json:"hash"`
		CanonicalHex string          `json:"canonical_hex"`
		Envelope     json.RawMessage `json:"envelope"`
	}
	if err = json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors {
		var m Metric
		if err = json.Unmarshal(v.Envelope, &m); err != nil {
			t.Fatal(err)
		}
		// Tenant is deliberately not taken from client authority in production.
		var wire struct {
			Tenant string `json:"tenant_id"`
		}
		_ = json.Unmarshal(v.Envelope, &wire)
		canonical, err := canonicalSemanticBytes(m, wire.Tenant)
		if err != nil || hex.EncodeToString(canonical) != v.CanonicalHex {
			t.Fatalf("production canonical bytes differ: %v", err)
		}
		got, err := SemanticHash(m, wire.Tenant)
		if err != nil || got != v.Hash {
			t.Fatalf("%s != %s (%v)", got, v.Hash, err)
		}
	}
}

func TestHashSemanticsAndTrustedBoundary(t *testing.T) {
	m := Metric{Name: "cpu", Host: "h", Timestamp: 1700000000, Value: 1, Tags: map[string]string{"a": "1", "z": "2"}, EventID: "id:1", SchemaVersion: 2, TenantID: "spoof", PayloadHash: "spoof"}
	a, err := PrepareEnvelope(m, "trusted", time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	m.Tags = map[string]string{"z": "2", "a": "1"}
	m.EventID = "different"
	m.IngestedAtMS = 999
	b, err := PrepareEnvelope(m, "trusted", time.Unix(2, 0))
	if err != nil {
		t.Fatal(err)
	}
	if a.PayloadHash != b.PayloadHash || a.TenantID != "trusted" || a.PayloadHash == "spoof" {
		t.Fatal("boundary/hash contract")
	}
	other, _ := SemanticHash(m, "other")
	if other == a.PayloadHash {
		t.Fatal("tenant excluded")
	}
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		m.Value = v
		if _, err := SemanticHash(m, "trusted"); err == nil {
			t.Fatal("nonfinite accepted")
		}
	}
	m.Value = 0
	zero, _ := SemanticHash(m, "trusted")
	m.Value = math.Copysign(0, -1)
	negative, _ := SemanticHash(m, "trusted")
	if zero != negative {
		t.Fatal("negative zero")
	}
	m.Tags = nil
	nilHash, _ := SemanticHash(m, "trusted")
	m.Tags = map[string]string{}
	emptyHash, _ := SemanticHash(m, "trusted")
	if nilHash != emptyHash {
		t.Fatal("nil attributes")
	}
}

func TestLegacyIdentityAndConflicts(t *testing.T) {
	for _, id := range []string{"bad/id", "bad id", "é", strings.Repeat("x", 129)} {
		if ValidateIdentity(2, id) == nil {
			t.Fatal(id)
		}
	}
	if ValidateIdentity(2, "") == nil || ValidateIdentity(3, "id") == nil {
		t.Fatal("invalid version/id")
	}
	var m Metric
	if err := json.Unmarshal([]byte(`{"name":"cpu","host":"h","value":0,"timestamp":1,"tenant_id":"spoof","payload_hash":"spoof"}`), &m); err != nil {
		t.Fatal(err)
	}
	e, err := PrepareEnvelope(m, "auth", time.Now())
	if err != nil || e.IdentityKind != "legacy" || e.EventID != "" || e.TenantID != "auth" {
		t.Fatal(e, err)
	}
	for _, tc := range []struct{ tenant, id, hash, want string }{{"t", "a", "h", "same"}, {"t", "a", "x", "conflict"}, {"other", "a", "h", "distinct"}, {"t", "b", "h", "distinct"}, {"t", "", "h", "legacy"}} {
		if got := ClassifyIdentity("t", "a", "h", tc.tenant, tc.id, tc.hash); got != tc.want {
			t.Fatal(got, tc.want)
		}
	}
}

func TestUnicodeAndNumberDecoding(t *testing.T) {
	for _, v := range []string{`1`, `1.0`, `1e0`} {
		var m Metric
		if err := json.Unmarshal([]byte(`{"value":`+v+`}`), &m); err != nil || m.Value != 1 {
			t.Fatal(v, err)
		}
	}
	for _, s := range []string{`{"value":1,"host":"\ud800"}`, `{"value":1,"host":"\udc00"}`, "{\"value\":1,\"host\":\"\xff\"}"} {
		var m Metric
		if json.Unmarshal([]byte(s), &m) == nil {
			t.Fatal("invalid Unicode accepted")
		}
	}
	var m Metric
	if err := json.Unmarshal([]byte(`{"value":1,"host":"\ud83d\ude00"}`), &m); err != nil || m.Host != "😀" {
		t.Fatal(m, err)
	}
}

func TestSemanticFieldChangesAndTimestampPrecision(t *testing.T) {
	base := Metric{Name: "cpu", Host: "h", Value: 1, Timestamp: 1700000000}
	original, _ := SemanticHash(base, "t")
	for _, change := range []func(*Metric){func(m *Metric) { m.Unit = "ms" }, func(m *Metric) { m.Timestamp++ }, func(m *Metric) { m.Host = "other" }, func(m *Metric) { m.Value = 2 }, func(m *Metric) { m.Tags = map[string]string{"label": "é"} }} {
		m := base
		change(&m)
		h, _ := SemanticHash(m, "t")
		if h == original {
			t.Fatal("semantic field excluded")
		}
	}
	var m Metric
	if json.Unmarshal([]byte(`{"value":1,"timestamp":1700000000.5}`), &m) == nil {
		t.Fatal("fractional seconds accepted")
	}
	a := base
	a.Tags = map[string]string{"label": "é"}
	b := base
	b.Tags = map[string]string{"label": "e\u0301"}
	ah, _ := SemanticHash(a, "t")
	bh, _ := SemanticHash(b, "t")
	if ah == bh {
		t.Fatal("unexpected Unicode normalization")
	}
}

func TestEquivalentJSONFormsHashThroughBoundary(t *testing.T) {
	var want string
	for _, body := range []string{
		`{"name":"cpu","host":"h","timestamp":1700000000,"value":1}`,
		`{"name":"cpu","host":"h","timestamp":1700000000,"value":1.0,"tags":{},"unit":"","schema_version":2,"event_id":"observation"}`,
		`{"name":"cpu","host":"h","timestamp":1700000000,"value":1e0,"tags":null,"unit":null}`,
	} {
		var m Metric
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatal(err)
		}
		e, err := PrepareEnvelope(m, "auth", time.Unix(1, 0))
		if err != nil {
			t.Fatal(err)
		}
		if want == "" {
			want = e.PayloadHash
		}
		if e.PayloadHash != want {
			t.Fatal("equivalent JSON changed hash")
		}
	}
}
