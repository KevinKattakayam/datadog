package handler

import (
	"net/http"
	"strings"
	"testing"
)

func TestIdentityValidationPreservesPartialBatchContract(t *testing.T) {
	fake := newFake()
	rtr := router(fake, nil, 5<<20)
	good := strings.TrimSuffix(metricJSON("cpu.good"), "}") + `,"schema_version":2,"event_id":"stable:1"}`
	bad := strings.TrimSuffix(metricJSON("cpu.bad"), "}") + `,"schema_version":2,"event_id":"bad/id"}`
	w, r := do(t, rtr, "/ingest/batch", batchJSON(good, bad))
	if w.Code != http.StatusMultiStatus || r.Accepted != 1 || r.Skipped != 1 || len(r.Errors) != 1 || r.Errors[0].Index != 1 || r.Errors[0].Retryable {
		t.Fatal(w.Code, r)
	}
	if fake.published["tenant-a"][0].EventID != "stable:1" {
		t.Fatal("identity lost")
	}
	w, _ = do(t, rtr, "/ingest", bad)
	if w.Code != http.StatusBadRequest {
		t.Fatal(w.Code)
	}
}
