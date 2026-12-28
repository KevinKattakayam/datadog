package middleware

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestIngestTimingRecordsOnlyObservedFirstRequestBoundaries(t *testing.T) {
	var output bytes.Buffer
	router := gin.New()
	router.Use(IngestTiming(slog.New(slog.NewJSONHandler(&output, nil))))
	router.GET("/ready", func(c *gin.Context) { c.Status(http.StatusOK) })
	router.POST("/ingest", func(c *gin.Context) {
		MarkIngestPhase(c.Request.Context(), HandlerEntered)
		c.JSON(http.StatusBadRequest, gin.H{"error": "fixture-payload"})
	})
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/ready", nil))
	if output.Len() != 0 {
		t.Fatal("readiness consumed the first-ingest trace")
	}
	for range 2 {
		req := httptest.NewRequest("POST", "/ingest", nil)
		req.Header.Set("Authorization", "Bearer fixture-secret")
		router.ServeHTTP(httptest.NewRecorder(), req)
	}
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("got %d traces, want one", len(lines))
	}
	var record map[string]any
	if err := json.Unmarshal(lines[0], &record); err != nil {
		t.Fatal(err)
	}
	entry, entryOK := record["handler_entered_ns"].(float64)
	response, responseOK := record["response_written_ns"].(float64)
	if !entryOK || !responseOK || entry < 0 || response < entry || record["status"] != float64(400) {
		t.Fatal("invalid observed phase ordering or response status")
	}
	for _, key := range []string{"auth_accepted_ns", "validation_complete_ns", "produce_started_ns", "broker_acknowledged_ns"} {
		if _, exists := record[key]; exists {
			t.Errorf("unobserved phase %q present", key)
		}
	}
	if bytes.Contains(output.Bytes(), []byte("fixture-secret")) || bytes.Contains(output.Bytes(), []byte("fixture-payload")) {
		t.Fatal("trace contains request credentials or response payload")
	}
}

func TestIngestTimingCanceledProduceRetainsReturnWithoutAcknowledgement(t *testing.T) {
	var output bytes.Buffer
	router := gin.New()
	router.Use(IngestTiming(slog.New(slog.NewJSONHandler(&output, nil))))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	router.POST("/ingest", func(c *gin.Context) {
		ctx := c.Request.Context()
		MarkIngestPhase(ctx, ProduceStarted)
		cancel()
		<-ctx.Done()
		MarkIngestPhase(ctx, ProduceReturned)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "upstream unavailable"})
	})
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/ingest", nil).WithContext(ctx))
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	started, startOK := record["produce_started_ns"].(float64)
	returned, returnOK := record["produce_returned_ns"].(float64)
	written, writeOK := record["response_written_ns"].(float64)
	if !startOK || !returnOK || !writeOK || started > returned || returned > written {
		t.Fatal("missing or out-of-order failure boundaries")
	}
	if _, exists := record["broker_acknowledged_ns"]; exists {
		t.Fatal("canceled produce reported a broker acknowledgement")
	}
}
