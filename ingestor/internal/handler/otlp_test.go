package handler

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/KevinKattakayam/datadog/ingestor/internal/middleware"
)

func TestOTLPAuthenticationAndValidationBeforePublish(t *testing.T) {
	const key = "otlp-test-key"
	const secondKey = "otlp-second-test-key"
	inventory := filepath.Join(t.TempDir(), "keys")
	keys := fmt.Sprintf("%x:tenant-a\n%x:tenant-b\n", sha256.Sum256([]byte(key)), sha256.Sum256([]byte(secondKey)))
	if err := os.WriteFile(inventory, []byte(keys), 0600); err != nil {
		t.Fatal(err)
	}
	auth, err := middleware.NewAPIKeyAuth(inventory, false, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	fake := newFake()
	router := gin.New()
	handler := NewIngestHandler(fake, nil, slog.Default())
	router.POST("/v1/metrics", middleware.MaxBodyBytes(4096), auth.Authenticate(), handler.IngestOTLPMetrics)
	valid := gaugeExport(time.Now().UnixNano(), `"asDouble":1.25`)
	for _, tc := range []struct {
		name, key, contentType, body string
		chunked                      bool
		status                       int
	}{
		{"missing-key", "", "application/json", valid, false, 401},
		{"invalid-key", "invalid", "application/json", valid, false, 401},
		{"protobuf", key, "application/x-protobuf", valid, false, 415},
		{"grpc", key, "application/grpc", valid, false, 415},
		{"sum", key, "application/json", strings.Replace(valid, `"gauge"`, `"sum"`, 1), false, 400},
		{"invalid-double", key, "application/json", strings.Replace(valid, "1.25", `"NaN"`, 1), false, 400},
		{"oversized-metadata", key, "application/json", strings.Replace(valid, `"test"`, `"`+strings.Repeat("a", 257)+`"`, 1), false, 400},
		{"oversized-body", key, "application/json", valid + strings.Repeat(" ", 4096), false, 413},
		{"oversized-chunked-body", key, "application/json", valid + strings.Repeat(" ", 4096), true, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/metrics", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			if tc.key != "" {
				req.Header.Set("Authorization", "Bearer "+tc.key)
			}
			if tc.chunked {
				req.ContentLength = -1
				req.TransferEncoding = []string{"chunked"}
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			if response.Code != tc.status || fake.calls != 0 {
				t.Fatalf("want status %d without publishing, got %d with %d calls", tc.status, response.Code, fake.calls)
			}
		})
	}
	for _, token := range []string{key, secondKey} {
		response, _ := do(t, router, "/v1/metrics", valid, "Authorization", "Bearer "+token)
		if response.Code != http.StatusOK {
			t.Fatalf("valid authenticated export failed: %d %s", response.Code, response.Body)
		}
	}
	if fake.count("tenant-a") != 1 || fake.count("tenant-b") != 1 || fake.count("untrusted") != 0 {
		t.Fatal("OTLP resource attributes changed the authenticated tenant attribution")
	}
}

func gaugeExport(nanos int64, point string) string {
	return fmt.Sprintf(`{"resourceMetrics":[{"resource":{"attributes":[
		{"key":"host.name","value":{"stringValue":"otlp-host"}},
		{"key":"tenant_id","value":{"stringValue":"untrusted"}}
	]},"scopeMetrics":[{"scope":{"name":"test"},"metrics":[
		{"name":"cpu.load","unit":"1","gauge":{"dataPoints":[
			{"timeUnixNano":"%d",%s}
		]}}
	]}]}]}`, nanos, point)
}

func TestOTLPGaugeRetriesUseStreamTimeAndAuthenticatedTenant(t *testing.T) {
	fake := newFake()
	engine := gin.New()
	api := NewIngestHandler(fake, nil, nil)
	engine.POST("/v1/metrics", middleware.MaxBodyBytes(4096), func(c *gin.Context) {
		c.Set(middleware.TenantContextKey, "tenant-a")
	}, api.IngestOTLPMetrics)
	now := time.Now().UnixNano()
	for _, body := range []string{
		gaugeExport(now, `"asDouble":0`),
		gaugeExport(now, `"asInt":"0"`),
		gaugeExport(now+1, `"asDouble":0`),
	} {
		request := httptest.NewRequest(http.MethodPost, "/v1/metrics", strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		if response.Code != http.StatusOK || !json.Valid(response.Body.Bytes()) {
			t.Fatalf("unexpected export response: %d %s", response.Code, response.Body)
		}
	}
	records := fake.published["tenant-a"]
	if len(records) != 3 || len(fake.published) != 1 {
		t.Fatalf("unexpected tenant routing: %v", fake.published)
	}
	if records[0].EventID != records[1].EventID || records[0].EventID == records[2].EventID ||
		records[0].Host != "otlp-host" || records[0].Value != 0 {
		t.Fatal("adapter did not preserve timestamp identity or scalar value")
	}
}

func TestOTLPGaugeRejectsInvalidScalarAndAttributeCollision(t *testing.T) {
	now := time.Now().UnixNano()
	for _, point := range []string{
		`"asDouble":0,"asInt":"0"`,
		`"asDouble":null,"asInt":"0"`,
		`"asInt":"9007199254740993"`,
		`"asDouble":1,"flags":1`,
		`"asDouble":1,"attributes":[{"key":"host.name","value":{"stringValue":"other"}}]`,
	} {
		if _, err := decodeOTLPGauges([]byte(gaugeExport(now, point))); err == nil {
			t.Fatalf("accepted invalid gauge point: %s", point)
		}
	}
}
