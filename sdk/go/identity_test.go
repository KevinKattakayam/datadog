package obsdk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type identityTransport func(*http.Request) (*http.Response, error)

func (f identityTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func identityClient() *Client {
	return &Client{maxBuffer: 10, batchSize: 10, httpClient: &http.Client{Timeout: time.Second}}
}

func TestObservationIdentityAndAttributeSnapshot(t *testing.T) {
	c := identityClient()
	tags := Tags{"a": "before"}
	m := Metric{Name: "cpu", Value: 1, Timestamp: 1, Host: "h", Tags: tags}
	if err := c.RecordMetric(m); err != nil {
		t.Fatal(err)
	}
	if err := c.RecordMetric(m); err != nil {
		t.Fatal(err)
	}
	tags["a"] = "after"
	if c.buffer[0].EventID == c.buffer[1].EventID || c.buffer[0].EventID == "" || c.buffer[0].Tags["a"] != "before" {
		t.Fatal(c.buffer)
	}
	m.EventID = "caller:1"
	if err := c.RecordMetric(m); err != nil || c.buffer[2].EventID != "caller:1" {
		t.Fatal(err)
	}
	m.EventID = "bad/id"
	if c.RecordMetric(m) == nil {
		t.Fatal("invalid identity accepted")
	}
}

func TestRetryIdentitySurvivesAmbiguousDelivery(t *testing.T) {
	for _, mode := range []string{"connection", "503", "malformed207", "invalid207"} {
		t.Run(mode, func(t *testing.T) {
			c := identityClient()
			c.endpoint = "http://example.invalid"
			_ = c.RecordMetric(Metric{Name: "cpu", Value: 1, Timestamp: 1, Host: "h"})
			batch := c.buffer
			c.buffer = nil
			if mode == "connection" {
				c.httpClient.Transport = identityTransport(func(*http.Request) (*http.Response, error) { return nil, errors.New("connection lost after write") })
			} else {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if mode == "503" {
						w.WriteHeader(503)
					} else {
						w.WriteHeader(207)
						if mode == "invalid207" {
							_, _ = w.Write([]byte(`{"accepted":0,"errors":[]}`))
						} else {
							_, _ = w.Write([]byte(`{`))
						}
					}
				}))
				defer server.Close()
				c.endpoint = server.URL
			}
			c.send(context.Background(), batch)
			if len(c.buffer) != 1 || c.buffer[0].EventID != batch[0].EventID {
				t.Fatal("retry changed identity", c.buffer)
			}
		})
	}
}

func TestPartialRetryPreservesOnlyFailedIdentity(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req BatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		w.WriteHeader(207)
		_, _ = w.Write([]byte(`{"accepted":1,"errors":[{"index":1,"retryable":true}]}`))
	}))
	defer server.Close()
	c := identityClient()
	c.endpoint = server.URL
	for i := 0; i < 2; i++ {
		_ = c.RecordMetric(Metric{Name: "cpu", Value: 1, Timestamp: 1, Host: "h"})
	}
	batch := c.buffer
	c.buffer = nil
	c.send(context.Background(), batch)
	if len(c.buffer) != 1 || c.buffer[0].EventID != batch[1].EventID || c.Stats().Sent != 1 {
		t.Fatal(c.buffer, c.Stats())
	}
	again := c.buffer
	c.buffer = nil
	c.requeue(again, 0)
	if c.buffer[0].EventID != batch[1].EventID {
		t.Fatal("repeated requeue")
	}
}

func TestIncompletePartialAcknowledgementsRetainIdentity(t *testing.T) {
	for _, body := range []string{
		`{"accepted":0,"errors":[{}]}`,
		`{"accepted":0,"errors":[{"index":0}]}`,
		`{"errors":[{"index":0,"retryable":false}]}`,
		`{"accepted":0,"errors":[{"index":null,"retryable":false}]}`,
		`{"accepted":0,"errors":[{"index":0,"retryable":null}]}`,
	} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(207); _, _ = w.Write([]byte(body)) }))
			defer server.Close()
			c := identityClient()
			c.endpoint = server.URL
			if err := c.RecordMetric(Metric{Name: "cpu", Host: "h", Value: 1, Timestamp: 1}); err != nil {
				t.Fatal(err)
			}
			batch := c.buffer
			c.buffer = nil
			if c.send(context.Background(), batch) {
				t.Fatal("ambiguous acknowledgement reported success")
			}
			if len(c.buffer) != 1 || c.buffer[0].EventID != batch[0].EventID || c.Stats().Rejected != 0 || c.Stats().Sent != 0 {
				t.Fatal(c.buffer, c.Stats())
			}
		})
	}
}

func TestSDKRejectsInvalidUTF8BeforeJSONReplacement(t *testing.T) {
	for _, m := range []Metric{
		{Name: "\xff"}, {Host: "\xff"}, {Unit: "\xff"},
		{Tags: Tags{"label": "\xff"}}, {Tags: Tags{"\xff": "value"}},
	} {
		c := identityClient()
		if c.RecordMetric(m) == nil || len(c.buffer) != 0 {
			t.Fatal("invalid UTF-8 queued")
		}
	}
}

func TestWireIdentityAndPayloadAcrossRepeatedAttempts(t *testing.T) {
	var requests []BatchRequest
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b BatchRequest
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		requests = append(requests, b)
		switch len(requests) {
		case 1:
			w.WriteHeader(503)
		case 2:
			w.WriteHeader(207)
			_, _ = w.Write([]byte(`{"accepted":1,"errors":[{"index":1,"retryable":true}]}`))
		default:
			w.WriteHeader(202)
		}
	}))
	defer server.Close()
	c := identityClient()
	c.endpoint = server.URL
	tags := Tags{"a": "initial"}
	for i := 0; i < 2; i++ {
		if err := c.RecordMetric(Metric{Name: "cpu", Value: 1, Host: "h", Timestamp: 1, Tags: tags}); err != nil {
			t.Fatal(err)
		}
	}
	tags["a"] = "changed"
	ids := []string{c.buffer[0].EventID, c.buffer[1].EventID}
	for i := 0; i < 3; i++ {
		batch := c.buffer
		c.buffer = nil
		c.send(context.Background(), batch)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 3 || len(requests[2].Metrics) != 1 {
		t.Fatal(requests)
	}
	for i, b := range requests {
		for j, m := range b.Metrics {
			want := ids[j]
			if i == 2 {
				want = ids[1]
			}
			if m.EventID != want || m.Tags["a"] != "initial" || m.SchemaVersion != 2 {
				t.Fatal(m)
			}
		}
	}
	if c.Stats().Sent != 2 || len(c.buffer) != 0 {
		t.Fatal(c.Stats())
	}
}

type brokenIdentityBody struct{}

func (brokenIdentityBody) Read(p []byte) (int, error) {
	return copy(p, `{"accepted":1,"errors":[]}`), errors.New("truncated response transport")
}
func (brokenIdentityBody) Close() error { return nil }
func TestPartialResponseReadFailureIsAmbiguous(t *testing.T) {
	c := identityClient()
	c.endpoint = "http://example.invalid"
	c.httpClient.Transport = identityTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 207, Body: brokenIdentityBody{}, Header: make(http.Header)}, nil
	})
	if err := c.RecordMetric(Metric{Name: "cpu", Value: 1, Host: "h", Timestamp: 1}); err != nil {
		t.Fatal(err)
	}
	batch := c.buffer
	c.buffer = nil
	if c.send(context.Background(), batch) || len(c.buffer) != 1 || c.buffer[0].EventID != batch[0].EventID || c.Stats().Sent != 0 {
		t.Fatal("read error lost identity")
	}
}
