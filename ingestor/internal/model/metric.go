// Package model defines the core data structures for the observability pipeline.
package model

import (
	"encoding/json"
	"fmt"
)

// Metric represents a single metric data point ingested by the pipeline.
type Metric struct {
	SchemaVersion int    `json:"schema_version,omitempty"`
	EventID       string `json:"event_id,omitempty"`
	PayloadHash   string `json:"payload_hash,omitempty"`
	IdentityKind  string `json:"identity_kind,omitempty"`
	IngestedAtMS  int64  `json:"ingested_at_ms,omitempty"`

	Name      string            `json:"name"      binding:"required"`
	Value     float64           `json:"value"`
	Unit      string            `json:"unit,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
	Timestamp int64             `json:"timestamp" binding:"required"`
	Host      string            `json:"host"      binding:"required"`
	TenantID  string            `json:"tenant_id,omitempty"`
}

// UnmarshalJSON keeps an explicitly supplied zero distinct from an omitted
// value. Gin's `required` rule considers float64(0) empty, so the rule cannot
// model this API contract on a scalar field.
func (m *Metric) UnmarshalJSON(data []byte) error {
	type metricJSON struct {
		SchemaVersion int    `json:"schema_version,omitempty"`
		EventID       string `json:"event_id,omitempty"`
		PayloadHash   string `json:"payload_hash,omitempty"`
		IdentityKind  string `json:"identity_kind,omitempty"`
		IngestedAtMS  int64  `json:"ingested_at_ms,omitempty"`

		Name      string            `json:"name"`
		Value     *float64          `json:"value"`
		Unit      string            `json:"unit"`
		Tags      map[string]string `json:"tags"`
		Timestamp int64             `json:"timestamp"`
		Host      string            `json:"host"`
		TenantID  string            `json:"tenant_id"`
	}

	if err := StrictUnicodeJSON(data); err != nil {
		return err
	}
	var decoded metricJSON
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	if decoded.Value == nil {
		return fmt.Errorf("value is required")
	}

	*m = Metric{
		SchemaVersion: decoded.SchemaVersion, EventID: decoded.EventID,
		// Client transport metadata is deliberately discarded.

		Name:      decoded.Name,
		Value:     *decoded.Value,
		Unit:      decoded.Unit,
		Tags:      decoded.Tags,
		Timestamp: decoded.Timestamp,
		Host:      decoded.Host,
		TenantID:  decoded.TenantID,
	}
	return nil
}

// BatchRequest represents a batch of metrics submitted in a single request.
type BatchRequest struct {
	Metrics []Metric `json:"metrics" binding:"required,min=1,max=1000"`
}

// IngestResponse is returned after metric ingestion.
//
// Counts partition the request: accepted + rejected + skipped == len(metrics).
//   - accepted: acknowledged by every in-sync Kafka replica.
//   - rejected: valid, but Kafka did not acknowledge; retry with the same event ID.
//   - skipped:  failed validation; resending unchanged will fail again.
//
// Errors lists every non-accepted item by its index in the request, so a
// client can resend exactly the rejected records instead of the whole batch.
type IngestResponse struct {
	Status   string      `json:"status"`
	Accepted int         `json:"accepted"`
	Rejected int         `json:"rejected,omitempty"`
	Skipped  int         `json:"skipped,omitempty"`
	Message  string      `json:"message,omitempty"`
	Errors   []ItemError `json:"errors,omitempty"`
}

// ItemError describes why one item of a batch was not accepted.
type ItemError struct {
	Index     int    `json:"index"`
	Error     string `json:"error"`
	Retryable bool   `json:"retryable"`
}

// ErrorResponse is returned when a request fails validation or processing.
type ErrorResponse struct {
	Error   string `json:"error"`
	Code    int    `json:"code"`
	Details string `json:"details,omitempty"`
}

// HealthResponse is returned by the health check endpoint.
type HealthResponse struct {
	Status     string            `json:"status"`
	Version    string            `json:"version"`
	Components map[string]string `json:"components"`
}
