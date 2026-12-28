package handler

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/KevinKattakayam/datadog/ingestor/internal/middleware"
	"github.com/KevinKattakayam/datadog/ingestor/internal/model"
	"github.com/KevinKattakayam/datadog/ingestor/internal/validator"
)

// The HTTP JSON adapter accepts scalar Gauge exports. Keep the wire adapter
// separate from the existing validation, authorization and publishing path.
type otlpAttribute struct {
	Key   string                     `json:"key"`
	Value map[string]json.RawMessage `json:"value"`
}

type otlpPoint struct {
	Time       json.RawMessage `json:"timeUnixNano"`
	Double     json.RawMessage `json:"asDouble"`
	Int        json.RawMessage `json:"asInt"`
	Flags      uint32          `json:"flags"`
	Attributes []otlpAttribute `json:"attributes"`
}

type otlpMetric struct {
	Name  string `json:"name"`
	Unit  string `json:"unit"`
	Gauge *struct {
		Points []otlpPoint `json:"dataPoints"`
	} `json:"gauge"`
	Sum                  json.RawMessage `json:"sum"`
	Histogram            json.RawMessage `json:"histogram"`
	ExponentialHistogram json.RawMessage `json:"exponentialHistogram"`
	Summary              json.RawMessage `json:"summary"`
}

type otlpExport struct {
	Resources []struct {
		SchemaURL string `json:"schemaUrl"`
		Resource  struct {
			Attributes []otlpAttribute `json:"attributes"`
		} `json:"resource"`
		Scopes []struct {
			SchemaURL string `json:"schemaUrl"`
			Scope     struct {
				Name       string          `json:"name"`
				Version    string          `json:"version"`
				Attributes []otlpAttribute `json:"attributes"`
			} `json:"scope"`
			Metrics []otlpMetric `json:"metrics"`
		} `json:"scopeMetrics"`
	} `json:"resourceMetrics"`
}

var errOTLPPayload = errors.New("unsupported or invalid OTLP gauge export")

func otlpInteger(raw json.RawMessage) (int64, error) {
	value := string(raw)
	if len(raw) > 1 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &value); err != nil {
			return 0, errOTLPPayload
		}
	}
	return strconv.ParseInt(value, 10, 64)
}

func otlpTags(attributes []otlpAttribute) (map[string]string, map[string]string, error) {
	if len(attributes) > validator.MaxTagKeys {
		return nil, nil, errOTLPPayload
	}
	tags := make(map[string]string, len(attributes))
	types := make(map[string]string, len(attributes))
	for _, attr := range attributes {
		if _, exists := tags[attr.Key]; exists || len(attr.Value) != 1 ||
			len(attr.Key) > validator.MaxTagKeyLength {
			return nil, nil, errOTLPPayload
		}
		var value string
		for kind, raw := range attr.Value {
			types[attr.Key] = kind
			switch kind {
			case "stringValue":
				var v *string
				if json.Unmarshal(raw, &v) != nil || v == nil {
					return nil, nil, errOTLPPayload
				}
				value = *v
			case "boolValue":
				var v *bool
				if json.Unmarshal(raw, &v) != nil || v == nil {
					return nil, nil, errOTLPPayload
				}
				value = strconv.FormatBool(*v)
			case "intValue":
				v, err := otlpInteger(raw)
				if err != nil {
					return nil, nil, errOTLPPayload
				}
				value = strconv.FormatInt(v, 10)
			default:
				return nil, nil, errOTLPPayload
			}
		}
		if len(value) > validator.MaxTagValueLength {
			return nil, nil, errOTLPPayload
		}
		tags[attr.Key] = value
	}
	return tags, types, nil
}

func decodeOTLPGauges(body []byte) ([]model.Metric, error) {
	var export *otlpExport
	if model.StrictUnicodeJSON(body) != nil || json.Unmarshal(body, &export) != nil || export == nil {
		return nil, errOTLPPayload
	}
	var metrics []model.Metric
	for _, resource := range export.Resources {
		resourceTags, resourceTypes, err := otlpTags(resource.Resource.Attributes)
		if err != nil {
			return nil, err
		}
		host := resourceTags["host.name"]
		if host == "" {
			host = "otlp"
		}
		for _, scope := range resource.Scopes {
			// These fields contribute to every point ID. Bound them before
			// repeatedly encoding a stream's identity.
			if len(resource.SchemaURL) > 1024 || len(scope.SchemaURL) > 1024 ||
				len(scope.Scope.Name) > 256 || len(scope.Scope.Version) > 256 {
				return nil, errOTLPPayload
			}
			scopeTags, scopeTypes, err := otlpTags(scope.Scope.Attributes)
			if err != nil {
				return nil, err
			}
			for _, metric := range scope.Metrics {
				if metric.Gauge == nil || metric.Sum != nil || metric.Histogram != nil ||
					metric.ExponentialHistogram != nil || metric.Summary != nil ||
					len(metric.Name) > validator.MaxNameLength || len(metric.Unit) > 16 {
					return nil, errOTLPPayload
				}
				for _, point := range metric.Gauge.Points {
					if len(metrics) == 1000 || point.Flags != 0 ||
						(point.Double == nil) == (point.Int == nil) {
						return nil, errOTLPPayload
					}
					nanos, err := otlpInteger(point.Time)
					if err != nil || nanos <= 0 {
						return nil, errOTLPPayload
					}
					value := float64(0)
					if point.Double != nil {
						var v *float64
						if json.Unmarshal(point.Double, &v) != nil || v == nil {
							return nil, errOTLPPayload
						}
						value = *v
					} else {
						v, err := otlpInteger(point.Int)
						if err != nil || v < -(1<<53) || v > 1<<53 {
							return nil, errOTLPPayload
						}
						value = float64(v)
					}
					pointTags, pointTypes, err := otlpTags(point.Attributes)
					if err != nil {
						return nil, err
					}
					tags := make(map[string]string, len(resourceTags)+len(pointTags))
					for k, v := range resourceTags {
						tags[k] = v
					}
					for k, v := range pointTags {
						if _, exists := tags[k]; exists {
							return nil, errOTLPPayload
						}
						tags[k] = v
					}
					// A gauge observation is identified by stream plus full
					// timestamp. A changed value at the same coordinate is a
					// conflicting attempt. The publisher scopes IDs by tenant.
					identity, err := json.Marshal([]any{resource.SchemaURL, scope.SchemaURL,
						scope.Scope.Name, scope.Scope.Version, scopeTags, scopeTypes, resourceTags,
						resourceTypes, pointTags, pointTypes, metric.Name, metric.Unit, nanos})
					if err != nil {
						return nil, errOTLPPayload
					}
					unit := metric.Unit
					switch unit {
					case "1":
						unit = ""
					case "By":
						unit = "bytes"
					case "%":
						unit = "percent"
					}
					m := model.Metric{SchemaVersion: 2, EventID: fmt.Sprintf("otlp.gauge.v1:%x", sha256.Sum256(identity)),
						Name: metric.Name, Unit: unit, Value: value, Timestamp: nanos / int64(time.Second),
						Host: host, Tags: tags}
					if validator.ValidateMetric(&m) != nil {
						return nil, errOTLPPayload
					}
					metrics = append(metrics, m)
				}
			}
		}
	}
	return metrics, nil
}

func (h *IngestHandler) IngestOTLPMetrics(c *gin.Context) {
	contentType, _, _ := mime.ParseMediaType(c.GetHeader("Content-Type"))
	encoding := c.GetHeader("Content-Encoding")
	if contentType != "application/json" || (encoding != "" && encoding != "identity") {
		c.JSON(http.StatusUnsupportedMediaType, gin.H{"code": 3, "message": "use OTLP/HTTP JSON without compression"})
		return
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		h.bindError(c, err)
		return
	}
	metrics, err := decodeOTLPGauges(body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 3, "message": errOTLPPayload.Error()})
		return
	}
	if len(metrics) == 0 {
		c.JSON(http.StatusOK, gin.H{})
		return
	}
	tenant := middleware.GetTenantID(c)
	if !h.admit(c, tenant, len(metrics)) {
		return
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()
	results, err := h.producer.PublishBatch(ctx, tenant, metrics)
	middleware.RecordKafkaPublishDuration(time.Since(start))
	middleware.RecordBatchSize(float64(len(metrics)))
	acked := err == nil && len(results) == len(metrics)
	for _, result := range results {
		acked = acked && result == nil
	}
	if !acked {
		c.Header("Retry-After", "5")
		c.JSON(http.StatusServiceUnavailable, gin.H{"code": 14, "message": "Kafka acknowledgement incomplete"})
		return
	}
	c.JSON(http.StatusOK, gin.H{})
}
