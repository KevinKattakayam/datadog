package middleware

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// IngestPhase identifies a boundary observed on the single-record HTTP path.
type IngestPhase int

const (
	AuthAccepted IngestPhase = iota + 1
	HandlerEntered
	ValidationComplete
	TopicCheckStarted
	TopicCheckComplete
	ProduceStarted
	ProduceReturned
	BrokerAcknowledged
	responseWritten
)

var ingestPhaseNames = [...]string{
	"request_entered", "auth_accepted", "handler_entered", "validation_complete",
	"topic_check_started", "topic_check_complete", "produce_started", "produce_returned",
	"broker_acknowledged", "response_written",
}

var ingestPhaseDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "ingestor_single_request_phase_elapsed_seconds",
	Help:    "Elapsed time since entry into the single-record HTTP route for each observed boundary.",
	Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5},
}, []string{"phase"})

type ingestTimingKey struct{}

type ingestTiming struct {
	start   time.Time
	elapsed [len(ingestPhaseNames)]time.Duration
	seen    [len(ingestPhaseNames)]bool
}

// MarkIngestPhase records boundaries on the request goroutine. Other routes
// have no timing state, and a failed operation leaves its success mark absent.
func MarkIngestPhase(ctx context.Context, phase IngestPhase) {
	if timing, ok := ctx.Value(ingestTimingKey{}).(*ingestTiming); ok {
		timing.elapsed[phase] = time.Since(timing.start)
		timing.seen[phase] = true
	}
}

// IngestTiming retains one phase trace per server and fixed-label histograms.
// The response boundary is observed after the handler returns with a written
// response. It does not measure receipt by the HTTP client.
func IngestTiming(logger *slog.Logger) gin.HandlerFunc {
	var first atomic.Bool
	histograms := make([]prometheus.Observer, len(ingestPhaseNames))
	for phase := AuthAccepted; phase <= responseWritten; phase++ {
		histograms[phase] = ingestPhaseDuration.WithLabelValues(ingestPhaseNames[phase])
	}
	return func(c *gin.Context) {
		if c.Request.Method != "POST" || c.FullPath() != "/ingest" {
			c.Next()
			return
		}
		timing := &ingestTiming{start: time.Now()}
		ctx := context.WithValue(c.Request.Context(), ingestTimingKey{}, timing)
		c.Request = c.Request.WithContext(ctx)
		trace := first.CompareAndSwap(false, true)

		c.Next()

		if c.Writer.Written() {
			MarkIngestPhase(ctx, responseWritten)
		}
		var attrs []slog.Attr
		if trace {
			attrs = make([]slog.Attr, 0, len(ingestPhaseNames)+1)
			attrs = append(attrs, slog.Int("status", c.Writer.Status()))
		}
		for phase := AuthAccepted; phase <= responseWritten; phase++ {
			if timing.seen[phase] {
				elapsed := timing.elapsed[phase]
				histograms[phase].Observe(elapsed.Seconds())
				if trace {
					attrs = append(attrs, slog.Int64(ingestPhaseNames[phase]+"_ns", elapsed.Nanoseconds()))
				}
			}
		}
		if trace {
			logger.LogAttrs(ctx, slog.LevelInfo, "first single ingest timing", attrs...)
		}
	}
}
