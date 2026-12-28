// Package producer provides Kafka publishing functionality using franz-go.
package producer

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/KevinKattakayam/datadog/ingestor/internal/middleware"
	"github.com/KevinKattakayam/datadog/ingestor/internal/model"
)

// KafkaProducer wraps franz-go client for metric publishing.
// Synchronous produce with acks=all and idempotency — 202 means "in Kafka".
type KafkaProducer struct {
	client          *kgo.Client
	topicGeneration string
	brokerTopicID   [16]byte
	topic           string
	logger          *slog.Logger
	closeOnce       sync.Once
}

const idempotentProducerInitTimeout = 10 * time.Second

// New creates a new KafkaProducer with synchronous, durable produce semantics.
func New(ctx context.Context, brokers, topic string, batchSize int,
	linger time.Duration, logger *slog.Logger) (*KafkaProducer, error) {

	generation, configured := os.LookupEnv("KAFKA_TOPIC_GENERATION")
	if configured {
		if generation == "" {
			return nil, fmt.Errorf("empty KAFKA_TOPIC_GENERATION")
		}
		if err := model.ValidateIdentity(0, generation); err != nil {
			return nil, fmt.Errorf("invalid KAFKA_TOPIC_GENERATION: %w", err)
		}
	}
	securityOptions, authenticated, err := kafkaSecurityOptions()
	if err != nil {
		return nil, err
	}
	if (generation == "broker-id" || strings.HasPrefix(generation, "kafka-id:")) && !authenticated {
		return nil, fmt.Errorf("broker topic ID mode requires authenticated Kafka")
	}
	clientOptions := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.DefaultProduceTopic(topic),
		// Durability: every in-sync replica must ack.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// franz-go enables the idempotent producer by default; stating it
		// documents the intent so nobody "optimises" it away later.
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.ProducerBatchMaxBytes(1_048_576),
		kgo.ProducerLinger(linger),
		kgo.MaxBufferedRecords(batchSize * 4),
		kgo.RecordRetries(5),
		kgo.RequestTimeoutOverhead(10 * time.Second),
		// NOTE: AllowAutoTopicCreation removed. Auto-created topics get the
		// broker defaults (RF=1, 1 partition) and silently defeat the
		// partitioning and replication this design depends on.
	}
	clientOptions = append(clientOptions, securityOptions...)
	client, err := kgo.NewClient(clientOptions...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("connect kafka %s: %w", brokers, err)
	}
	p := &KafkaProducer{client: client, topic: topic, topicGeneration: generation, logger: logger}
	if generation == "broker-id" || strings.HasPrefix(generation, "kafka-id:") {
		id, err := fetchTopicID(ctx, client, topic)
		if err != nil {
			client.Close()
			return nil, fmt.Errorf("resolve broker topic incarnation: %w", err)
		}
		actual, err := resolveConfiguredGeneration(generation, id)
		if err != nil {
			client.Close()
			return nil, err
		}
		p.topicGeneration = actual
		p.brokerTopicID = id
	}
	// franz-go initializes its idempotent producer ID lazily on the first
	// ProduceSync. That request is part of C1's measured sender schedule and
	// can require a controller write. Complete it before serving readiness;
	// this does not produce a record or change per-publish topic-generation
	// verification or acknowledgement semantics.
	if err := initializeProducerID(ctx, client); err != nil {
		return nil, fmt.Errorf("initialize idempotent Kafka producer: %w", err)
	}
	return p, nil
}

type producerIDInitializer interface {
	ProducerID(context.Context) (int64, int16, error)
	Close()
}

func initializeProducerID(ctx context.Context, client producerIDInitializer) error {
	initCtx, cancel := context.WithTimeout(ctx, idempotentProducerInitTimeout)
	defer cancel()
	id, epoch, err := client.ProducerID(initCtx)
	if err != nil {
		client.Close()
		return err
	}
	if id < 0 || epoch < 0 {
		client.Close()
		return errors.New("broker did not initialize an idempotent producer identity")
	}
	return nil
}

func resolveConfiguredGeneration(configured string, id [16]byte) (string, error) {
	if id == [16]byte{} {
		return "", fmt.Errorf("broker topic ID is unavailable")
	}
	actual := "kafka-id:" + hex.EncodeToString(id[:])
	if configured != "broker-id" && configured != actual {
		return "", fmt.Errorf("configured topic generation %q differs from broker %q", configured, actual)
	}
	return actual, nil
}

// Kafka's topic UUID is the incarnation registry in broker-id mode. A fresh
// metadata request before each publish prevents a long-running writer from
// stamping a recreated topic with its previous generation. Failure is closed.
func fetchTopicID(ctx context.Context, client *kgo.Client, topic string) ([16]byte, error) {
	var zero [16]byte
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return zero, err
	}
	if resp == nil {
		return zero, fmt.Errorf("broker returned no metadata response")
	}
	if len(resp.Topics) != 1 || resp.Topics[0].Topic == nil || *resp.Topics[0].Topic != topic {
		return zero, fmt.Errorf("missing metadata for topic %q", topic)
	}
	t := resp.Topics[0]
	if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
		return zero, err
	}
	if t.TopicID == zero {
		return zero, fmt.Errorf("broker did not expose a topic ID for %q", topic)
	}
	return t.TopicID, nil
}

func (p *KafkaProducer) verifyTopicID(ctx context.Context) error {
	if p.brokerTopicID == [16]byte{} {
		return nil // legacy manually managed or unknown generation
	}
	id, err := fetchTopicID(ctx, p.client, p.topic)
	if err != nil {
		return err
	}
	if id != p.brokerTopicID {
		return fmt.Errorf("topic %q was recreated; refusing stale generation %q", p.topic, p.topicGeneration)
	}
	return nil
}

// Publish blocks until the record is acknowledged by all in-sync replicas.
// An error means acknowledgment is unknown or failed; the record may already
// be in Kafka. The caller must not report success; retries retain logical IDs.
func (p *KafkaProducer) Publish(ctx context.Context, tenantID string, m *model.Metric) error {
	if p.brokerTopicID != [16]byte{} {
		middleware.MarkIngestPhase(ctx, middleware.TopicCheckStarted)
	}
	if err := p.verifyTopicID(ctx); err != nil {
		return err
	}
	if p.brokerTopicID != [16]byte{} {
		middleware.MarkIngestPhase(ctx, middleware.TopicCheckComplete)
	}
	rec, err := p.record(tenantID, m)
	if err != nil {
		return err
	}
	middleware.MarkIngestPhase(ctx, middleware.ProduceStarted)
	err = p.client.ProduceSync(ctx, rec).FirstErr()
	middleware.MarkIngestPhase(ctx, middleware.ProduceReturned)
	if err != nil {
		publishErrors.WithLabelValues(classify(err)).Inc()
		return fmt.Errorf("produce: %w", err)
	}
	middleware.MarkIngestPhase(ctx, middleware.BrokerAcknowledged)
	messagesPublished.Inc()
	return nil
}

// PublishBatch produces all records in one round-trip and returns one result
// per input metric, in input order: nil means acknowledged by all in-sync
// replicas. The second return value is non-nil only if the batch could not be
// attempted at all (for example a record failed to encode).
func (p *KafkaProducer) PublishBatch(ctx context.Context, tenantID string,
	metrics []model.Metric) ([]error, error) {
	if err := p.verifyTopicID(ctx); err != nil {
		return nil, err
	}

	recs := make([]*kgo.Record, 0, len(metrics))
	for i := range metrics {
		rec, err := p.record(tenantID, &metrics[i])
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
	}

	// ProduceSync returns results in the same order as the input records.
	results := p.client.ProduceSync(ctx, recs...)
	errs := make([]error, len(metrics))
	acked := 0
	for i, r := range results {
		if r.Err != nil {
			publishErrors.WithLabelValues(classify(r.Err)).Inc()
			errs[i] = r.Err
			continue
		}
		acked++
	}
	messagesPublished.Add(float64(acked))
	return errs, nil
}

// record builds the Kafka record. Key is tenant|host: tenant gives isolation
// and locality, host spreads a large tenant across partitions instead of
// creating one hot partition per customer.
func (p *KafkaProducer) record(tenantID string, m *model.Metric) (*kgo.Record, error) {
	prepared, err := model.PrepareEnvelope(*m, tenantID, time.Now())
	if err != nil {
		return nil, err
	}
	m = &prepared
	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("marshal metric %q: %w", m.Name, err)
	}
	record := &kgo.Record{
		Key:   []byte(tenantID + "|" + m.Host),
		Value: data,
		Topic: p.topic,
		Headers: []kgo.RecordHeader{
			{Key: "tenant_id", Value: []byte(tenantID)},
			{Key: "schema_version", Value: []byte("2")},
		},
	}
	if p.topicGeneration != "" {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: "source_topic_generation", Value: []byte(p.topicGeneration)})
	}
	return record, nil
}

func classify(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, kerr.NotLeaderForPartition):
		return "not_leader"
	case errors.Is(err, kerr.NotEnoughReplicas):
		return "insufficient_replicas"
	default:
		return "other"
	}
}

// Flush forces any buffered records to be sent.
func (p *KafkaProducer) Flush(ctx context.Context) error {
	return p.client.Flush(ctx)
}

// Close flushes outstanding records and shuts the client down. Safe to call
// more than once.
func (p *KafkaProducer) Close() {
	p.closeOnce.Do(func() {
		p.logger.Info("shutting down kafka producer")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = p.client.Flush(ctx)
		p.client.Close()
	})
}

// IsHealthy checks if the producer can reach Kafka.
func (p *KafkaProducer) IsHealthy(ctx context.Context) bool {
	return p.client.Ping(ctx) == nil
}
