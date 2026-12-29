// finalobserver captures a bounded, single-topic snapshot for a disposable
// validation namespace. It never joins the processor group or commits offsets.
package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const maxRecords = 2048
const maxBytes = 4 << 20

type bounds struct {
	Partition int32 `json:"partition"`
	Start     int64 `json:"start_offset"`
	End       int64 `json:"end_offset"`
}
type header struct {
	Key   string `json:"key_base64"`
	Value string `json:"value_base64"`
}
type record struct {
	Topic     string   `json:"topic"`
	Partition int32    `json:"partition"`
	Offset    int64    `json:"offset"`
	Key       string   `json:"key_base64"`
	Value     string   `json:"payload_base64"`
	Headers   []header `json:"headers"`
}

func validateIntervals(items []bounds) (int64, error) {
	if len(items) == 0 || len(items) > 128 {
		return 0, fmt.Errorf("invalid partition count")
	}
	seen := make(map[int32]bool)
	var total int64
	for _, item := range items {
		if item.Partition < 0 || seen[item.Partition] || item.Start < 0 || item.End < item.Start || item.End-item.Start > maxRecords {
			return 0, fmt.Errorf("invalid broker interval")
		}
		seen[item.Partition] = true
		total += item.End - item.Start
		if total > maxRecords {
			return 0, fmt.Errorf("broker population exceeds limit")
		}
	}
	return total, nil
}

func fail(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }

func metadata(ctx context.Context, client *kgo.Client, topic string) (string, []int32, error) {
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return "", nil, err
	}
	if len(resp.Topics) != 1 || resp.Topics[0].Topic == nil || *resp.Topics[0].Topic != topic {
		return "", nil, fmt.Errorf("unexpected topic metadata")
	}
	t := resp.Topics[0]
	if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
		return "", nil, err
	}
	if t.TopicID == [16]byte{} || len(t.Partitions) == 0 || len(t.Partitions) > 128 {
		return "", nil, fmt.Errorf("topic UUID or bounded partitions unavailable")
	}
	parts := make([]int32, 0, len(t.Partitions))
	seen := make(map[int32]bool)
	for _, p := range t.Partitions {
		if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
			return "", nil, err
		}
		if p.Partition < 0 || seen[p.Partition] {
			return "", nil, fmt.Errorf("invalid partition metadata")
		}
		seen[p.Partition] = true
		parts = append(parts, p.Partition)
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
	return "kafka-id:" + hex.EncodeToString(t.TopicID[:]), parts, nil
}

func offset(ctx context.Context, client *kgo.Client, topic string, partition int32, stamp int64) (int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	part := kmsg.NewListOffsetsRequestTopicPartition()
	part.Partition, part.Timestamp = partition, stamp
	req.Topics = []kmsg.ListOffsetsRequestTopic{{Topic: topic, Partitions: []kmsg.ListOffsetsRequestTopicPartition{part}}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if len(resp.Topics) != 1 || resp.Topics[0].Topic != topic || len(resp.Topics[0].Partitions) != 1 {
		return 0, fmt.Errorf("unexpected offset response")
	}
	p := resp.Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
		return 0, err
	}
	if p.Partition != partition || p.Offset < 0 {
		return 0, fmt.Errorf("invalid partition offset")
	}
	return p.Offset, nil
}

func capture(brokers, topic string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	security, _, err := producer.KafkaSecurityOptions()
	if err != nil {
		return err
	}
	seed := append([]kgo.Opt{kgo.SeedBrokers(strings.Split(brokers, ",")...)}, security...)
	admin, err := kgo.NewClient(seed...)
	if err != nil {
		return err
	}
	defer admin.Close()
	generation, partitions, err := metadata(ctx, admin, topic)
	if err != nil {
		return err
	}
	intervals := make([]bounds, 0, len(partitions))
	starts := make(map[int32]kgo.Offset)
	want := make(map[int32]bounds)
	for _, p := range partitions {
		first, err := offset(ctx, admin, topic, p, -2)
		if err != nil {
			return err
		}
		last, err := offset(ctx, admin, topic, p, -1)
		if err != nil {
			return err
		}
		if last < first || last-first > maxRecords {
			return fmt.Errorf("invalid or oversized broker interval")
		}
		b := bounds{Partition: p, Start: first, End: last}
		intervals = append(intervals, b)
		want[p] = b
		if last > first {
			starts[p] = kgo.NewOffset().At(first)
		}
	}
	total, err := validateIntervals(intervals)
	if err != nil {
		return err
	}
	records := make([]record, 0, total)
	seen := make(map[[2]int64]bool)
	used := 0
	if total != 0 {
		opts := append(append([]kgo.Opt{}, seed...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: starts}), kgo.FetchMaxBytes(maxBytes))
		reader, err := kgo.NewClient(opts...)
		if err != nil {
			return err
		}
		defer reader.Close()
		for int64(len(records)) < total {
			if err := ctx.Err(); err != nil {
				return err
			}
			fetches := reader.PollFetches(ctx)
			if err := fetches.Err0(); err != nil {
				return err
			}
			var observationErr error
			fetches.EachRecord(func(r *kgo.Record) {
				if observationErr != nil {
					return
				}
				b, ok := want[r.Partition]
				key := [2]int64{int64(r.Partition), r.Offset}
				if !ok || r.Topic != topic || r.Offset < b.Start || r.Offset >= b.End || seen[key] {
					observationErr = fmt.Errorf("unexpected or duplicate broker coordinate")
					return
				}
				used += len(r.Key) + len(r.Value)
				if used > maxBytes || len(r.Headers) > 32 {
					observationErr = fmt.Errorf("broker evidence exceeds limit")
					return
				}
				h := make([]header, 0, len(r.Headers))
				for _, item := range r.Headers {
					used += len(item.Key) + len(item.Value)
					if used > maxBytes {
						observationErr = fmt.Errorf("broker evidence exceeds byte limit")
						return
					}
					h = append(h, header{Key: base64.StdEncoding.EncodeToString([]byte(item.Key)), Value: base64.StdEncoding.EncodeToString(item.Value)})
				}
				if used > maxBytes {
					observationErr = fmt.Errorf("broker evidence exceeds byte limit")
					return
				}
				seen[key] = true
				records = append(records, record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
					Key: base64.StdEncoding.EncodeToString(r.Key), Value: base64.StdEncoding.EncodeToString(r.Value), Headers: h})
			})
			if observationErr != nil {
				return observationErr
			}
		}
	}
	finalGeneration, finalPartitions, err := metadata(ctx, admin, topic)
	if err != nil {
		return err
	}
	if generation != finalGeneration || fmt.Sprint(partitions) != fmt.Sprint(finalPartitions) {
		return fmt.Errorf("topic incarnation or partition set changed")
	}
	for _, b := range intervals {
		start, err := offset(ctx, admin, topic, b.Partition, -2)
		if err != nil {
			return err
		}
		end, err := offset(ctx, admin, topic, b.Partition, -1)
		if err != nil {
			return err
		}
		if start != b.Start || end != b.End {
			return fmt.Errorf("broker changed during capture")
		}
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].Partition == records[j].Partition {
			return records[i].Offset < records[j].Offset
		}
		return records[i].Partition < records[j].Partition
	})
	return json.NewEncoder(os.Stdout).Encode(struct {
		Topic      string   `json:"topic"`
		TopicUUID  string   `json:"topic_uuid"`
		Partitions []bounds `json:"partitions"`
		Records    []record `json:"records"`
	}{topic, generation, intervals, records})
}

func main() {
	if len(os.Args) != 3 || os.Args[1] == "" || os.Args[2] == "" {
		fail(fmt.Errorf("usage: finalobserver BROKERS TOPIC"))
	}
	if err := capture(os.Args[1], os.Args[2]); err != nil {
		fail(err)
	}
}
