// groupoffset queries one exact committed offset using authenticated OffsetFetch.
// An absent commit is a successful query with status "absent", never an empty CLI table.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type evidence struct {
	Group     string `json:"group"`
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Status    string `json:"status"`
	Offset    int64  `json:"offset"`
	LogEnd    *int64 `json:"log_end_next_offset,omitempty"`
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func main() {
	withEnd := len(os.Args) == 6 && os.Args[5] == "--with-log-end"
	if len(os.Args) != 5 && !withEnd {
		fail(fmt.Errorf("usage: groupoffset BROKERS GROUP TOPIC PARTITION [--with-log-end]"))
	}
	partition, err := strconv.ParseInt(os.Args[4], 10, 32)
	if err != nil || partition < 0 {
		fail(fmt.Errorf("invalid partition"))
	}
	security, _, err := producer.KafkaSecurityOptions()
	if err != nil {
		fail(err)
	}
	opts := append([]kgo.Opt{kgo.SeedBrokers(strings.Split(os.Args[1], ",")...)}, security...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		fail(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Version = 7
	req.Group = os.Args[2]
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: os.Args[3], Partitions: []int32{int32(partition)}}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		fail(err)
	}
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		fail(fmt.Errorf("group offset query: %w", err))
	}
	if len(resp.Topics) != 1 || resp.Topics[0].Topic != os.Args[3] || len(resp.Topics[0].Partitions) != 1 || resp.Topics[0].Partitions[0].Partition != int32(partition) {
		fail(fmt.Errorf("malformed OffsetFetch response for exact topic partition"))
	}
	p := resp.Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
		fail(fmt.Errorf("partition offset query: %w", err))
	}
	status := "committed"
	if p.Offset == -1 {
		status = "absent"
	} else if p.Offset < 0 {
		fail(fmt.Errorf("invalid committed offset %d", p.Offset))
	}
	row := evidence{Group: os.Args[2], Topic: os.Args[3], Partition: int32(partition),
		Status: status, Offset: p.Offset}
	if withEnd {
		end, err := logEnd(ctx, client, row.Topic, row.Partition)
		if err != nil {
			fail(err)
		}
		if end < row.Offset {
			fail(fmt.Errorf("committed offset exceeds observed log end"))
		}
		row.LogEnd = &end
	}
	if err := json.NewEncoder(os.Stdout).Encode(row); err != nil {
		fail(err)
	}
}

func logEnd(ctx context.Context, client *kgo.Client, topic string, partition int32) (int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	part := kmsg.NewListOffsetsRequestTopicPartition()
	part.Partition = partition
	part.Timestamp = -1 // latest
	req.Topics = []kmsg.ListOffsetsRequestTopic{{Topic: topic, Partitions: []kmsg.ListOffsetsRequestTopicPartition{part}}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if len(resp.Topics) != 1 || resp.Topics[0].Topic != topic || len(resp.Topics[0].Partitions) != 1 {
		return 0, fmt.Errorf("malformed ListOffsets response for exact topic")
	}
	p := resp.Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
		return 0, err
	}
	if p.Partition != partition || p.Offset < 0 {
		return 0, fmt.Errorf("malformed log end response for exact partition")
	}
	return p.Offset, nil
}
