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
	Group string `json:"group"`
	Topic string `json:"topic"`
	Partition int32 `json:"partition"`
	Status string `json:"status"`
	Offset int64 `json:"offset"`
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func main() {
	if len(os.Args) != 5 { fail(fmt.Errorf("usage: groupoffset BROKERS GROUP TOPIC PARTITION")) }
	partition, err := strconv.ParseInt(os.Args[4], 10, 32)
	if err != nil || partition < 0 { fail(fmt.Errorf("invalid partition")) }
	security, _, err := producer.KafkaSecurityOptions()
	if err != nil { fail(err) }
	opts := append([]kgo.Opt{kgo.SeedBrokers(strings.Split(os.Args[1], ",")...)}, security...)
	client, err := kgo.NewClient(opts...)
	if err != nil { fail(err) }
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Version = 7
	req.Group = os.Args[2]
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: os.Args[3], Partitions: []int32{int32(partition)}}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil { fail(err) }
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil { fail(fmt.Errorf("group offset query: %w", err)) }
	if len(resp.Topics) != 1 || resp.Topics[0].Topic != os.Args[3] || len(resp.Topics[0].Partitions) != 1 || resp.Topics[0].Partitions[0].Partition != int32(partition) {
		fail(fmt.Errorf("malformed OffsetFetch response for exact topic partition"))
	}
	p := resp.Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(p.ErrorCode); err != nil { fail(fmt.Errorf("partition offset query: %w", err)) }
	status := "committed"
	if p.Offset == -1 { status = "absent" } else if p.Offset < 0 { fail(fmt.Errorf("invalid committed offset %d", p.Offset)) }
	if err := json.NewEncoder(os.Stdout).Encode(evidence{os.Args[2], os.Args[3], int32(partition), status, p.Offset}); err != nil { fail(err) }
}
