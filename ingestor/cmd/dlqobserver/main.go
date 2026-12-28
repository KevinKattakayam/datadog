// dlqobserver is an authenticated, test-only reader of one exact DLQ record.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kgo"
)

func fail(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }

func main() {
	if len(os.Args) != 3 {
		fail(fmt.Errorf("usage: dlqobserver BROKERS TOPIC"))
	}
	security, _, err := producer.KafkaSecurityOptions()
	if err != nil {
		fail(err)
	}
	topic := os.Args[2]
	opts := append([]kgo.Opt{kgo.SeedBrokers(strings.Split(os.Args[1], ",")...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}})}, security...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		fail(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err0(); err != nil {
			fail(err)
		}
		var found bool
		fetches.EachRecord(func(record *kgo.Record) {
			if found {
				fail(fmt.Errorf("more than one record returned"))
			}
			found = true
			headers := map[string]string{}
			for _, h := range record.Headers {
				if _, exists := headers[h.Key]; exists {
					fail(fmt.Errorf("duplicate DLQ header %s", h.Key))
				}
				headers[h.Key] = string(h.Value)
			}
			if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
				"topic": record.Topic, "partition": record.Partition, "offset": record.Offset,
				"payload_base64": base64.StdEncoding.EncodeToString(record.Value), "headers": headers,
			}); err != nil {
				fail(err)
			}
		})
		if found {
			return
		}
	}
}
