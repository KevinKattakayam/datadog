// rawobserver retains exact authenticated broker source bytes for bounded C5 validation.
// It is a fixture command, not an application consumer or commit participant.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kgo"
)

func fail(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }

func main() {
	if len(os.Args) != 4 {
		fail(fmt.Errorf("usage: rawobserver BROKERS TOPIC EXACT_COUNT"))
	}
	n, err := strconv.Atoi(os.Args[3])
	if err != nil || n < 1 || n > 2048 {
		fail(fmt.Errorf("invalid bounded count"))
	}
	security, _, err := producer.KafkaSecurityOptions()
	if err != nil {
		fail(err)
	}
	topic := os.Args[2]
	options := append([]kgo.Opt{kgo.SeedBrokers(strings.Split(os.Args[1], ",")...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}})}, security...)
	client, err := kgo.NewClient(options...)
	if err != nil {
		fail(err)
	}
	defer client.Close()
	deadline := 15 * time.Second
	if n > 100 {
		deadline = 60 * time.Second
	}
	context, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	count := 0
	seen := map[int64]bool{}
	encoder := json.NewEncoder(os.Stdout)
	for count < n {
		fetched := client.PollFetches(context)
		if err := fetched.Err0(); err != nil {
			fail(err)
		}
		fetched.EachRecord(func(record *kgo.Record) {
			if count >= n {
				fail(fmt.Errorf("more than expected source records"))
			}
			if record.Topic != topic || record.Partition != 0 || record.Offset < 0 || seen[record.Offset] {
				fail(fmt.Errorf("unexpected source coordinate"))
			}
			seen[record.Offset] = true
			headers := map[string]string{}
			for _, header := range record.Headers {
				if _, present := headers[header.Key]; present {
					fail(fmt.Errorf("duplicate Kafka header"))
				}
				headers[header.Key] = base64.StdEncoding.EncodeToString(header.Value)
			}
			if err := encoder.Encode(map[string]any{"topic": record.Topic, "partition": record.Partition,
				"offset": record.Offset, "payload_base64": base64.StdEncoding.EncodeToString(record.Value),
				"headers_base64": headers}); err != nil {
				fail(err)
			}
			count++
		})
	}
}
