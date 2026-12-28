// kafkafixture publishes one exact test record with explicit headers. It is
// only for negative trusted-boundary fixtures; production uses cmd/server.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: kafkafixture BROKERS TOPIC [--partition=N] [KEY=VALUE...]")
		os.Exit(2)
	}
	payload, err := io.ReadAll(io.LimitReader(os.Stdin, 1<<20))
	if err != nil {
		panic(err)
	}
	headers := make([]kgo.RecordHeader, 0, len(os.Args)-3)
	partition := int32(-1)
	for _, part := range os.Args[3:] {
		if value, ok := strings.CutPrefix(part, "--partition="); ok {
			if partition != -1 {
				panic("duplicate partition")
			}
			n, err := strconv.ParseInt(value, 10, 32)
			if err != nil || n < 0 {
				panic("invalid partition")
			}
			partition = int32(n)
			continue
		}
		key, val, ok := strings.Cut(part, "=")
		if !ok || key == "" {
			panic("invalid header")
		}
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(val)})
	}
	securityOptions, _, err := producer.KafkaSecurityOptions()
	if err != nil {
		panic(err)
	}
	clientOptions := []kgo.Opt{kgo.SeedBrokers(strings.Split(os.Args[1], ",")...), kgo.DefaultProduceTopic(os.Args[2]), kgo.RequiredAcks(kgo.AllISRAcks())}
	if partition >= 0 {
		clientOptions = append(clientOptions, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	}
	clientOptions = append(clientOptions, securityOptions...)
	client, err := kgo.NewClient(clientOptions...)
	if err != nil {
		panic(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	result := client.ProduceSync(ctx, &kgo.Record{Topic: os.Args[2], Partition: partition, Value: payload, Headers: headers})
	if err := result.FirstErr(); err != nil {
		panic(err)
	}
	for _, record := range result {
		fmt.Printf("acknowledged partition=%d offset=%d\n", record.Record.Partition, record.Record.Offset)
	}
}
