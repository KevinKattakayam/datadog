// kafkafixture publishes one exact test record with explicit headers. It is
// only for negative trusted-boundary fixtures; production uses cmd/server.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: kafkafixture BROKERS TOPIC [KEY=VALUE...]")
		os.Exit(2)
	}
	payload, err := io.ReadAll(io.LimitReader(os.Stdin, 1<<20))
	if err != nil {
		panic(err)
	}
	headers := make([]kgo.RecordHeader, 0, len(os.Args)-3)
	for _, part := range os.Args[3:] {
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
	clientOptions = append(clientOptions, securityOptions...)
	client, err := kgo.NewClient(clientOptions...)
	if err != nil {
		panic(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	result := client.ProduceSync(ctx, &kgo.Record{Topic: os.Args[2], Value: payload, Headers: headers})
	if err := result.FirstErr(); err != nil {
		panic(err)
	}
	fmt.Println("acknowledged")
}
