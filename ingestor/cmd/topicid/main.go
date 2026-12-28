// topicid prints the Kafka broker's UUID for an existing topic. It is an
// independent CI oracle for the ingestor's opt-in broker incarnation mode.
package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: topicid BROKERS TOPIC")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	securityOptions, _, err := producer.KafkaSecurityOptions()
	if err != nil {
		panic(err)
	}
	clientOptions := []kgo.Opt{kgo.SeedBrokers(strings.Split(os.Args[1], ",")...)}
	clientOptions = append(clientOptions, securityOptions...)
	client, err := kgo.NewClient(clientOptions...)
	if err != nil {
		panic(err)
	}
	defer client.Close()
	topic := os.Args[2]
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		panic(err)
	}
	if len(resp.Topics) != 1 || resp.Topics[0].Topic == nil || *resp.Topics[0].Topic != topic {
		panic("missing topic metadata")
	}
	t := resp.Topics[0]
	if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
		panic(err)
	}
	if t.TopicID == [16]byte{} {
		panic("broker did not expose topic UUID")
	}
	fmt.Println("kafka-id:" + hex.EncodeToString(t.TopicID[:]))
}
