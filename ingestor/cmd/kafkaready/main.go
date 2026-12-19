// kafkaready performs a bounded authenticated Kafka metadata readiness check.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/KevinKattakayam/datadog/ingestor/internal/producer"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var taskID = regexp.MustCompile(`^m2a2-(?:c1-(?:steady|burst)|core-(?:c2a|c2b|c3|c4))-ci\.[A-Za-z0-9]{6}$`)

const totalTimeout = 3 * time.Second

func validate(task, credentialRoot string) (string, error) {
	if !validTaskIdentity(task) {
		return "", errors.New("wrong_task_identity")
	}
	root, err := filepath.Abs(credentialRoot)
	if err != nil {
		return "", errors.New("unsafe_credential_path")
	}
	if root != filepath.Join("/tmp", task) {
		return "", errors.New("unsafe_credential_path")
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("unsafe_credential_path")
	}
	rootStat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(rootStat.Uid) != os.Getuid() {
		return "", errors.New("unsafe_credential_path")
	}
	identityPath := filepath.Join(root, "task-id.txt")
	identityInfo, err := os.Lstat(identityPath)
	if err != nil || !identityInfo.Mode().IsRegular() || identityInfo.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("unsafe_credential_path")
	}
	identityStat, ok := identityInfo.Sys().(*syscall.Stat_t)
	if !ok || int(identityStat.Uid) != os.Getuid() {
		return "", errors.New("unsafe_credential_path")
	}
	identity, err := os.ReadFile(identityPath)
	if err != nil || strings.TrimSpace(string(identity)) != task {
		return "", errors.New("wrong_task_identity")
	}
	credsDir := filepath.Join(root, "creds")
	di, err := os.Lstat(credsDir)
	if err != nil || !di.IsDir() || di.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("unsafe_credential_path")
	}
	credsStat, ok := di.Sys().(*syscall.Stat_t)
	if !ok || int(credsStat.Uid) != os.Getuid() {
		return "", errors.New("unsafe_credential_path")
	}
	credName := "admin.password"
	switch os.Getenv("KAFKA_READINESS_NEGATIVE_TEST") {
	case "":
	case "1":
		credName = "readiness-invalid.password"
	default:
		return "", errors.New("unsafe_credential_path")
	}
	cred := filepath.Join(root, "creds", credName)
	ci, err := os.Lstat(cred)
	if err != nil || !ci.Mode().IsRegular() || ci.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("unsafe_credential_path")
	}
	credStat, ok := ci.Sys().(*syscall.Stat_t)
	if !ok || int(credStat.Uid) != os.Getuid() || credStat.Nlink != 1 || ci.Size() < 1 || ci.Size() > 4096 || ci.Mode().Perm()&0022 != 0 {
		return "", errors.New("unsafe_credential_path")
	}
	if os.Getenv("KAFKA_SECURITY_PROTOCOL") != "SASL_PLAINTEXT" || os.Getenv("KAFKA_SASL_MECHANISM") != "PLAIN" || os.Getenv("KAFKA_SASL_USERNAME") != "admin" || os.Getenv("KAFKA_SASL_PASSWORD_FILE") != cred {
		return "", errors.New("unsafe_credential_path")
	}
	return cred, nil
}

func validTaskIdentity(task string) bool {
	return taskID.MatchString(task)
}

func ready(ctx context.Context, brokers string, opts ...kgo.Opt) error {
	clientOpts := []kgo.Opt{kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.DialTimeout(700 * time.Millisecond), kgo.RequestTimeoutOverhead(700 * time.Millisecond), kgo.RetryTimeout(1200 * time.Millisecond)}
	clientOpts = append(clientOpts, opts...)
	c, err := kgo.NewClient(clientOpts...)
	if err != nil {
		return fmt.Errorf("connection_refused: %w", err)
	}
	defer c.Close()
	if err = c.Ping(ctx); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return categorizedNetworkError("connection_refused", err)
	}
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	req.Topics = make([]kmsg.MetadataRequestTopic, 0) // Explicitly empty, not the protocol's nullable "all topics" value.
	resp, err := req.RequestWith(ctx, c)
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return categorizedNetworkError("malformed_metadata", err)
	}
	return validateMetadata(resp)
}

func categorizedNetworkError(fallback string, err error) error {
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("request_cancelled: %w", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("request_timeout: %w", err)
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		return fmt.Errorf("request_timeout: %w", err)
	}
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "sasl") || strings.Contains(message, "auth") {
		return fmt.Errorf("authentication_failure: %w", err)
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("connection_refused: %w", err)
	}
	if strings.Contains(message, "broker closed the connection") || errors.Is(err, io.EOF) {
		return fmt.Errorf("premature_connection_close: %w", err)
	}
	return fmt.Errorf("%s: %w", fallback, err)
}

func publicCategory(err error) string {
	if err == nil {
		return "ready"
	}
	message := err.Error()
	if category, _, ok := strings.Cut(message, ":"); ok {
		switch category {
		case "authentication_failure", "connection_refused", "request_timeout", "request_cancelled", "premature_connection_close", "malformed_metadata", "incomplete_broker_readiness":
			return category
		}
	}
	return "readiness_failure"
}

func validateMetadata(resp *kmsg.MetadataResponse) error {
	if resp == nil {
		return errors.New("malformed_metadata")
	}
	if len(resp.Topics) != 0 {
		return errors.New("malformed_metadata")
	}
	if len(resp.Brokers) != 1 || resp.ControllerID == -1 || resp.Brokers[0].NodeID != resp.ControllerID {
		return errors.New("incomplete_broker_readiness")
	}
	if resp.Brokers[0].Host == "" || resp.Brokers[0].Port < 1 || resp.Brokers[0].Port > 65535 {
		return errors.New("malformed_metadata")
	}
	return nil
}

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: kafkaready TASK_ID BROKERS TASK_ROOT")
		os.Exit(2)
	}
	task, brokers, root := os.Args[1], os.Args[2], os.Args[3]
	if _, err := validate(task, root); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	security, authenticated, err := producer.KafkaSecurityOptions()
	if err != nil || !authenticated {
		fmt.Fprintln(os.Stderr, "authentication_configuration_failure")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), totalTimeout)
	defer cancel()
	if err := ready(ctx, brokers, security...); err != nil {
		// Never print underlying errors: protocol errors can include broker text.
		fmt.Fprintln(os.Stderr, publicCategory(err))
		os.Exit(1)
	}
	fmt.Println("ready")
}
