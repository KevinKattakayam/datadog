package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestValidateMetadataAllowsEmptyTopicList(t *testing.T) {
	response := &kmsg.MetadataResponse{ControllerID: 1, Brokers: []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "localhost", Port: 29096}}}
	if err := validateMetadata(response); err != nil {
		t.Fatalf("empty topic metadata must be ready: %v", err)
	}
}

func TestTaskIdentityAllowsRegisteredC1AndCoreNamespacesOnly(t *testing.T) {
	for _, task := range []string{
		"m2a2-c1-steady-ci.Abc123",
		"m2a2-c1-burst-ci.Abc123",
		"m2a2-core-c2a-ci.Abc123",
		"m2a2-core-c2b-ci.Abc123",
		"m2a2-core-c3-ci.Abc123",
		"m2a2-core-c4-ci.Abc123",
	} {
		if !validTaskIdentity(task) {
			t.Errorf("registered task identity rejected: %q", task)
		}
	}
	for _, task := range []string{
		"m2a2-core-c5-ci.Abc123",
		"m2a2-core-c2a-ci.Abc12",
		"m2a2-core-c2a-ci.Abc1234",
		"m2a2-core-c2a-prod.Abc123",
		"m2a2-c1-steady-ci.Abc12!3",
		"m2a2-c1-ci.Abc123",
	} {
		if validTaskIdentity(task) {
			t.Errorf("unregistered or malformed task identity accepted: %q", task)
		}
	}
}

func TestReadyConnectionRefusalAndRequestTimeout(t *testing.T) {
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for refusal fixture: %v", err)
	}
	refusedAddress := closed.Addr().String()
	closed.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	err = ready(ctx, refusedAddress)
	cancel()
	if err == nil || publicCategory(err) != "connection_refused" {
		t.Fatalf("refusal category: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for timeout fixture: %v", err)
	}
	defer listener.Close()
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		var header [4]byte
		if _, readErr := io.ReadFull(conn, header[:]); readErr != nil {
			return
		}
		frame := make([]byte, int(binary.BigEndian.Uint32(header[:])))
		_, _ = io.ReadFull(conn, frame)
		// Withhold ApiVersions until the client closes after its deadline.
		// A fixed sleep can close first on a busy runner and mimic a broker failure.
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.Copy(io.Discard, conn)
	}()
	ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	err = ready(ctx, listener.Addr().String())
	cancel()
	listener.Close()
	<-serverDone
	if err == nil || publicCategory(err) != "request_timeout" {
		t.Fatalf("timeout category: %v", err)
	}
}

func TestFailureCategoriesAreDistinctAndPublicOutputHidesErrorText(t *testing.T) {
	cases := []struct {
		name, fallback, category string
		err                      error
	}{
		{"auth", "connection_refused", "authentication_failure", errors.New("SASL authentication rejected secret-password")},
		{"refused", "connection_refused", "connection_refused", syscall.ECONNREFUSED},
		{"timeout", "malformed_metadata", "request_timeout", context.DeadlineExceeded},
		{"cancelled", "connection_refused", "request_cancelled", context.Canceled},
		{"closed", "connection_refused", "premature_connection_close", io.EOF},
		{"malformed", "malformed_metadata", "malformed_metadata", errors.New("invalid Kafka response secret-password")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := categorizedNetworkError(tc.fallback, tc.err)
			if category := publicCategory(got); category != tc.category {
				t.Fatalf("category=%q want %q", category, tc.category)
			}
			if strings.Contains(publicCategory(got), "secret-password") {
				t.Fatal("public diagnostic exposed underlying error text")
			}
		})
	}
}

func TestValidateMetadataRejectsMalformedAndIncompleteResponses(t *testing.T) {
	cases := []struct {
		name     string
		response *kmsg.MetadataResponse
		want     string
	}{
		{"nil", nil, "malformed_metadata"},
		{"missing_controller", &kmsg.MetadataResponse{ControllerID: -1, Brokers: []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "localhost", Port: 29096}}}, "incomplete_broker_readiness"},
		{"wrong_controller", &kmsg.MetadataResponse{ControllerID: 2, Brokers: []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "localhost", Port: 29096}}}, "incomplete_broker_readiness"},
		{"bad_address", &kmsg.MetadataResponse{ControllerID: 1, Brokers: []kmsg.MetadataResponseBroker{{NodeID: 1, Port: 29096}}}, "malformed_metadata"},
		{"unexpected_topics", &kmsg.MetadataResponse{ControllerID: 1, Brokers: []kmsg.MetadataResponseBroker{{NodeID: 1, Host: "localhost", Port: 29096}}, Topics: []kmsg.MetadataResponseTopic{{}}}, "malformed_metadata"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateMetadata(tc.response); err == nil || err.Error() != tc.want {
				t.Fatalf("got %v, want %s", err, tc.want)
			}
		})
	}
}

func TestValidateRejectsWrongTaskAndUnsafeCredentialPath(t *testing.T) {
	if _, err := validate("invalid-task", "/tmp/invalid-task"); err == nil || err.Error() != "wrong_task_identity" {
		t.Fatalf("invalid task ID accepted: %v", err)
	}
	if _, err := validate("m2a2-c1-burst-ci.Abc123", "/tmp/m2a2-c1-steady-ci.Abc123"); err == nil || err.Error() != "unsafe_credential_path" {
		t.Fatalf("mismatched root accepted: %v", err)
	}
	if _, err := validate("m2a2-c1-steady-ci.Abc123", "/tmp/other"); err == nil || err.Error() != "unsafe_credential_path" {
		t.Fatalf("unsafe path accepted: %v", err)
	}
	base := t.TempDir()
	task := "m2a2-c1-steady-ci.Abc123"
	root := filepath.Join(base, task)
	if err := os.MkdirAll(filepath.Join(root, "creds"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "task-id.txt"), []byte(task+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "creds", "admin.password"), []byte("secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := validate(task, root); err == nil || err.Error() != "unsafe_credential_path" {
		t.Fatalf("non-task-root path accepted: %v", err)
	}
}

func TestValidateRejectsContradictoryIdentityAndSymlinkedCredential(t *testing.T) {
	var random [6]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatal(err)
	}
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	var suffix strings.Builder
	for _, b := range random {
		suffix.WriteByte(alphabet[int(b)%len(alphabet)])
	}
	task := "m2a2-c1-steady-ci." + suffix.String()
	root := filepath.Join("/tmp", task)
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	if err := os.Mkdir(filepath.Join(root, "creds"), 0700); err != nil {
		t.Fatal(err)
	}
	identity := filepath.Join(root, "task-id.txt")
	if err := os.WriteFile(identity, []byte("m2a2-c1-burst-ci.Abc123\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := validate(task, root); err == nil || err.Error() != "wrong_task_identity" {
		t.Fatalf("contradictory identity: %v", err)
	}
	if err := os.WriteFile(identity, []byte(task+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	admin := filepath.Join(root, "creds", "admin.password")
	if err := os.Symlink(identity, admin); err != nil {
		t.Fatal(err)
	}
	if _, err := validate(task, root); err == nil || err.Error() != "unsafe_credential_path" {
		t.Fatalf("symlinked credential: %v", err)
	}
}

func TestValidateBindsAdminAndNegativeCredentialsToTaskFiles(t *testing.T) {
	random := make([]byte, 6)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	var suffix strings.Builder
	for _, b := range random {
		suffix.WriteByte(alphabet[int(b)%len(alphabet)])
	}
	task := "m2a2-c1-steady-ci." + suffix.String()
	root := filepath.Join("/tmp", task)
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	if err := os.Mkdir(filepath.Join(root, "creds"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "task-id.txt"), []byte(task+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	admin := filepath.Join(root, "creds", "admin.password")
	if err := os.WriteFile(admin, []byte("admin-secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
	t.Setenv("KAFKA_SASL_MECHANISM", "PLAIN")
	t.Setenv("KAFKA_SASL_USERNAME", "admin")
	t.Setenv("KAFKA_SASL_PASSWORD_FILE", admin)
	t.Setenv("KAFKA_READINESS_NEGATIVE_TEST", "")
	if _, err := validate(task, root); err != nil {
		t.Fatalf("task admin credential rejected: %v", err)
	}
	negative := filepath.Join(root, "creds", "readiness-invalid.password")
	if err := os.WriteFile(negative, []byte("incorrect\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KAFKA_READINESS_NEGATIVE_TEST", "1")
	t.Setenv("KAFKA_SASL_PASSWORD_FILE", negative)
	if _, err := validate(task, root); err != nil {
		t.Fatalf("task-scoped negative credential rejected: %v", err)
	}
	t.Setenv("KAFKA_SASL_PASSWORD_FILE", admin)
	if _, err := validate(task, root); err == nil || err.Error() != "unsafe_credential_path" {
		t.Fatalf("negative mode accepted admin path: %v", err)
	}
}
