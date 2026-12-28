package producer

import (
	"os"
	"path/filepath"
	"testing"
)

func TestKafkaSecurityFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(path, []byte("test-only-secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"KAFKA_SECURITY_PROTOCOL", "KAFKA_SASL_MECHANISM", "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD_FILE", "KAFKA_TLS_CA_FILE"} {
		t.Setenv(key, "")
	}
	if _, authenticated, err := kafkaSecurityOptions(); err != nil || authenticated {
		t.Fatalf("plaintext default: %v %v", authenticated, err)
	}
	t.Setenv("KAFKA_SASL_MECHANISM", "PLAIN")
	if _, _, err := kafkaSecurityOptions(); err == nil {
		t.Fatal("plaintext accepted SASL mechanism")
	}
	t.Setenv("KAFKA_SASL_MECHANISM", "")
	t.Setenv("KAFKA_SASL_USERNAME", "ingestor")
	if _, _, err := kafkaSecurityOptions(); err == nil {
		t.Fatal("plaintext accepted credentials")
	}
	t.Setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
	t.Setenv("KAFKA_SASL_MECHANISM", "PLAIN")
	t.Setenv("KAFKA_SASL_PASSWORD_FILE", path)
	if opts, authenticated, err := kafkaSecurityOptions(); err != nil || !authenticated || len(opts) != 1 {
		t.Fatalf("SASL PLAIN: opts=%d authenticated=%v err=%v", len(opts), authenticated, err)
	}
	t.Setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
	if _, _, err := kafkaSecurityOptions(); err == nil {
		t.Fatal("TLS without CA accepted")
	}
	t.Setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
	if err := os.WriteFile(path, []byte("bad\nsecond"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := kafkaSecurityOptions(); err == nil {
		t.Fatal("multiline password accepted")
	}
}
