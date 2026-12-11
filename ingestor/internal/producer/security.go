package producer

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

// kafkaSecurityOptions keeps passwords out of environment values and logs.
// SASL_PLAINTEXT is reserved for isolated local fixtures; production must use
// SASL_SSL with a trusted CA and broker certificate hostname verification.
func kafkaSecurityOptions() ([]kgo.Opt, bool, error) {
	protocol := os.Getenv("KAFKA_SECURITY_PROTOCOL")
	if protocol == "" || protocol == "PLAINTEXT" {
		if os.Getenv("KAFKA_SASL_MECHANISM") != "" || os.Getenv("KAFKA_SASL_USERNAME") != "" || os.Getenv("KAFKA_SASL_PASSWORD_FILE") != "" || os.Getenv("KAFKA_TLS_CA_FILE") != "" {
			return nil, false, fmt.Errorf("Kafka credentials supplied without authenticated protocol")
		}
		return nil, false, nil
	}
	if protocol != "SASL_PLAINTEXT" && protocol != "SASL_SSL" {
		return nil, false, fmt.Errorf("unsupported KAFKA_SECURITY_PROTOCOL")
	}
	if os.Getenv("KAFKA_SASL_MECHANISM") != "PLAIN" {
		return nil, false, fmt.Errorf("KAFKA_SASL_MECHANISM must be PLAIN")
	}
	user := os.Getenv("KAFKA_SASL_USERNAME")
	path := os.Getenv("KAFKA_SASL_PASSWORD_FILE")
	if user == "" || path == "" {
		return nil, false, fmt.Errorf("Kafka SASL user and password file are required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, false, fmt.Errorf("read Kafka password file: %w", err)
	}
	password := strings.TrimSuffix(string(raw), "\n")
	if password == "" || strings.ContainsAny(password, "\r\n\x00") {
		return nil, false, fmt.Errorf("invalid Kafka password file")
	}
	options := []kgo.Opt{kgo.SASL(plain.Auth{User: user, Pass: password}.AsMechanism())}
	if protocol == "SASL_SSL" {
		caPath := os.Getenv("KAFKA_TLS_CA_FILE")
		if caPath == "" {
			return nil, false, fmt.Errorf("KAFKA_TLS_CA_FILE is required for SASL_SSL")
		}
		pem, err := os.ReadFile(caPath)
		if err != nil {
			return nil, false, fmt.Errorf("read Kafka CA file: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, false, fmt.Errorf("Kafka CA file has no valid certificates")
		}
		options = append(options, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}))
	} else if os.Getenv("KAFKA_TLS_CA_FILE") != "" {
		return nil, false, fmt.Errorf("Kafka CA file supplied without TLS")
	}
	return options, true, nil
}

// KafkaSecurityOptions is also used by the task-owned broker authorization
// fixture so its producer exercises the same client security configuration.
func KafkaSecurityOptions() ([]kgo.Opt, bool, error) { return kafkaSecurityOptions() }
