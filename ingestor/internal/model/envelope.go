package model

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"
)

// ValidateIdentity distinguishes identity-capable submissions from legacy clients.
func ValidateIdentity(version int, id string) error {
	if version != 0 && version != 2 {
		return fmt.Errorf("unsupported schema_version")
	}
	if version == 2 && id == "" {
		return fmt.Errorf("event_id required for schema_version 2")
	}
	if id == "" {
		return nil
	}
	if len(id) > 128 {
		return fmt.Errorf("event_id exceeds 128 bytes")
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' || c == ':') {
			return fmt.Errorf("invalid event_id")
		}
	}
	return nil
}

// SemanticHash is the single authoritative implementation of scalar-v2 hashing.
// See docs/v2/EVENT_CONTRACT.md. No JSON formatting or map order enters the hash.
func SemanticHash(m Metric, tenant string) (string, error) {
	canonical, err := canonicalSemanticBytes(m, tenant)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return "sha256:scalar-v2:" + hex.EncodeToString(sum[:]), nil
}

// canonicalSemanticBytes is shared by the production hasher and byte fixtures.
func canonicalSemanticBytes(m Metric, tenant string) ([]byte, error) {
	if math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
		return nil, fmt.Errorf("value must be finite")
	}
	var b bytes.Buffer
	b.WriteString("dop.scalar.v2\x00")
	put := func(s string) error {
		if !utf8.ValidString(s) {
			return fmt.Errorf("invalid UTF-8")
		}
		if uint64(len(s)) > uint64(^uint32(0)) {
			return fmt.Errorf("string too long")
		}
		_ = binary.Write(&b, binary.BigEndian, uint32(len(s)))
		b.WriteString(s)
		return nil
	}
	for _, s := range []string{tenant, m.Name, m.Host, m.Unit} {
		if err := put(s); err != nil {
			return nil, err
		}
	}
	_ = binary.Write(&b, binary.BigEndian, m.Timestamp)
	v := m.Value
	if v == 0 {
		v = 0
	} // normalize IEEE negative zero
	_ = binary.Write(&b, binary.BigEndian, math.Float64bits(v))
	keys := make([]string, 0, len(m.Tags))
	for k := range m.Tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	_ = binary.Write(&b, binary.BigEndian, uint32(len(keys)))
	for _, k := range keys {
		if err := put(k); err != nil {
			return nil, err
		}
		if err := put(m.Tags[k]); err != nil {
			return nil, err
		}
	}
	return b.Bytes(), nil
}

// PrepareEnvelope overwrites all untrusted boundary metadata. No broker offset
// exists here. Legacy callers remain explicitly non-retry-safe.
func PrepareEnvelope(m Metric, tenant string, now time.Time) (Metric, error) {
	if err := ValidateIdentity(m.SchemaVersion, m.EventID); err != nil {
		return Metric{}, err
	}
	hash, err := SemanticHash(m, tenant)
	if err != nil {
		return Metric{}, err
	}
	m.SchemaVersion = 2
	m.TenantID = tenant
	m.PayloadHash = hash
	m.IngestedAtMS = now.UnixMilli()
	m.IdentityKind = "client"
	if m.EventID == "" {
		m.IdentityKind = "legacy"
	}
	return m, nil
}

// ClassifyIdentity specifies M1B's comparison contract, not a storage lookup.
func ClassifyIdentity(tenant, id, hash, otherTenant, otherID, otherHash string) string {
	if id == "" || otherID == "" {
		return "legacy"
	}
	if tenant != otherTenant || id != otherID {
		return "distinct"
	}
	if hash == otherHash {
		return "same"
	}
	return "conflict"
}

// StrictUnicodeJSON prevents encoding/json's silent replacement of invalid UTF-8
// or unpaired UTF-16 escapes from creating hash aliases. JSON syntax is still
// checked by encoding/json after this scan.
func StrictUnicodeJSON(data []byte) error {
	if !utf8.Valid(data) {
		return fmt.Errorf("invalid UTF-8 JSON")
	}
	in := false
	for i := 0; i < len(data); i++ {
		if data[i] == '"' {
			in = !in
			continue
		}
		if !in || data[i] != '\\' {
			continue
		}
		i++
		if i >= len(data) {
			break
		}
		if data[i] != 'u' {
			continue
		}
		if i+4 >= len(data) {
			break
		}
		n, err := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
		if err != nil {
			return err
		}
		i += 4
		if n >= 0xdc00 && n <= 0xdfff {
			return fmt.Errorf("unpaired surrogate")
		}
		if n >= 0xd800 && n <= 0xdbff {
			if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
				return fmt.Errorf("unpaired surrogate")
			}
			low, err := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return fmt.Errorf("unpaired surrogate")
			}
			i += 6
		}
	}
	return nil
}
