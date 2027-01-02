// Package cursor seals and opens opaque, expiring pagination cursors using
// AES-256-GCM with deterministic JSON Additional Authenticated Data (AAD)
// binding each cursor to its query and authorization scope.
package cursor

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"reflect"
	"strings"
	"time"
)

const (
	// KeySize is the required 32-byte AES-256 key length for cursor Codec keys.
	KeySize       = 32
	formatVersion = 1
)

var tokenEncoding = base64.RawURLEncoding.Strict()

var (
	// ErrConfig reports invalid codec parameters, key lengths, zero keys, or non-lossless binding values.
	ErrConfig = errors.New("invalid cursor configuration")
	// ErrIssue reports a zero expiry, non-lossless position, or encoded cursor exceeding maxTokenLength.
	ErrIssue = errors.New("cannot issue cursor")
	// ErrInvalid reports a malformed, oversized, tampered, scope-mismatched, unknown-key, or expired cursor token.
	ErrInvalid = errors.New("invalid cursor")
)

// Codec seals and opens opaque cursor tokens carrying a typed position P bound
// via GCM AAD to a query scope C. Safe for concurrent use once constructed.
type Codec[P, C any] struct {
	keys           []cipher.AEAD
	maxTokenLength int
}

// New constructs a Codec bounded to maxTokenLength encoded characters.
// keys[0] seals new cursors; all keys are tried on Open to support key rotation.
// Every key must be KeySize (32) bytes and non-zero.
func New[P, C any](maxTokenLength int, keys ...[]byte) (*Codec[P, C], error) {
	if maxTokenLength <= 0 || len(keys) == 0 {
		return nil, ErrConfig
	}
	aeads := make([]cipher.AEAD, 0, len(keys))
	for _, key := range keys {
		aead, err := newAEAD(key)
		if err != nil {
			return nil, err
		}
		aeads = append(aeads, aead)
	}
	return &Codec[P, C]{keys: aeads, maxTokenLength: maxTokenLength}, nil
}

func newAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != KeySize || [KeySize]byte(key) == [KeySize]byte{} {
		return nil, ErrConfig
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrConfig
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, ErrConfig
	}
	return aead, nil
}

// Valid reports whether c is non-nil and initialized with at least one key.
func (c *Codec[P, C]) Valid() bool {
	return c != nil && len(c.keys) > 0
}

type payload[P any] struct {
	Version   uint8     `json:"v"`
	ExpiresAt time.Time `json:"e"`
	Position  P         `json:"p"`
}

func marshalLossless[T any](value T, decodeOptions ...json.Options) ([]byte, bool) {
	raw, err := json.Marshal(value, json.Deterministic(true), json.FormatNilMapAsNull(true), json.FormatNilSliceAsNull(true))
	if err != nil {
		return nil, false
	}
	var restored T
	if err := json.Unmarshal(raw, &restored, decodeOptions...); err != nil {
		return nil, false
	}
	if !reflect.DeepEqual(restored, value) {
		return nil, false
	}
	return raw, true
}

// Issue seals position and UTC expiresAt into a base64url cursor token bound
// cryptographically via AEAD AAD to binding. Both binding and position must
// round-trip losslessly through deterministic JSON encoding, and the resulting
// token must not exceed maxTokenLength.
func (c *Codec[P, C]) Issue(position P, binding C, expiresAt time.Time) (string, error) {
	if !c.Valid() {
		return "", ErrConfig
	}
	aad, ok := marshalLossless(binding)
	if !ok {
		return "", ErrConfig
	}
	if expiresAt.IsZero() {
		return "", ErrIssue
	}
	data := payload[P]{Version: formatVersion, ExpiresAt: expiresAt.UTC(), Position: position}
	raw, ok := marshalLossless(data, json.RejectUnknownMembers(true))
	if !ok {
		return "", ErrIssue
	}
	key := c.keys[0]
	if tokenEncoding.EncodedLen(len(raw)+key.Overhead()) > c.maxTokenLength {
		return "", ErrIssue
	}
	sealed := key.Seal(nil, nil, raw, aad) //nolint:gosec // G407: NewGCMWithRandomNonce generates the nonce and requires nil here.
	return tokenEncoding.EncodeToString(sealed), nil
}

// Open decrypts and authenticates token against binding using c's configured
// keys, strictly rejecting oversized, malformed, tampered, scope-mismatched,
// unknown-field, wrong-version, or expired tokens with ErrInvalid.
func (c *Codec[P, C]) Open(token string, binding C) (P, error) {
	var zero P
	if !c.Valid() {
		return zero, ErrConfig
	}
	if len(token) > c.maxTokenLength || strings.ContainsAny(token, "\r\n") {
		return zero, ErrInvalid
	}
	sealed, err := tokenEncoding.DecodeString(token)
	if err != nil {
		return zero, ErrInvalid
	}
	aad, ok := marshalLossless(binding)
	if !ok {
		return zero, ErrConfig
	}
	raw, ok := c.openSealed(sealed, aad)
	if !ok {
		return zero, ErrInvalid
	}
	var data payload[P]
	if err := json.Unmarshal(raw, &data, json.RejectUnknownMembers(true)); err != nil {
		return zero, ErrInvalid
	}
	if data.Version != formatVersion || !time.Now().Before(data.ExpiresAt) {
		return zero, ErrInvalid
	}
	return data.Position, nil
}

func (c *Codec[P, C]) openSealed(sealed, aad []byte) ([]byte, bool) {
	for _, key := range c.keys {
		raw, err := key.Open(nil, nil, sealed, aad)
		if err == nil {
			return raw, true
		}
	}
	return nil, false
}
