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
	KeySize       = 32
	formatVersion = 1
)

var tokenEncoding = base64.RawURLEncoding.Strict()

var (
	ErrConfig  = errors.New("invalid cursor configuration")
	ErrIssue   = errors.New("cannot issue cursor")
	ErrInvalid = errors.New("invalid cursor")
)

type Codec[P, C any] struct {
	keys           []cipher.AEAD
	maxTokenLength int
}

func New[P, C any](maxTokenLength int, keys ...[]byte) (*Codec[P, C], error) {
	if maxTokenLength <= 0 || len(keys) == 0 {
		return nil, ErrConfig
	}
	c := &Codec[P, C]{maxTokenLength: maxTokenLength}
	for _, key := range keys {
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
		c.keys = append(c.keys, aead)
	}
	return c, nil
}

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
	var restored T
	if err != nil || json.Unmarshal(raw, &restored, decodeOptions...) != nil || !reflect.DeepEqual(restored, value) {
		return nil, false
	}
	return raw, true
}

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
	key := c.keys[0]
	if !ok || tokenEncoding.EncodedLen(len(raw)+key.Overhead()) > c.maxTokenLength {
		return "", ErrIssue
	}
	sealed := key.Seal(nil, nil, raw, aad) //nolint:gosec // G407: NewGCMWithRandomNonce generates the nonce and requires nil here.
	return tokenEncoding.EncodeToString(sealed), nil
}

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
	for _, key := range c.keys {
		raw, err := key.Open(nil, nil, sealed, aad)
		if err != nil {
			continue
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
	return zero, ErrInvalid
}
