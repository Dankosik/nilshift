package cursor

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"reflect"
	"time"
)

const MaxTokenLength = 1024

const formatVersion = 1

var (
	ErrConfig  = errors.New("invalid cursor configuration")
	ErrIssue   = errors.New("cannot issue cursor")
	ErrInvalid = errors.New("invalid cursor")
)

type Codec[P, C any] struct {
	keys []cipher.AEAD
}

func New[P, C any](issueKey []byte, readKeys ...[]byte) (*Codec[P, C], error) {
	c := &Codec[P, C]{}
	for _, key := range append([][]byte{issueKey}, readKeys...) {
		if len(key) != 32 || [32]byte(key) == [32]byte{} {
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

type payload[P any] struct {
	Version   uint8     `json:"v"`
	ExpiresAt time.Time `json:"e"`
	Position  P         `json:"p"`
}

func encode[T any](value T) ([]byte, bool) {
	raw, err := json.Marshal(value, json.Deterministic(true), json.FormatNilMapAsNull(true), json.FormatNilSliceAsNull(true))
	var restored T
	if err != nil || json.Unmarshal(raw, &restored) != nil || !reflect.DeepEqual(restored, value) {
		return nil, false
	}
	return raw, true
}

func (c *Codec[P, C]) Issue(position P, binding C, expiresAt time.Time) (string, error) {
	if c == nil || len(c.keys) == 0 {
		return "", ErrConfig
	}
	aad, ok := encode(binding)
	if !ok {
		return "", ErrConfig
	}
	raw, ok := encode(payload[P]{Version: formatVersion, ExpiresAt: expiresAt.UTC(), Position: position})
	if !ok || expiresAt.IsZero() || len(raw) > base64.RawURLEncoding.DecodedLen(MaxTokenLength)-c.keys[0].Overhead() {
		return "", ErrIssue
	}
	sealed := c.keys[0].Seal(nil, nil, raw, aad) //nolint:gosec // G407: NewGCMWithRandomNonce generates the nonce and requires nil here.
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

func (c *Codec[P, C]) Open(token string, binding C) (P, error) {
	var zero P
	if c == nil || len(c.keys) == 0 {
		return zero, ErrConfig
	}
	if len(token) > MaxTokenLength {
		return zero, ErrInvalid
	}
	sealed, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(sealed) != token {
		return zero, ErrInvalid
	}
	aad, ok := encode(binding)
	if !ok {
		return zero, ErrConfig
	}
	for _, key := range c.keys {
		raw, err := key.Open(nil, nil, sealed, aad)
		if err != nil {
			continue
		}
		var data payload[P]
		if json.Unmarshal(raw, &data, json.RejectUnknownMembers(true)) != nil || data.Version != formatVersion || !time.Now().Before(data.ExpiresAt) {
			return zero, ErrInvalid
		}
		return data.Position, nil
	}
	return zero, ErrInvalid
}
