package cursor_test

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"example.com/backend/internal/platform/pagination/cursor"
)

type binding struct {
	Operation string
	Order     string
	Account   uuid.UUID
	Office    string
	Filters   map[string]string
}

func TestKeyRotationAndCompositePositions(t *testing.T) {
	type key struct {
		Rank int64
		ID   uuid.UUID
	}
	old := bytes.Repeat([]byte{1}, 32)
	next := bytes.Repeat([]byte{2}, 32)
	before := newCodec[key](t, old)
	prepared := newCodec[key](t, old, next)
	switched := newCodec[key](t, next, old)
	retired := newCodec[key](t, next)
	clear(old)
	clear(next)

	scope := binding{Operation: "search"}
	a := key{Rank: 1<<62 + 1, ID: uuid.UUID{15: 1}}
	b := key{Rank: a.Rank, ID: uuid.UUID{15: 2}}
	expires := time.Now().Add(time.Hour)
	first, err := prepared.Issue(a, scope, expires)
	if err != nil {
		t.Fatal(err)
	}
	second, err := switched.Issue(b, scope, expires)
	if err != nil {
		t.Fatal(err)
	}
	for _, trial := range []struct {
		reader *cursor.Codec[key, binding]
		token  string
		want   key
		err    error
	}{
		{before, first, a, nil},
		{switched, first, a, nil},
		{prepared, second, b, nil},
		{retired, second, b, nil},
		{retired, first, key{}, cursor.ErrInvalid},
		{before, second, key{}, cursor.ErrInvalid},
	} {
		if got, err := trial.reader.Open(trial.token, scope); got != trial.want || !errors.Is(err, trial.err) {
			t.Errorf("got %v, %v, want %v, %v", got, err, trial.want, trial.err)
		}
	}
}

func TestBinding(t *testing.T) {
	c := newCodec[string](t, bytes.Repeat([]byte{1}, 32))
	scope := binding{
		Operation: "list",
		Order:     "v1\x00ascending",
		Account:   uuid.Max(),
		Office:    "office-secret",
		Filters:   map[string]string{"search": "query-secret"},
	}
	const position = "position-secret"
	expires := time.Now().Add(time.Hour)
	token, err := c.Issue(position, scope, expires)
	if err != nil {
		t.Fatal(err)
	}
	if another, err := c.Issue(position, scope, expires); err != nil || another == token {
		t.Fatalf("repeated issue did not produce a fresh token: %v", err)
	}
	for name, change := range map[string]func(*binding){
		"operation":      func(b *binding) { b.Operation = "read" },
		"order":          func(b *binding) { b.Order = "v2" },
		"account":        func(b *binding) { b.Account = uuid.Nil() },
		"office":         func(b *binding) { b.Office = "other" },
		"filter":         func(b *binding) { b.Filters = map[string]string{"search": "other"} },
		"field boundary": func(b *binding) { b.Operation = "list\x00v1"; b.Order = "ascending" },
	} {
		wrong := scope
		change(&wrong)
		if got, err := c.Open(token, wrong); got != "" || !errors.Is(err, cursor.ErrInvalid) {
			t.Errorf("%s: wrong binding accepted or unexpected error", name)
		}
	}
	if got, err := c.Open(token, scope); err != nil || got != position {
		t.Fatal("original binding failed after refusal")
	}
}

type displayPosition struct {
	ID int
}

func (p displayPosition) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, `{"ID":%d,"display":"#%d"}`, p.ID, p.ID), nil
}

func TestIssueRejectsPositionWithUnknownMembers(t *testing.T) {
	c := newCodec[displayPosition](t, bytes.Repeat([]byte{1}, 32))
	token, err := c.Issue(displayPosition{ID: 7}, binding{}, time.Now().Add(time.Hour))
	if token != "" || !errors.Is(err, cursor.ErrIssue) {
		t.Fatalf("issued unreadable position: token length %d, error %v", len(token), err)
	}
}

func TestLossyValuesAndDiagnostics(t *testing.T) {
	type partial struct {
		Public string
		Hidden string `json:"-"`
	}
	key := []byte(strings.Repeat("secret-key-test-", 2))
	c, err := cursor.New[partial, partial](1024, key)
	if err != nil {
		t.Fatal(err)
	}
	expires := time.Now().Add(time.Hour)
	value := partial{Public: "public"}
	token, err := c.Issue(value, value, expires)
	if err != nil {
		t.Fatal(err)
	}
	wrong := partial{Public: value.Public, Hidden: "private-query"}
	got, configErr := c.Open(token, wrong)
	if got != (partial{}) || !errors.Is(configErr, cursor.ErrConfig) {
		t.Error("opening with partial binding did not fail closed")
	}
	if result, err := c.Issue(value, wrong, expires); result != "" || !errors.Is(err, cursor.ErrConfig) {
		t.Error("issued with partial binding")
	}
	result, issueErr := c.Issue(wrong, value, expires)
	if result != "" || !errors.Is(issueErr, cursor.ErrIssue) {
		t.Error("issued partial position")
	}
	_, invalidErr := c.Open(token+"private-query", value)
	out := fmt.Sprintf("%+v %#v %v %v %v", c, c, configErr, issueErr, invalidErr)
	for _, secret := range []string{string(key), token, wrong.Hidden} {
		if strings.Contains(out, secret) {
			t.Fatal("cursor diagnostic leaked private data")
		}
	}
}

func newCodec[P any](t *testing.T, keys ...[]byte) *cursor.Codec[P, binding] {
	t.Helper()
	c, err := cursor.New[P, binding](1024, keys...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestInvalidConfiguration(t *testing.T) {
	key := bytes.Repeat([]byte{1}, cursor.KeySize)
	valid := newCodec[string](t, key)
	scope := binding{Operation: "list"}
	expires := time.Now().Add(time.Hour)
	token, err := valid.Issue("position", scope, expires)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := valid.Open(token, scope); got != "position" || err != nil {
		t.Fatal("valid configuration failed")
	}
	if c, err := cursor.New[string, binding](0, key); c != nil || !errors.Is(err, cursor.ErrConfig) {
		t.Error("accepted missing token limit")
	}
	for _, keys := range [][][]byte{nil, {nil, key}, {key[:31]}, {make([]byte, 32)}, {key, key[:16]}} {
		if c, err := cursor.New[string, binding](1024, keys...); c != nil || !errors.Is(err, cursor.ErrConfig) {
			t.Error("invalid key configuration accepted")
		}
	}
	for _, c := range []*cursor.Codec[string, binding]{nil, {}} {
		if got, err := c.Open(token, scope); got != "" || !errors.Is(err, cursor.ErrConfig) {
			t.Error("unconfigured reader did not fail closed")
		}
		if got, err := c.Issue("position", scope, expires); got != "" || !errors.Is(err, cursor.ErrConfig) {
			t.Error("unconfigured issuer did not fail closed")
		}
	}
	if got, err := valid.Issue("position", scope, time.Time{}); got != "" || !errors.Is(err, cursor.ErrIssue) {
		t.Error("issued without expiry")
	}
}

func TestResumeAcrossReplicasUntilExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := newCodec[uuid.UUID](t, bytes.Repeat([]byte{1}, 32))
		second := newCodec[uuid.UUID](t, bytes.Repeat([]byte{1}, 32))
		scope := binding{Operation: "list", Filters: map[string]string{"city": "Rome", "room": "A"}}
		expires := time.Now().Add(time.Minute + time.Nanosecond)
		token, err := first.Issue(uuid.Max(), scope, expires)
		if err != nil {
			t.Fatal(err)
		}
		if raw, err := base64.RawURLEncoding.Strict().DecodeString(token); err != nil || len(token) != 154 || len(raw) != 115 {
			t.Fatalf("UUID token length = %d, decoded length = %d, err = %v", len(token), len(raw), err)
		}
		scope.Filters = map[string]string{"room": "A", "city": "Rome"}
		time.Sleep(time.Minute)
		for range 2 {
			if got, err := second.Open(token, scope); err != nil || got != uuid.Max() {
				t.Fatalf("resume = %v, %v", got, err)
			}
		}
		fresh, err := second.Issue(uuid.Max(), scope, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Nanosecond)
		if got, err := second.Open(token, scope); !errors.Is(err, cursor.ErrInvalid) || got != uuid.Nil() {
			t.Fatalf("expired = %v, %v", got, err)
		}
		if got, err := first.Open(fresh, scope); err != nil || got != uuid.Max() {
			t.Fatalf("newer token = %v, %v", got, err)
		}
	})
}

func TestTokenLengthAndWireFormat(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 32)
	c := newCodec[string](t, key)
	scope := binding{Operation: "list"}
	expires := time.Date(2099, 1, 1, 0, 0, 0, 1, time.UTC)
	position := strings.Repeat("x", 689)
	token, err := c.Issue(position, scope, expires)
	if err != nil || len(token) != 1024 {
		t.Fatalf("length = %d, err = %v", len(token), err)
	}
	if got, err := c.Open(token, scope); got != position || err != nil {
		t.Fatalf("at limit: length = %d, err = %v", len(got), err)
	}
	smaller, err := cursor.New[string, binding](1023, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := smaller.Open(token, scope); !errors.Is(err, cursor.ErrInvalid) {
		t.Errorf("opened a token outside the transport limit: %v", err)
	}
	if _, err := smaller.Issue(position, scope, expires); !errors.Is(err, cursor.ErrIssue) {
		t.Errorf("issued a token outside the transport limit: %v", err)
	}
	if got, err := c.Issue(position+"x", scope, expires); got != "" || !errors.Is(err, cursor.ErrIssue) {
		t.Errorf("oversize issue: length = %d, err = %v", len(got), err)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	seal := func(version string, value string) string {
		raw := []byte(`{"v":` + version + `,"e":"2099-01-01T00:00:00.000000001Z","p":"` + value + `"}`)
		aad := []byte(`{"Operation":"list","Order":"","Account":"00000000-0000-0000-0000-000000000000","Office":"","Filters":null}`)
		return base64.RawURLEncoding.EncodeToString(aead.Seal(nil, nil, raw, aad))
	}
	valid := seal("1", "x")
	if got, err := c.Open(valid, scope); got != "x" || err != nil {
		t.Fatalf("v1: got %q, err = %v", got, err)
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := len(valid) - 1
	alternate := alphabet[strings.IndexByte(alphabet, valid[last])+1]
	damaged := []byte(valid)
	damaged[0] = alphabet[(strings.IndexByte(alphabet, valid[0])+1)%64]
	for name, input := range map[string]string{
		"unknown version": seal("2", "x"),
		"oversize":        seal("1", position+"x"),
		"damaged":         string(damaged),
		"noncanonical":    valid[:last] + string(alternate),
		"newline":         valid + "\r\n",
		"padded":          valid + "=",
		"empty":           "",
	} {
		if got, err := c.Open(input, scope); got != "" || !errors.Is(err, cursor.ErrInvalid) {
			t.Errorf("%s: length = %d, err = %v", name, len(got), err)
		}
	}
}
