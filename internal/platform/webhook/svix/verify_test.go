package svix_test

import (
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	sdk "github.com/svix/svix-webhooks/go"

	"example.com/backend/internal/platform/webhook/svix"
)

const source = "resend:test:account:invitations"

func secret(key string) string {
	return "whsec_" + base64.StdEncoding.EncodeToString([]byte(key))
}

func signed(t *testing.T, key string, timestamp time.Time, body []byte) http.Header {
	t.Helper()
	wh, err := sdk.NewWebhook(key)
	if err != nil {
		t.Fatal(err)
	}
	const id = "msg_123"
	signature, err := wh.Sign(id, timestamp, body)
	if err != nil {
		t.Fatal(err)
	}
	h := make(http.Header)
	h.Set("Svix-Id", id)
	h.Set("Svix-Timestamp", strconv.FormatInt(timestamp.Unix(), 10))
	h.Set("Svix-Signature", signature)
	return h
}

func TestVerify(t *testing.T) {
	body := []byte("original bytes")
	key := secret("first signing secret")
	v, err := svix.New(source, key)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	h := signed(t, key, now, body)
	id, err := v.Verify(h, body)
	if err != nil || id.SourceID != source || id.EventID != "msg_123" {
		t.Fatalf("id=%v err=%v", id, err)
	}
	for _, name := range []string{"Svix-Id", "Svix-Timestamp", "Svix-Signature"} {
		missing := h.Clone()
		missing.Del(name)
		reject(t, v, missing, body)
		duplicate := h.Clone()
		duplicate.Add(name, h.Get(name))
		reject(t, v, duplicate, body)
	}
	reject(t, v, h, []byte("changed bytes"))
	mixed := h.Clone()
	mixed.Set("Webhook-Id", "msg_456")
	reject(t, v, mixed, body)
	aliases := h.Clone()
	for k, values := range h {
		aliases.Set("Webhook-"+k[len("Svix-"):], values[0])
	}
	aliases.Del("Svix-Timestamp")
	reject(t, v, aliases, body)
	unknown := h.Clone()
	unknown.Set("Svix-Signature", "v2"+h.Get("Svix-Signature")[2:])
	reject(t, v, unknown, body)
	reject(t, v, signed(t, key, now.Add(-6*time.Minute), body), body)
	reject(t, v, signed(t, key, now.Add(6*time.Minute), body), body)
}

func reject(t *testing.T, v *svix.Verifier, h http.Header, body []byte) {
	t.Helper()
	if id, err := v.Verify(h, body); !errors.Is(err, svix.ErrInvalid) || id != (svix.Identity{}) {
		t.Fatalf("expected untrusted request, id=%v err=%v", id, err)
	}
}

func TestRotation(t *testing.T) {
	old, current := secret("old endpoint secret"), secret("new endpoint secret")
	body := []byte("signed")
	now := time.Now()
	first, second := signed(t, old, now, body), signed(t, current, now, body)
	overlap, err := svix.New(source, current, old)
	if err != nil {
		t.Fatal(err)
	}
	both := second.Clone()
	both.Set("Svix-Signature", "v2,unknown "+first.Get("Svix-Signature")+" "+second.Get("Svix-Signature"))
	for _, h := range []http.Header{first, second, both} {
		if id, err := overlap.Verify(h, body); err != nil || id.SourceID != source || id.EventID != "msg_123" {
			t.Fatalf("id=%v err=%v", id, err)
		}
	}
	next, err := svix.New(source, current)
	if err != nil {
		t.Fatal(err)
	}
	reject(t, next, first, body)
	if _, err := next.Verify(both, body); err != nil {
		t.Fatal(err)
	}
	for _, cfg := range [][]string{nil, {""}, {old, "whsec_!"}} {
		if _, err := svix.New(source, cfg...); !errors.Is(err, svix.ErrConfig) {
			t.Fatalf("invalid keyring: %v", err)
		}
	}
	for _, invalid := range []string{"", " source", "source\u00a0", "a\tb"} {
		if _, err := svix.New(invalid, current); !errors.Is(err, svix.ErrConfig) {
			t.Fatalf("invalid source %q: %v", invalid, err)
		}
	}
	if _, err := svix.New("team mail", current); err != nil {
		t.Fatal(err)
	}
	reject(t, &svix.Verifier{}, second, body)
	reject(t, nil, second, body)

	wh, err := sdk.NewWebhook(current)
	if err != nil {
		t.Fatal(err)
	}
	for _, badID := range []string{"msg\u00a0123", "msg_1,msg_2"} {
		badSig, err := wh.Sign(badID, now, body)
		if err != nil {
			t.Fatal(err)
		}
		reject(t, overlap, http.Header{
			"Svix-Id":        {badID},
			"Svix-Timestamp": {strconv.FormatInt(now.Unix(), 10)},
			"Svix-Signature": {badSig},
		}, body)
	}

	var log strings.Builder
	slog.New(slog.NewJSONHandler(&log, nil)).Info("configured", "verifier", overlap)
	if got := fmt.Sprintf("%v|%+v|%#v", overlap, overlap, overlap); got != "[redacted]|[redacted]|svix.Verifier{[redacted]}" {
		t.Fatalf("verifier formatting = %q", got)
	}
	if !strings.Contains(log.String(), `"verifier":"[redacted]"`) ||
		strings.Contains(log.String(), source) || strings.Contains(log.String(), old) || strings.Contains(log.String(), current) {
		t.Fatalf("verifier log not redacted: %s", log.String())
	}
}
