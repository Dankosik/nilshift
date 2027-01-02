package resendhook_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/svix"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
)

const (
	key        = "test endpoint signing key"
	emailID    = "56761188-7520-42d8-8898-ff6fc54ce618"
	deliveryID = "abcdef00-1234-4321-8000-0123456789ab"
	delivered  = `{"type":"email.delivered","created_at":"2026-02-22T23:41:12.126Z","data":{"created_at":"2026-02-22T23:41:11.894Z","email_id":"` + emailID + `","message_id":"<111-222-333@example.org>","to":["` + address + `"],"subject":"confidential subject","tags":{"category":"private","delivery_id":"` + deliveryID + `"}}}`
)

func endpoint(t *testing.T, r *resendhook.Recipients, signing string) *resendhook.Endpoint {
	t.Helper()
	e, err := resendhook.New(r, "whsec_"+base64.StdEncoding.EncodeToString([]byte(signing)))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func verify(e *resendhook.Endpoint, body string) (resendhook.Notice, error) {
	data := []byte(body)
	return e.Verify(svixtest.Headers([]byte(key), "msg_123", time.Now(), data), data)
}

func TestDelivery(t *testing.T) {
	r := recipients(t, source, map[string][]byte{"one": bytes.Repeat([]byte{1}, 32)})
	e := endpoint(t, r, key)
	n, err := verify(e, delivered)
	if err != nil || n.Type != resendhook.Delivered || n.EventID != "msg_123" || n.SourceID != source {
		t.Fatalf("wrong notice: %v", err)
	}
	d := n.Delivery
	if d.EmailID != emailID || d.DeliveryID != deliveryID || !d.OccurredAt.Equal(time.Date(2026, 2, 22, 23, 41, 12, 126000000, time.UTC)) || !r.Match(d.Recipient, witness(t, r, address)) {
		t.Fatal("wrong delivery")
	}
	if _, err := verify(endpoint(t, r, "unrelated secret"), delivered); !errors.Is(err, svix.ErrInvalid) {
		t.Fatalf("untrusted notice: %v", err)
	}
	encoded, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	var stored resendhook.Delivery
	if err := json.Unmarshal(encoded, &stored); err != nil {
		t.Fatal(err)
	}
	replay, err := verify(e, "\n"+strings.Replace(delivered, "confidential subject", "other", 1))
	if err != nil || replay.EventID != n.EventID || !e.Equivalent(stored, replay.Delivery) {
		t.Fatal("equivalent delivery lost")
	}
	var logs bytes.Buffer
	slog.New(slog.NewJSONHandler(&logs, nil)).Info("diagnostic", "notice", n, "delivery", d, "recipient", d.Recipient, "config", r, "endpoint", e)
	if got := fmt.Sprintf("%v|%+v|%#v", e, e, e); got != "[redacted]|[redacted]|resendhook.Endpoint{[redacted]}" {
		t.Fatalf("endpoint formatting = %q", got)
	}
	diagnostic := logs.String() + fmt.Sprintf("%+v %#v %#v %v %#v %v", n, d, r, e, e, d.Recipient)
	if !strings.Contains(logs.String(), `"endpoint":"[redacted]"`) {
		t.Fatalf("endpoint not explicitly redacted in logs: %s", logs.String())
	}
	if strings.Contains(diagnostic, base64.StdEncoding.EncodeToString(d.Recipient["one"])) {
		t.Fatal("witness disclosed")
	}
	for _, canary := range []string{address, "confidential subject", key, "111-222-333", "private"} {
		if strings.Contains(diagnostic, canary) || bytes.Contains(encoded, []byte(canary)) {
			t.Fatal("sensitive content retained")
		}
	}
	var nilEndpoint *resendhook.Endpoint
	for _, uninit := range []*resendhook.Endpoint{nilEndpoint, {}} {
		if got, err := verify(uninit, delivered); !errors.Is(err, svix.ErrInvalid) || got.SourceID != "" || got.EventID != "" || got.Type != "" || got.Delivery.Recipient != nil {
			t.Fatalf("uninitialized endpoint Verify() = (%+v, %v), want svix.ErrInvalid", got, err)
		}
		if uninit.Equivalent(d, d) {
			t.Fatal("uninitialized endpoint accepted equivalent delivery")
		}
	}
	validSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte(key))
	for _, badRecipients := range []*resendhook.Recipients{nil, {}} {
		if got, err := resendhook.New(badRecipients, validSecret); got != nil || !errors.Is(err, resendhook.ErrRecipients) {
			t.Fatalf("resendhook.New(%v) = (%v, %v), want ErrRecipients", badRecipients, got, err)
		}
	}
}
