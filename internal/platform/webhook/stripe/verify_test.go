package stripe_test

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	sdk "github.com/stripe/stripe-go/v87"

	"example.com/backend/internal/platform/webhook/stripe"
)

func signed(body, key string, stamp time.Time) http.Header {
	payload := sdk.GenerateTestSignedPayload(&sdk.UnsignedPayload{Payload: []byte(body), Secret: key, Timestamp: stamp})
	return http.Header{"Stripe-Signature": {payload.Header}}
}

func TestConfiguration(t *testing.T) {
	valid := config(t, secret)
	for _, cfg := range []stripe.Config{
		{},
		config(t),
		config(t, secret, " "),
		config(t, "sk_test_wrong_key"),
		{Source: stripe.Source{AccountID: "acct_test:other", Scope: "payments"}, SecretFiles: valid.SecretFiles},
		{Source: stripe.Source{Scope: "payments"}, SecretFiles: valid.SecretFiles},
		{Source: stripe.Source{AccountID: "acct_test"}, SecretFiles: valid.SecretFiles},
	} {
		if v, err := stripe.New(cfg); v != nil || !errors.Is(err, stripe.ErrConfig) {
			t.Error("accepted invalid Stripe configuration")
		}
	}
	v := verifier(t, valid)
	h := signed(processing, "whsec_wrong", time.Now())
	h.Set("Stripe-Signature", h.Get("Stripe-Signature")+",secret=whsec_****9876")
	if err := sdk.ValidatePayload([]byte(processing), h.Get("Stripe-Signature"), secret); err == nil || !strings.Contains(err.Error(), "ABCD") {
		t.Fatal("did not exercise SDK diagnostic containing key suffix")
	}
	got, err := v.Verify(h, []byte(processing))
	if got != (stripe.Notice{}) || !errors.Is(err, stripe.ErrUntrusted) || errors.Unwrap(err) != nil {
		t.Fatal("invalid signature disclosed verification details")
	}
	var log strings.Builder
	slog.New(slog.NewJSONHandler(&log, nil)).Error("rejected", "verifier", v, "error", err)
	diagnostic := fmt.Sprintf("%v %+v %#v %s", v, v, v, log.String())
	if !strings.Contains(diagnostic, "rejected") || strings.Contains(diagnostic, "ABCD") || strings.Contains(diagnostic, "9876") {
		t.Error("unsafe diagnostic")
	}
}

func TestSignatureAndRotation(t *testing.T) {
	const next = "whsec_next"
	overlap := verifier(t, config(t, secret, next))
	current := verifier(t, config(t, next))
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		oldHeader := signed(processing, secret, now)
		newHeader := signed(processing, next, now)
		newValue := newHeader.Get("Stripe-Signature")
		both := oldHeader.Clone()
		_, second, _ := strings.Cut(newValue, ",")
		both.Set("Stripe-Signature", both.Get("Stripe-Signature")+","+second)
		first, err := overlap.Verify(oldHeader, []byte(processing))
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range []http.Header{newHeader, both, signed(processing, next, now.Add(-5*time.Minute)), signed(processing, next, now.Add(5*time.Minute))} {
			for _, v := range []*stripe.Verifier{overlap, current} {
				if got, err := v.Verify(h, []byte(processing)); err != nil || got != first {
					t.Errorf("repeat = %+v, %v", got, err)
				}
			}
		}
		future := signed(processing, next, now.Add(301*time.Second))
		if sdk.ValidatePayload([]byte(processing), future.Get("Stripe-Signature"), next) != nil {
			t.Fatal("recheck SDK future skew behavior")
		}
		for name, h := range map[string]http.Header{
			"missing":          nil,
			"expired key":      oldHeader,
			"too old":          signed(processing, next, now.Add(-301*time.Second)),
			"too far ahead":    future,
			"two headers":      {"Stripe-Signature": {newValue, newValue}},
			"two timestamps":   {"Stripe-Signature": {"t=1," + newValue}},
			"combined headers": {"Stripe-Signature": {newValue + ", " + newValue}},
			"changed byte":     signed(processing+" ", next, now),
			"bare timestamp":   {"Stripe-Signature": {"t," + newValue}},
		} {
			if got, err := current.Verify(h, []byte(processing)); !errors.Is(err, stripe.ErrUntrusted) || got != (stripe.Notice{}) {
				t.Errorf("%s yielded %+v, %v", name, got, err)
			}
		}
		var nilVerifier *stripe.Verifier
		if got := nilVerifier.Source(); got != (stripe.Source{}) {
			t.Errorf("nil verifier Source() = %+v, want zero", got)
		}
		for _, v := range []*stripe.Verifier{nilVerifier, {}} {
			if got, err := v.Verify(newHeader, []byte(processing)); !errors.Is(err, stripe.ErrUntrusted) || got != (stripe.Notice{}) {
				t.Errorf("uninitialized verifier Verify() = (%+v, %v), want ErrUntrusted", got, err)
			}
		}
	})
}

const (
	secret     = "whsec_fixture_ABCD"
	processing = `{"id":"evt_test_123","object":"v2.core.event","type":"v1.payment_intent.processing","created":"2026-03-09T13:00:28.435Z","livemode":false,"context":null,"related_object":{"type":"payment_intent","id":"pi_123","url":"/v1/payment_intents/pi_123"}}`
)

func config(t *testing.T, keys ...string) stripe.Config {
	t.Helper()
	cfg := stripe.Config{Source: stripe.Source{AccountID: "acct_test", Scope: "payments"}}
	for _, key := range keys {
		path := filepath.Join(t.TempDir(), "signing-key")
		if err := os.WriteFile(path, []byte(key+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg.SecretFiles = append(cfg.SecretFiles, path)
	}
	return cfg
}

func verifier(t *testing.T, cfg stripe.Config) *stripe.Verifier {
	t.Helper()
	v, err := stripe.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestOpenSSLThinNotifications(t *testing.T) {
	cfg := config(t, secret)
	v := verifier(t, cfg)
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(time.Unix(1790000000, 0)))
		for _, tc := range []struct{ status, signature string }{
			{"processing", "8329d071d02628cf752164e7fc163c1c6fa90a7c423441e7b1fc7003c3a185d9"},
			{"succeeded", "04bf860168efe5d817cac8775852194c642403e8362e9e393b6bf08debd0c371"},
		} {
			body := strings.Replace(processing, "processing", tc.status, 1)
			header := http.Header{"Stripe-Signature": {"t=1790000000,v1=" + tc.signature}}
			got, err := v.Verify(header, []byte(body))
			want := stripe.Notice{Source: cfg.Source, EventID: "evt_test_123", Type: "v1.payment_intent." + tc.status, Created: time.Date(2026, 3, 9, 13, 0, 28, 435000000, time.UTC), Version: 1, PaymentIntentID: "pi_123"}
			if err != nil || got != want {
				t.Errorf("Verify(%s) = %+v, %v, want %+v", tc.status, got, err, want)
			}
		}
	})
}

func TestClassification(t *testing.T) {
	cfg := config(t, secret)
	v := verifier(t, cfg)
	for _, tc := range []struct {
		before, after string
		err           error
	}{
		{`"id":"evt_test_123"`, `"id":"evt_test_123","\u0069d":"evt_test_123"`, stripe.ErrEnvelope},
		{`"id":"pi_123"`, `"id":"pi_123","id":"pi_456"`, stripe.ErrEnvelope},
		{`"id":"evt_test_123"`, `"id":" "`, stripe.ErrEnvelope},
		{`"type":"v1.payment_intent.processing",`, "", stripe.ErrEnvelope},
		{`"livemode":false,`, "", stripe.ErrEnvelope},
		{`"livemode":false`, `"livemode":null`, stripe.ErrEnvelope},
		{`"object":"v2.core.event"`, `"object":"event"`, stripe.ErrEnvelope},
		{`"created":"2026-03-09T13:00:28.435Z",`, "", stripe.ErrEnvelope},
		{`}}`, `}}{}`, stripe.ErrEnvelope},
		{"false", "true", stripe.ErrUntrusted},
		{"null", `"acct_other"`, stripe.ErrUntrusted},
		{`"context":null`, `"account":"acct_other"`, stripe.ErrUntrusted},
		{`"type":"payment_intent"`, `"type":"charge"`, stripe.ErrProjection},
		{`"related_object"`, `"other"`, stripe.ErrProjection},
		{`"pi_123"`, `"pi_123_secret_client"`, stripe.ErrProjection},
		{`"pi_123"`, `"ch_123"`, stripe.ErrProjection},
		{`"pi_123"`, `[]`, stripe.ErrProjection},
		{`"pi_123"`, `null`, stripe.ErrProjection},
		{`"pi_123"`, `"pi_123/other"`, stripe.ErrProjection},
	} {
		body := strings.Replace(processing, tc.before, tc.after, 1)
		got, err := v.Verify(signed(body, secret, time.Now()), []byte(body))
		if !errors.Is(err, tc.err) {
			t.Errorf("%s to %s = %v, want %v", tc.before, tc.after, err, tc.err)
		}
		var want stripe.Notice
		if errors.Is(tc.err, stripe.ErrProjection) {
			want = stripe.Notice{Source: cfg.Source, EventID: "evt_test_123", Type: "v1.payment_intent.processing", Created: time.Date(2026, 3, 9, 13, 0, 28, 435000000, time.UTC)}
		}
		if got != want {
			t.Errorf("%s to %s gave %+v, want %+v", tc.before, tc.after, got, want)
		}
	}
	const other = `{"id":"evt_test_123","object":"v2.core.event","type":"v1.charge.created","created":"2026-03-09T13:00:28.435Z","livemode":false}`
	got, err := v.Verify(signed(other, secret, time.Now()), []byte(other))
	if !errors.Is(err, stripe.ErrUnsubscribed) || got.Source != cfg.Source || got.EventID != "evt_test_123" || got.Type != "v1.charge.created" || got.Version != 0 {
		t.Errorf("unsubscribed = %+v, %v", got, err)
	}
}

func TestEquivalence(t *testing.T) {
	verify := func(cfg stripe.Config, body, key string) stripe.Notice {
		t.Helper()
		n, err := verifier(t, cfg).Verify(signed(body, key, time.Now()), []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	cfg := config(t, secret)
	original := verify(cfg, processing, secret)
	if original.Source.ID() != "stripe:test:acct_test:payments" {
		t.Errorf("source = %s", original.Source.ID())
	}
	const reordered = `{ "extra": 0, "related_object":{"extra":"ok","id":"pi_123","type":"payment_intent"}, "type":"v1.payment_intent.processing", "created":"2026-03-09T13:00:29Z", "object":"v2.core.event","livemode":false,"id":"evt_test_123" }`
	if !original.Equivalent(verify(cfg, reordered, secret)) {
		t.Fatal("equivalent notice conflicts")
	}
	next := original
	next.Version++
	for _, n := range []stripe.Notice{
		next,
		verify(cfg, strings.Replace(processing, "pi_123", "pi_456", 1), secret),
		verify(cfg, strings.Replace(processing, "processing", "succeeded", 1), secret),
		verify(cfg, strings.Replace(processing, "evt_test_123", "evt_test_456", 1), secret),
	} {
		if original.Equivalent(n) {
			t.Error("changed notice accepted as equivalent")
		}
	}
	alternate := config(t, "whsec_other")
	alternate.Source.AccountID = "acct_other"
	other := verify(alternate, processing, "whsec_other")
	if other.Source.ID() == original.Source.ID() || original.Equivalent(other) {
		t.Fatal("accounts share event identity")
	}
	alternate.Source.AccountID = cfg.Source.AccountID
	alternate.Source.LiveMode = true
	live := verify(alternate, strings.Replace(processing, "false", "true", 1), "whsec_other")
	if live.Source.ID() == original.Source.ID() || original.Equivalent(live) {
		t.Fatal("modes share event identity")
	}
}
