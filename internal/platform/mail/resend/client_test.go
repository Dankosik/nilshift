package resend_test

import (
	"bytes"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func newTestServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, resend.Config, string) {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	keyPath := filepath.Join(dir, "api.key")
	const apiKey = "re_secret_canary_9911"
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte(apiKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return srv, resend.Config{
		BaseURL:              srv.URL,
		APIKeyFile:           keyPath,
		CAFile:               caPath,
		From:                 "Team <no-reply@example.test>",
		ReplyTo:              "support@example.test",
		RequestTimeoutMillis: 2000,
	}, apiKey
}

func TestRetrieve(t *testing.T) {
	const id = "4ef9a417-02e9-4d39-ad75-9611e0fcc33c"
	const tag = "019ff8c0-7248-795e-8260-53bec31e66a1"
	const recipient = "private@example.test"
	const valid = `{"object":"email","id":"` + id + `","to":["` + recipient + `"],"message_id":"other","last_event":"opened","tags":[{"name":"delivery_id","value":"` + tag + `"}],"html":"private body"}`
	for _, tc := range []struct {
		name   string
		body   string
		status int
		want   error
	}{
		{"single", valid, 200, nil},
		{"wrong_id", strings.Replace(valid, id, tag, 1), 200, mail.ErrPermanent},
		{"multiple", strings.Replace(valid, recipient, recipient+`","other@example.test`, 1), 200, mail.ErrPermanent},
		{"bcc", strings.Replace(valid, `"to"`, `"bcc":["other@example.test"],"to"`, 1), 200, mail.ErrPermanent},
		{"duplicate_tag", strings.Replace(valid, `"tags":[`, `"tags":[{"name":"delivery_id","value":"`+tag+`"},`, 1), 200, mail.ErrPermanent},
		{"duplicate_id", strings.Replace(valid, `"id":`, `"id":"other","id":`, 1), 200, mail.ErrPermanent},
		{"trailing", valid + valid, 200, mail.ErrPermanent},
		{"unavailable", `{"message":"` + recipient + `"}`, 503, mail.ErrRetryable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			_, cfg, key := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.RequestURI() != "/emails/"+id || r.Header.Get("Authorization") == "" {
					t.Error("unexpected retrieve request")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			client, err := resend.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			got, err := client.Retrieve(t.Context(), id)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if err == nil && (got.Recipient != recipient || got.DeliveryID != tag || got.LastEvent != "opened") {
				t.Fatal("wrong email projection")
			}
			data, marshalErr := json.Marshal(got)
			diagnostic := fmt.Sprintf("%v %#v %v %s", got, got, err, data)
			if marshalErr != nil || strings.Contains(diagnostic, recipient) || strings.Contains(diagnostic, key) || strings.Contains(diagnostic, "private body") {
				t.Fatal("email data leaked")
			}
			if _, err := client.Retrieve(t.Context(), "unexpected/path"); !errors.Is(err, mail.ErrPermanent) || calls.Load() != 1 {
				t.Fatal("invalid id reached the provider")
			}
		})
	}
}

func TestConfigValidationAndRedaction(t *testing.T) {
	_, valid, apiKey := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	client, err := resend.New(valid)
	if err != nil {
		t.Fatalf("New(valid) = %v", err)
	}
	defer client.CloseIdleConnections()

	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("cfg", "cfg", valid, "client", client)
	formatted := fmt.Sprintf("%v %+v %#v %v %+v %#v %s", valid, valid, valid, client, client, client, logBuf.String())
	if strings.Contains(formatted, apiKey) || strings.Contains(formatted, valid.APIKeyFile) {
		t.Fatalf("secret leaked in formatted output: %s", formatted)
	}
	logBuf.Reset()
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(previousLogger) })

	sysCfg := valid
	sysCfg.BaseURL = ""
	sysCfg.CAFile = ""
	if c, err := resend.New(sysCfg); err != nil {
		t.Fatalf("New(default BaseURL/CAFile) = %v", err)
	} else {
		c.CloseIdleConnections()
	}
	if logBuf.Len() != 0 {
		t.Fatalf("New emitted diagnostics for a valid config: %s", &logBuf)
	}

	cases := []struct {
		name   string
		field  string
		mutate func(*resend.Config)
	}{
		{"http_base_url", "BaseURL", func(c *resend.Config) { c.BaseURL = "http://127.0.0.1:8080" }},
		{"uppercase_dns", "BaseURL", func(c *resend.Config) { c.BaseURL = "https://API.example.test" }},
		{"unspecified", "BaseURL", func(c *resend.Config) { c.BaseURL = "https://[::]" }},
		{"multicast", "BaseURL", func(c *resend.Config) { c.BaseURL = "https://224.0.0.1" }},
		{"invalid_port", "BaseURL", func(c *resend.Config) { c.BaseURL = "https://api.example.test:65536" }},
		{"empty_query", "BaseURL", func(c *resend.Config) { c.BaseURL += "?" }},
		{"empty_fragment", "BaseURL", func(c *resend.Config) { c.BaseURL += "#" }},
		{"base_url_with_query", "BaseURL", func(c *resend.Config) { c.BaseURL += "?x=1" }},
		{"base_url_with_userinfo", "BaseURL", func(c *resend.Config) { c.BaseURL = "https://user:re_url_canary@api.resend.com" }},
		{"missing_api_key_file", "APIKeyFile", func(c *resend.Config) { c.APIKeyFile = filepath.Join(t.TempDir(), "missing") }},
		{"invalid_from", "From", func(c *resend.Config) { c.From = "not-an-email" }},
		{"invalid_reply_to", "ReplyTo", func(c *resend.Config) { c.ReplyTo = "bad\r\nheader" }},
		{"timeout_too_low", "RequestTimeoutMillis", func(c *resend.Config) { c.RequestTimeoutMillis = 50 }},
		{"timeout_too_high", "RequestTimeoutMillis", func(c *resend.Config) { c.RequestTimeoutMillis = 10000 }},
		{"timeout_overflow", "RequestTimeoutMillis", func(c *resend.Config) { c.RequestTimeoutMillis = 18_446_744_074_710 }},
		{"missing_ca_file", "CAFile", func(c *resend.Config) { c.CAFile = filepath.Join(t.TempDir(), "missing.crt") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logBuf.Reset()
			cfg := valid
			tc.mutate(&cfg)
			client, err := resend.New(cfg)
			d, ok := configerr.Details(err)
			if client != nil || !errors.Is(err, resend.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) ||
				!ok || d.Component != "resend" || d.Field != tc.field || d.Reason == "" || err.Error() != d.String() {
				t.Fatalf("New(%s) = %v, want resend.ErrConfig identifying only %s", tc.name, err, tc.field)
			}
			if logBuf.Len() != 0 {
				t.Fatal("New logged a configuration failure")
			}
		})
	}
}

func TestSendSuccessHeadersTagsAndErrors(t *testing.T) {
	sample := mail.Message{
		DeliveryID:      "019ff8c0-7248-795e-8260-53bec31e66a1",
		To:              "alice@example.test",
		Subject:         "Welcome",
		Text:            "Hello Alice",
		HTML:            "<p>Hello Alice</p>",
		TemplateName:    "invitation",
		TemplateVersion: 1,
	}

	t.Run("uninitialized_sender", func(t *testing.T) {
		for _, client := range []*resend.Client{nil, {}} {
			if receipt, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrPermanent) || receipt.Valid() {
				t.Fatalf("uninitialized sender returned %+v, %v", receipt, err)
			}
		}
	})

	t.Run("invalid_message", func(t *testing.T) {
		_, cfg, _ := newTestServer(t, func(http.ResponseWriter, *http.Request) {
			t.Error("invalid message reached provider")
		})
		client, err := resend.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()
		for name, invalidate := range map[string]func(*mail.Message){
			"subject":   func(m *mail.Message) { m.Subject = "Hello\r\nBcc: other@example.test" },
			"recipient": func(m *mail.Message) { m.To = "invalid" },
			"delivery":  func(m *mail.Message) { m.DeliveryID = "" },
			"from":      func(m *mail.Message) { m.From = "broken" },
			"reply_to":  func(m *mail.Message) { m.ReplyTo = "user@example.test\r\n" },
		} {
			msg := sample
			invalidate(&msg)
			if _, err := client.Send(t.Context(), msg); !errors.Is(err, mail.ErrPermanent) {
				t.Errorf("invalid %s returned %v", name, err)
			}
		}
	})

	t.Run("success_with_idempotency_key_and_tags", func(t *testing.T) {
		var gotAuth, gotIdem, gotPath string
		var gotBody struct {
			From    string            `json:"from"`
			To      []string          `json:"to"`
			ReplyTo string            `json:"reply_to"`
			Headers map[string]string `json:"headers"`
			Tags    []struct {
				Name  string `json:"name"`
				Value string `json:"value"`
			} `json:"tags"`
		}
		_, cfg, apiKey := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			gotAuth = r.Header.Get("Authorization")
			gotIdem = r.Header.Get("Idempotency-Key")
			if err := json.UnmarshalRead(r.Body, &gotBody); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"re_msg_42"}`))
		})
		cfg.BaseURL += "/gateway"
		client, err := resend.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()

		receipt, err := client.Send(t.Context(), sample)
		if err != nil {
			t.Fatalf("Send() = %v", err)
		}
		if receipt.Provider != "resend" || receipt.MessageID != "re_msg_42" {
			t.Fatalf("receipt = %+v, want resend/re_msg_42", receipt)
		}
		if gotPath != "/gateway/emails" || gotAuth != "Bearer "+apiKey || gotIdem != sample.DeliveryID {
			t.Fatalf("path=%q auth=%q idem=%q", gotPath, gotAuth, gotIdem)
		}
		if gotBody.Headers["X-Entity-Ref-ID"] != sample.DeliveryID || gotBody.From != cfg.From ||
			gotBody.ReplyTo != cfg.ReplyTo || len(gotBody.To) != 1 || gotBody.To[0] != sample.To {
			t.Fatalf("unexpected payload: %+v", gotBody)
		}
		if len(gotBody.Tags) != 2 || gotBody.Tags[0].Name != "delivery_id" || gotBody.Tags[0].Value != sample.DeliveryID ||
			gotBody.Tags[1].Name != "template" || gotBody.Tags[1].Value != "invitation_v1" {
			t.Fatalf("unexpected tags: %+v", gotBody.Tags)
		}

		override := sample
		override.DeliveryID = "019ff8c0-7248-795e-8260-53bec31e66a2"
		override.From = "Sender <sender@other.example.test>"
		override.ReplyTo = "Reply <reply@other.example.test>"
		if _, err := client.Send(t.Context(), override); err != nil {
			t.Fatal(err)
		}
		if gotBody.From != override.From || gotBody.ReplyTo != override.ReplyTo {
			t.Fatalf("sender overrides changed: %q, %q", gotBody.From, gotBody.ReplyTo)
		}
	})

	captureLimits := func(t *testing.T) *bytes.Buffer {
		t.Helper()
		var logs bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		t.Cleanup(func() { slog.SetDefault(prev) })
		return &logs
	}
	for _, tc := range []struct {
		header string
		want   time.Duration
	}{
		{"4", 4 * time.Second},
		{"7200", 2 * time.Hour},
		{"9223372036", 9223372036 * time.Second},
		{"9223372037", math.MaxInt64},
		{"184467440737095516160", math.MaxInt64},
		{"184467440737095516160x", 0},
		{"0", 0},
		{"-4", 0},
		{"+4", 0},
		{"invalid", 0},
		{"", 0},
	} {
		t.Run("rate_limit_429_"+tc.header, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			logs := captureLimits(t)
			_, cfg, _ := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", tc.header)
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"name":"rate_limit_exceeded","message":"slow down"}`))
			})
			client, err := resend.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()

			_, err = client.Send(t.Context(), sample)
			rl, ok := errors.AsType[*mail.RateLimitError](err)
			if !ok || !errors.Is(err, mail.ErrRateLimited) || rl.Kind != mail.RequestRate || rl.RetryAfter != tc.want {
				t.Fatalf("Send(429) = %+v, want delay %v", rl, tc.want)
			}
			if tc.want == 0 {
				if !strings.Contains(logs.String(), `"level":"WARN"`) {
					t.Fatal("expected a warning for a rate limit without a usable delay")
				}
				if _, recorded := oteltest.CollectMetrics(t, reader)["mail_provider_retry_after_seconds"]; recorded {
					t.Fatal("unusable Retry-After recorded as a provider delay")
				}
			}
		})
	}

	t.Run("retry_after_date", func(t *testing.T) {
		when := time.Now().UTC().Truncate(time.Second).Add(2 * time.Hour)
		_, cfg, _ := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", when.Format(http.TimeFormat))
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"name":"rate_limit_exceeded","message":"slow down"}`))
		})
		client, err := resend.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()
		before := time.Until(when)
		_, err = client.Send(t.Context(), sample)
		limit, ok := errors.AsType[*mail.RateLimitError](err)
		if !ok || limit.RetryAfter < time.Until(when) || limit.RetryAfter > before {
			t.Fatalf("unexpected Retry-After date handling: %v", err)
		}
	})

	for _, tc := range []struct {
		name  string
		label string
		kind  mail.LimitKind
		want  error
	}{
		{"rate_limit_exceeded", "rate", mail.RequestRate, mail.ErrRateLimited},
		{"daily_quota_exceeded", "daily_quota", mail.DailyQuota, mail.ErrDailyQuota},
		{"monthly_quota_exceeded", "monthly_quota", mail.MonthlyQuota, mail.ErrMonthlyQuota},
		{"unknown_provider_limit", "unknown", 0, mail.ErrRateLimited},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			logs := captureLimits(t)
			_, cfg, _ := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "7200")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = fmt.Fprintf(w, `{"name":%q,"message":"private provider message"}`, tc.name)
			})
			client, err := resend.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			_, err = client.Send(t.Context(), sample)
			limit, ok := errors.AsType[*mail.RateLimitError](err)
			if !ok || !errors.Is(err, tc.want) || limit.Kind != tc.kind || limit.RetryAfter != 2*time.Hour ||
				limit.JobReason() != tc.want.Error() || limit.Error() != tc.want.Error() {
				t.Fatalf("unexpected limit classification: %v", err)
			}
			metrics := oteltest.CollectMetrics(t, reader)
			count := oteltest.IntSumPoints(t, metrics, "mail_provider_limits_total")
			wait := oteltest.HistogramPoints(t, metrics, "mail_provider_retry_after_seconds")
			if len(count) != 1 || count[0].Value != 1 || len(wait) != 1 || wait[0].Count != 1 || wait[0].Sum != 7200 {
				t.Fatal("expected one provider limit with a two-hour delay")
			}
			kind, _ := count[0].Attributes.Value("limit_kind")
			if kind.AsString() != tc.label || count[0].Attributes.Len() != 2 || !count[0].Attributes.Equals(&wait[0].Attributes) {
				t.Fatalf("unexpected provider labels %v", count[0].Attributes)
			}
			level := "WARN"
			if tc.kind == mail.RequestRate {
				level = "INFO"
			}
			if !strings.Contains(logs.String(), `"level":"`+level+`"`) || !strings.Contains(logs.String(), `"limit_kind":"`+tc.label+`"`) ||
				strings.Contains(logs.String(), "private provider message") || strings.Contains(logs.String(), "unknown_provider_limit") {
				t.Fatal("missing or unredacted limit diagnostic")
			}
		})
	}

	t.Run("status_and_hardening_mappings", func(t *testing.T) {
		cases := []struct {
			name    string
			handler http.HandlerFunc
			wantErr error
		}{
			{
				name: "422_permanent",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnprocessableEntity)
					_, _ = w.Write([]byte(`{"name":"validation_error","message":"bad domain"}`))
				},
				wantErr: mail.ErrPermanent,
			},
			{
				name: "409_concurrent_idempotent_in_progress",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`{"name":"concurrent_idempotent_requests","message":"in flight"}`))
				},
				wantErr: mail.ErrInProgress,
			},
			{
				name: "409_changed_payload_permanent",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`{"name":"invalid_idempotent_request","message":"payload changed"}`))
				},
				wantErr: mail.ErrPermanent,
			},
			{
				name: "timeout_remains_retryable",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusRequestTimeout)
					_, _ = w.Write([]byte(`{"name":"concurrent_idempotent_requests","message":"timeout"}`))
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "502_retryable",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusBadGateway)
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "redirect_refused_retryable",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Location", "https://evil.example/steal")
					w.WriteHeader(http.StatusTemporaryRedirect)
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "oversized_response_rejected",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"padding":"` + strings.Repeat("a", 70<<10) + `","id":"re_msg_42"}`))
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "empty_message_id_rejected",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"id":""}`))
				},
				wantErr: mail.ErrRetryable,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, cfg, _ := newTestServer(t, tc.handler)
				client, err := resend.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer client.CloseIdleConnections()
				if _, err := client.Send(t.Context(), sample); !errors.Is(err, tc.wantErr) {
					t.Fatalf("Send(%s) = %v, want %v", tc.name, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("dropped_connection_does_not_secretly_retry_post", func(t *testing.T) {
		var hits atomic.Int32
		_, cfg, _ := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusInternalServerError)
		})
		client, err := resend.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()

		if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("Send(dropped) = %v, want ErrRetryable", err)
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("server received %d POST attempts on dropped connection, want 1", got)
		}
	})
}
