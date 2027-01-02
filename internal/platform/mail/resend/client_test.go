package resend_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func newTestServer(t *testing.T, h http.HandlerFunc) (resend.Config, string) {
	t.Helper()
	return startTestServer(t, httptest.NewUnstartedServer(h))
}

func startTestServer(t *testing.T, srv *httptest.Server) (resend.Config, string) {
	t.Helper()
	srv.StartTLS()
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
	return resend.Config{
		BaseURL:              srv.URL,
		APIKeyFile:           keyPath,
		CAFile:               caPath,
		From:                 "Team <no-reply@example.test>",
		ReplyTo:              "support@example.test",
		RequestTimeoutMillis: 2000,
	}, apiKey
}

func newTestClient(t *testing.T, cfg resend.Config) *resend.Client {
	t.Helper()
	client, err := resend.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func TestConfigValidationAndRedaction(t *testing.T) {
	valid, apiKey := newTestServer(t, func(http.ResponseWriter, *http.Request) {
		t.Error("configuration reached provider")
	})

	client, err := resend.New(valid)
	if err != nil {
		t.Fatalf("New(valid) = %v", err)
	}
	defer client.CloseIdleConnections()

	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("cfg", "cfg", valid, "client", client)
	formatted := fmt.Sprintf("%v %+v %#v %v %+v %#v %s", valid, valid, valid, client, client, client, logBuf.String())
	if strings.Contains(formatted, apiKey) || strings.Contains(formatted, valid.APIKeyFile) || strings.Contains(formatted, valid.BaseURL) {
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
		{"base_url_with_userinfo", "BaseURL", func(c *resend.Config) { c.BaseURL = "https://user:re_url_canary@api.resend.com" }},
		{"missing_api_key_file", "APIKeyFile", func(c *resend.Config) { c.APIKeyFile = filepath.Join(t.TempDir(), "missing") }},
		{"invalid_from", "From", func(c *resend.Config) { c.From = "not-an-email" }},
		{"invalid_reply_to", "ReplyTo", func(c *resend.Config) { c.ReplyTo = "bad\r\nheader" }},
		{"timeout_too_low", "RequestTimeoutMillis", func(c *resend.Config) { c.RequestTimeoutMillis = 50 }},
		{"timeout_too_high", "RequestTimeoutMillis", func(c *resend.Config) { c.RequestTimeoutMillis = 10000 }},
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
			if tc.field == "BaseURL" && d.Reason != "invalid" {
				t.Fatal("expected a safe reason for the invalid provider address")
			}
			if logBuf.Len() != 0 {
				t.Fatal("New logged a configuration failure")
			}
		})
	}
}

func checkPost(t *testing.T, r *http.Request, msg mail.Message) {
	t.Helper()
	if r.Method != http.MethodPost || r.RequestURI != "/emails" || r.Header.Get("Idempotency-Key") != msg.DeliveryID {
		t.Error("unexpected request method, path or idempotency key")
	}
	var body struct {
		Text string `json:"text"`
	}
	if err := json.UnmarshalRead(r.Body, &body); err != nil || body.Text != msg.Text {
		t.Errorf("incomplete POST: %v", err)
	}
}

func TestResponseHeadersAndIdleConnections(t *testing.T) {
	t.Parallel()
	msg := mail.Message{DeliveryID: "one", To: "alice@example.test", Subject: "Hello", Text: "Alice"}
	var address atomic.Value
	cfg, _ := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		address.Store(r.RemoteAddr)
		w.Header().Set("X-Trace", strings.Repeat("a", 17<<10))
		_, _ = w.Write([]byte(`{"id":"receipt"}`))
	})
	client := newTestClient(t, cfg)
	if client.Timeout() != 2*time.Second {
		t.Fatalf("sender timeout = %v", client.Timeout())
	}
	send := func() {
		t.Helper()
		if receipt, err := client.Send(t.Context(), msg); err != nil || receipt.MessageID != "receipt" {
			t.Fatalf("send: %+v, %v", receipt, err)
		}
	}
	send()
	first := address.Load()
	send()
	if address.Load() != first {
		t.Fatal("idle connection was not reused")
	}
	client.CloseIdleConnections()
	send()
	if address.Load() == first {
		t.Fatal("idle connection remained open")
	}
}

func sampleMessage() mail.Message {
	return mail.Message{
		DeliveryID:      "019ff8c0-7248-795e-8260-53bec31e66a1",
		To:              "alice@example.test",
		Subject:         "Welcome",
		Text:            "Hello Alice",
		HTML:            "<p>Hello Alice</p>",
		TemplateName:    "invitation",
		TemplateVersion: 1,
	}
}

func TestSendValidation(t *testing.T) {
	t.Parallel()
	sample := sampleMessage()
	t.Run("uninitialized_sender", func(t *testing.T) {
		t.Parallel()
		for _, client := range []*resend.Client{nil, {}} {
			if client.Timeout() != 0 {
				t.Fatalf("uninitialized Timeout() = %v, want 0", client.Timeout())
			}
			if got := client.ApplySenderDefaults(sample); got != sample {
				t.Fatalf("uninitialized ApplySenderDefaults() = %+v, want %+v", got, sample)
			}
			client.CloseIdleConnections()
			if receipt, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrPermanent) || receipt.Valid() {
				t.Fatalf("uninitialized sender returned %+v, %v", receipt, err)
			}
		}
	})

	t.Run("invalid_message", func(t *testing.T) {
		t.Parallel()
		cfg, _ := newTestServer(t, func(http.ResponseWriter, *http.Request) {
			t.Error("invalid message reached provider")
		})
		client := newTestClient(t, cfg)
		for name, invalidate := range map[string]func(*mail.Message){
			"subject":   func(m *mail.Message) { m.Subject = "Hello\r\nBcc: other@example.test" },
			"recipient": func(m *mail.Message) { m.To = "invalid" },
			"delivery":  func(m *mail.Message) { m.DeliveryID = "" },
			"text":      func(m *mail.Message) { m.Text = "Hello\xff" },
			"html":      func(m *mail.Message) { m.HTML = "<p>Hello\xff</p>" },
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
}

func TestSendRequest(t *testing.T) {
	t.Parallel()
	sample := sampleMessage()
	t.Run("prefix_paths", func(t *testing.T) {
		t.Parallel()
		var gotPath atomic.Value
		baseCfg, _ := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotPath.Store(r.URL.EscapedPath())
			_, _ = io.WriteString(w, `{"id":"re_msg_42"}`)
		})
		for prefix, want := range map[string]string{
			"/tenants/a%2F": "/tenants/a%2F/emails",
			"/gateway//":    "/gateway/emails",
		} {
			cfg := baseCfg
			cfg.BaseURL += prefix
			if _, err := newTestClient(t, cfg).Send(t.Context(), sample); err != nil {
				t.Fatalf("%s: %v", prefix, err)
			}
			if got := gotPath.Load(); got != want {
				t.Errorf("%s send path = %q, want %q", prefix, got, want)
			}
		}
	})

	t.Run("success_with_idempotency_key_and_tags", func(t *testing.T) {
		t.Parallel()
		var accepted atomic.Int32
		var gotAuth, gotIdem, gotPath string
		var gotBody struct {
			From    string            `json:"from"`
			To      []string          `json:"to"`
			ReplyTo string            `json:"reply_to"`
			Headers map[string]string `json:"headers"`
			Subject string            `json:"subject"`
			Text    string            `json:"text"`
			HTML    string            `json:"html"`
			Tags    []struct {
				Name  string `json:"name"`
				Value string `json:"value"`
			} `json:"tags"`
		}
		cfg, apiKey := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				t.Error("expected POST")
			}
			gotPath = r.URL.Path
			gotAuth = r.Header.Get("Authorization")
			gotIdem = r.Header.Get("Idempotency-Key")
			if err := json.UnmarshalRead(r.Body, &gotBody); err != nil {
				t.Errorf("decode body: %v", err)
			}
			accepted.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"re_msg_42"}`))
		})
		cfg.BaseURL += "/gateway"
		client := newTestClient(t, cfg)

		receipt, err := client.Send(t.Context(), sample)
		if err != nil {
			t.Fatalf("Send() = %v", err)
		}
		if receipt.Provider != "resend" || receipt.MessageID != "re_msg_42" {
			t.Fatalf("receipt = %+v, want resend/re_msg_42", receipt)
		}
		if accepted.Load() != 1 || gotPath != "/gateway/emails" || gotAuth != "Bearer "+apiKey || gotIdem != sample.DeliveryID {
			t.Fatalf("path=%q auth=%q idem=%q", gotPath, gotAuth, gotIdem)
		}
		if gotBody.Headers["X-Entity-Ref-ID"] != sample.DeliveryID || gotBody.From != cfg.From ||
			gotBody.Subject != sample.Subject || gotBody.Text != sample.Text || gotBody.HTML != sample.HTML ||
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
		override.TemplateVersion = 0
		if _, err := client.Send(t.Context(), override); err != nil {
			t.Fatal(err)
		}
		if accepted.Load() != 2 || gotIdem != override.DeliveryID || gotBody.From != override.From || gotBody.ReplyTo != override.ReplyTo {
			t.Fatalf("sender overrides changed: %q, %q", gotBody.From, gotBody.ReplyTo)
		}
		if len(gotBody.Tags) != 2 || gotBody.Tags[1].Name != "template" || gotBody.Tags[1].Value != "invitation" {
			t.Fatalf("unexpected unversioned template tag: %+v", gotBody.Tags)
		}
	})
}

func captureLimits(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &logs
}

func TestSendProviderLimits(t *testing.T) {
	type limitCase struct {
		key         string
		apiName     string
		retryHeader string
		label       string
		kind        mail.LimitKind
		want        error
		wantDelay   time.Duration
		wantLevel   string
	}
	cases := []limitCase{
		{"rate_limit_exceeded", "rate_limit_exceeded", "7200", "rate", mail.RequestRate, mail.ErrRateLimited, 2 * time.Hour, "INFO"},
		{"rate_limit_no_retry_after", "rate_limit_exceeded", "", "rate", mail.RequestRate, mail.ErrRateLimited, 0, "WARN"},
		{"daily_quota_exceeded", "daily_quota_exceeded", "7200", "daily_quota", mail.DailyQuota, mail.ErrDailyQuota, 2 * time.Hour, "WARN"},
		{"monthly_quota_exceeded", "monthly_quota_exceeded", "7200", "monthly_quota", mail.MonthlyQuota, mail.ErrMonthlyQuota, 2 * time.Hour, "WARN"},
		{"unknown_provider_limit", "unknown_provider_limit", "7200", "unknown", 0, mail.ErrRateLimited, 2 * time.Hour, "WARN"},
	}
	byKey := make(map[string]limitCase, len(cases))
	for _, tc := range cases {
		byKey[tc.key] = tc
	}
	var accepted atomic.Int32
	cfg, _ := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		tc, ok := byKey[r.Header.Get("Idempotency-Key")]
		if !ok {
			t.Errorf("unexpected idempotency key %q", r.Header.Get("Idempotency-Key"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		accepted.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", tc.retryHeader)
		w.Header().Set("Ratelimit-Reset", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = fmt.Fprintf(w, `{"name":%q,"message":"private provider message"}`, tc.apiName)
	})
	client := newTestClient(t, cfg)
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			logs := captureLimits(t)
			msg := sampleMessage()
			msg.DeliveryID = tc.key
			before := accepted.Load()
			receipt, err := client.Send(t.Context(), msg)
			limit, ok := errors.AsType[*mail.RateLimitError](err)
			if !ok || !errors.Is(err, tc.want) || limit.Kind != tc.kind || limit.RetryAfter != tc.wantDelay ||
				limit.JobReason() != tc.want.Error() || limit.Error() != tc.want.Error() ||
				receipt != (mail.Receipt{}) || accepted.Load()-before != 1 {
				t.Fatalf("unexpected limit classification: receipt=%+v err=%v", receipt, err)
			}
			metrics := oteltest.CollectMetrics(t, reader)
			count := oteltest.IntSumPoints(t, metrics, "mail_provider_limits_total")
			if len(count) != 1 || count[0].Value != 1 {
				t.Fatalf("mail_provider_limits_total = %+v, want 1", count)
			}
			kind, _ := count[0].Attributes.Value("limit_kind")
			if kind.AsString() != tc.label || count[0].Attributes.Len() != 2 {
				t.Fatalf("unexpected provider labels %v", count[0].Attributes)
			}
			if tc.wantDelay == 0 {
				if _, recorded := metrics["mail_provider_retry_after_seconds"]; recorded {
					t.Fatal("unusable Retry-After recorded as a provider delay")
				}
			} else {
				wait := oteltest.HistogramPoints(t, metrics, "mail_provider_retry_after_seconds")
				if len(wait) != 1 || wait[0].Count != 1 || wait[0].Sum != tc.wantDelay.Seconds() || !count[0].Attributes.Equals(&wait[0].Attributes) {
					t.Fatalf("unexpected delay histogram: %+v", wait)
				}
			}
			if !strings.Contains(logs.String(), `"level":"`+tc.wantLevel+`"`) || !strings.Contains(logs.String(), `"limit_kind":"`+tc.label+`"`) ||
				strings.Contains(logs.String(), "private provider message") || strings.Contains(logs.String(), "unknown_provider_limit") {
				t.Fatalf("missing or unredacted limit diagnostic: %s", logs.String())
			}
		})
	}
}

func TestSendResponse(t *testing.T) {
	t.Parallel()
	padding := strings.Repeat("a", 70<<10)
	type respCase struct {
		name      string
		status    int
		body      string
		truncated bool
		wantErr   error
	}
	cases := []respCase{
		{"400_permanent", 400, `{"name":"validation_error","message":"re_provider_canary"}`, false, mail.ErrPermanent},
		{"409_concurrent_idempotent_in_progress", 409, `{"name":"concurrent_idempotent_requests","message":"in flight"}`, false, mail.ErrInProgress},
		{"timeout_remains_retryable", 408, `{"name":"concurrent_idempotent_requests","message":"timeout"}`, false, mail.ErrRetryable},
		{"409_changed_payload_permanent", 409, `{"name":"invalid_idempotent_request","message":"payload changed"}`, false, mail.ErrPermanent},
		{"409_truncated_after_name", 409, `{"name":"concurrent_idempotent_requests","message":"in fl`, true, mail.ErrRetryable},
		{"409_unknown", 409, `{"name":"unknown"}`, false, mail.ErrRetryable},
		{"500_retryable", 500, `{"name":"internal_server_error","message":"try again"}`, false, mail.ErrRetryable},
		{"redirect_refused_retryable", 307, "", false, mail.ErrRetryable},
		{"oversized_response_rejected", 200, `{"padding":"` + padding + `","id":"re_msg_42"}`, false, mail.ErrRetryable},
		{"empty_message_id_rejected", 200, `{"id":""}`, false, mail.ErrRetryable},
		{"invalid_message_id", 200, `{"id":"re msg"}`, false, mail.ErrRetryable},
		{"truncated_before_end_of_object", 200, `{"id":"re_msg_42"`, true, mail.ErrRetryable},
	}
	byKey := make(map[string]respCase, len(cases))
	for _, tc := range cases {
		byKey[tc.name] = tc
	}
	var accepted atomic.Int32
	cfg, _ := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		tc, ok := byKey[r.Header.Get("Idempotency-Key")]
		if !ok {
			t.Errorf("unexpected idempotency key %q", r.Header.Get("Idempotency-Key"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		msg := sampleMessage()
		msg.DeliveryID = tc.name
		checkPost(t, r, msg)
		accepted.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if tc.status == http.StatusTemporaryRedirect {
			w.Header().Set("Location", "/unexpected")
		}
		length := len(tc.body)
		if tc.truncated {
			length++
		}
		w.Header().Set("Content-Length", strconv.Itoa(length))
		w.WriteHeader(tc.status)
		_, _ = w.Write([]byte(tc.body))
	})
	client := newTestClient(t, cfg)
	for _, tc := range cases {
		msg := sampleMessage()
		msg.DeliveryID = tc.name
		before := accepted.Load()
		receipt, err := client.Send(t.Context(), msg)
		if !errors.Is(err, tc.wantErr) || err.Error() != tc.wantErr.Error() || receipt != (mail.Receipt{}) || accepted.Load()-before != 1 {
			t.Fatalf("%s: receipt=%+v err=%v accepted POSTs=%d, want zero receipt %v once", tc.name, receipt, err, accepted.Load()-before, tc.wantErr)
		}
	}
}

func TestSendCancellation(t *testing.T) {
	t.Parallel()
	sample := sampleMessage()
	for _, tc := range []struct {
		name    string
		wantErr error
		cause   error
	}{
		{"cancel_after_acceptance", context.Canceled, nil},
		{"remote_cancel", context.Canceled, errors.New("remote stop")},
		{"timeout_after_acceptance", mail.ErrRetryable, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			release := make(chan struct{})
			defer close(release)
			var accepted atomic.Int32
			cfg, _ := newTestServer(t, func(_ http.ResponseWriter, r *http.Request) {
				checkPost(t, r, sample)
				accepted.Add(1)
				if errors.Is(tc.wantErr, context.Canceled) {
					cancel(tc.cause)
				}
				<-release
			})
			if errors.Is(tc.wantErr, mail.ErrRetryable) {
				cfg.RequestTimeoutMillis = 500
			}
			client := newTestClient(t, cfg)
			receipt, err := client.Send(ctx, sample)
			if !errors.Is(err, tc.wantErr) || receipt != (mail.Receipt{}) || accepted.Load() != 1 {
				t.Fatalf("receipt=%+v err=%v accepted POSTs=%d", receipt, err, accepted.Load())
			}
		})
	}
}

func TestSendLostResponse(t *testing.T) {
	t.Parallel()
	sample := sampleMessage()
	for _, tc := range []struct {
		name  string
		proto string
	}{
		{"reused_connection_does_not_retry_post", "HTTP/1.1"},
		{"reset_stream_does_not_retry_post", "HTTP/2.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const warmKey = "warmup"
			var warmAddr atomic.Value
			warm := sample
			warm.DeliveryID = warmKey
			var accepted atomic.Int32
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Proto != tc.proto {
					t.Errorf("unexpected request: %s %s %s", r.Method, r.RequestURI, r.Proto)
				}
				switch r.Header.Get("Idempotency-Key") {
				case warmKey:
					checkPost(t, r, warm)
					warmAddr.Store(r.RemoteAddr)
					_, _ = w.Write([]byte(`{"id":"warm"}`))
				case sample.DeliveryID:
					checkPost(t, r, sample)
					if accepted.Add(1) == 1 && warmAddr.Load() != r.RemoteAddr {
						t.Error("target did not reuse the warm connection")
					}
					panic(http.ErrAbortHandler)
				default:
					t.Error("unexpected idempotency key")
				}
			}))
			srv.EnableHTTP2 = tc.proto == "HTTP/2.0"
			cfg, _ := startTestServer(t, srv)
			client := newTestClient(t, cfg)
			if receipt, err := client.Send(t.Context(), warm); err != nil || receipt.MessageID != "warm" {
				t.Fatalf("warmup: %+v, %v", receipt, err)
			}
			receipt, err := client.Send(t.Context(), sample)
			if !errors.Is(err, mail.ErrRetryable) || receipt != (mail.Receipt{}) || accepted.Load() != 1 {
				t.Fatalf("lost response: receipt=%+v err=%v accepted POSTs=%d, want one", receipt, err, accepted.Load())
			}
		})
	}
}
