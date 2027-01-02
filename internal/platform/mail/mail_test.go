package mail_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
)

func TestSendTimeoutBounds(t *testing.T) {
	for _, tc := range []struct {
		ms   int64
		want time.Duration
	}{{0, 5 * time.Second}, {99, 0}, {100, 100 * time.Millisecond}, {7000, 7 * time.Second}, {7001, 0}, {18_446_744_074_710, 0}} {
		if got, ok := mail.ResolveSendTimeoutMillis(tc.ms); got != tc.want || ok != (tc.want > 0) {
			t.Errorf("%d ms returned %v, %v", tc.ms, got, ok)
		}
	}
}

func TestReceiptValid(t *testing.T) {
	for _, tc := range []struct {
		name    string
		receipt mail.Receipt
		want    bool
	}{
		{name: "accepted", receipt: mail.Receipt{Provider: "smtp", MessageID: "123@example.test"}, want: true},
		{name: "at limits", receipt: mail.Receipt{Provider: strings.Repeat("x", 64), MessageID: strings.Repeat("y", 256)}, want: true},
		{name: "missing provider", receipt: mail.Receipt{MessageID: "123@example.test"}},
		{name: "missing message id", receipt: mail.Receipt{Provider: "resend"}},
		{name: "provider too long", receipt: mail.Receipt{Provider: strings.Repeat("x", 65), MessageID: "id"}},
		{name: "message id too long", receipt: mail.Receipt{Provider: "resend", MessageID: strings.Repeat("y", 257)}},
		{name: "unsafe provider", receipt: mail.Receipt{Provider: "smtp\r\nsecret", MessageID: "id"}},
		{name: "unsafe message id", receipt: mail.Receipt{Provider: "smtp", MessageID: "id\r\nsecret"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.receipt.Valid(); got != tc.want {
				t.Fatalf("Receipt.Valid() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTemplateRefValidate(t *testing.T) {
	for _, tc := range []struct {
		name string
		ref  mail.TemplateRef
		ok   bool
	}{
		{name: "single_char", ref: mail.TemplateRef{Name: "a", Version: 1}, ok: true},
		{name: "max_len_with_separators", ref: mail.TemplateRef{Name: "0_a-" + strings.Repeat("z", 60), Version: 2}, ok: true},
		{name: "empty_name", ref: mail.TemplateRef{Name: "", Version: 1}},
		{name: "leading_dash", ref: mail.TemplateRef{Name: "-invite", Version: 1}},
		{name: "leading_underscore", ref: mail.TemplateRef{Name: "_invite", Version: 1}},
		{name: "uppercase", ref: mail.TemplateRef{Name: "Invite", Version: 1}},
		{name: "space", ref: mail.TemplateRef{Name: "bad name", Version: 1}},
		{name: "too_long", ref: mail.TemplateRef{Name: "a" + strings.Repeat("b", 64), Version: 1}},
		{name: "zero_version", ref: mail.TemplateRef{Name: "invite", Version: 0}},
		{name: "negative_version", ref: mail.TemplateRef{Name: "invite", Version: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.ref.Validate()
			if (err == nil) != tc.ok {
				t.Fatalf("TemplateRef(%+v).Validate() = %v, want ok=%t", tc.ref, err, tc.ok)
			}
		})
	}
}

func TestMessageValidUTF8Bodies(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  mail.Message
		want bool
	}{
		{name: "empty", msg: mail.Message{}, want: true},
		{name: "ascii", msg: mail.Message{Text: "Hello", HTML: "<p>Hello</p>"}, want: true},
		{name: "multibyte_utf8", msg: mail.Message{Text: "Привет, café", HTML: "<p>Übung</p>"}, want: true},
		{name: "invalid_text", msg: mail.Message{Text: "Hello\xff", HTML: "<p>Hello</p>"}},
		{name: "invalid_html", msg: mail.Message{Text: "Hello", HTML: "<p>Hello\xfe</p>"}},
		{name: "truncated_utf8_text", msg: mail.Message{Text: "Hello\xc3"}},
		{name: "invalid_both", msg: mail.Message{Text: "\xff", HTML: "\xfe"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.msg.ValidUTF8Bodies(); got != tc.want {
				t.Fatalf("Message.ValidUTF8Bodies() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestParseSender(t *testing.T) {
	for _, tc := range []struct {
		name     string
		raw      string
		wantName string
		wantAddr string
		wantOK   bool
	}{
		{name: "bare_address", raw: "no-reply@example.test", wantAddr: "no-reply@example.test", wantOK: true},
		{name: "display_name", raw: "Team <no-reply@example.test>", wantName: "Team", wantAddr: "no-reply@example.test", wantOK: true},
		{name: "empty", raw: ""},
		{name: "not_an_address", raw: "not-an-email"},
		{name: "multiple_addresses", raw: "a@example.test, b@example.test"},
		{name: "crlf_injection", raw: "no-reply@example.test\r\nBcc: evil@example.test"},
		{name: "invalid_utf8", raw: "Team \xff <no-reply@example.test>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := mail.ParseSender(tc.raw)
			if !tc.wantOK {
				if got != nil {
					t.Fatalf("ParseSender(%q) = %+v, want nil", tc.raw, got)
				}
				return
			}
			if got == nil || got.Name != tc.wantName || got.Address != tc.wantAddr {
				t.Fatalf("ParseSender(%q) = %+v, want (%q, %q)", tc.raw, got, tc.wantName, tc.wantAddr)
			}
		})
	}
}

func TestMessageValidDeliveryHeaders(t *testing.T) {
	base := mail.Message{
		DeliveryID: "019ff8c0-7248-795e-8260-53bec31e66a1",
		To:         "alice@example.test",
		Subject:    "Welcome aboard",
	}
	for _, tc := range []struct {
		name   string
		mutate func(*mail.Message)
		want   bool
	}{
		{name: "valid", mutate: func(*mail.Message) {}, want: true},
		{name: "delivery_id_at_limit", mutate: func(m *mail.Message) { m.DeliveryID = strings.Repeat("d", 256) }, want: true},
		{name: "delivery_id_over_limit", mutate: func(m *mail.Message) { m.DeliveryID = strings.Repeat("d", 257) }},
		{name: "empty_delivery_id", mutate: func(m *mail.Message) { m.DeliveryID = "" }},
		{name: "display_name_in_to", mutate: func(m *mail.Message) { m.To = "Alice <alice@example.test>" }},
		{name: "empty_subject", mutate: func(m *mail.Message) { m.Subject = "" }},
		{name: "control_char_in_subject", mutate: func(m *mail.Message) { m.Subject = "Hello\r\nBcc: evil@example.test" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := base
			tc.mutate(&msg)
			if got := msg.ValidDeliveryHeaders(); got != tc.want {
				t.Fatalf("Message.ValidDeliveryHeaders() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestValidResendEmailID(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   string
		want bool
	}{
		{name: "valid", id: "re_email_12345", want: true},
		{name: "at_limit", id: strings.Repeat("a", mail.MaxMessageIDBytes), want: true},
		{name: "over_limit", id: strings.Repeat("a", mail.MaxMessageIDBytes+1)},
		{name: "empty", id: ""},
		{name: "contains_space", id: "re email"},
		{name: "contains_at", id: "re@example.test"},
		{name: "control_char", id: "re_email\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mail.ValidResendEmailID(tc.id); got != tc.want {
				t.Fatalf("ValidResendEmailID(%q) = %t, want %t", tc.id, got, tc.want)
			}
		})
	}
}

func TestRateLimitErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      *mail.RateLimitError
		specific error
		wantCode string
	}{
		{name: "request_rate", err: &mail.RateLimitError{Kind: mail.RequestRate}, specific: mail.ErrRateLimited, wantCode: "mail_rate_limited"},
		{name: "daily_quota", err: &mail.RateLimitError{Kind: mail.DailyQuota}, specific: mail.ErrDailyQuota, wantCode: "mail_daily_quota_exceeded"},
		{name: "monthly_quota", err: &mail.RateLimitError{Kind: mail.MonthlyQuota}, specific: mail.ErrMonthlyQuota, wantCode: "mail_monthly_quota_exceeded"},
		{name: "zero_kind", err: &mail.RateLimitError{}, specific: mail.ErrRateLimited, wantCode: "mail_rate_limited"},
		{name: "unknown_kind", err: &mail.RateLimitError{Kind: 99}, specific: mail.ErrRateLimited, wantCode: "mail_rate_limited"},
		{name: "nil_receiver", err: nil, specific: mail.ErrRateLimited, wantCode: "mail_rate_limited"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, mail.ErrRateLimited) || !errors.Is(tc.err, tc.specific) {
				t.Fatalf("RateLimitError %+v failed sentinel matching against ErrRateLimited / %v", tc.err, tc.specific)
			}
			if tc.err.Error() != tc.wantCode || tc.err.JobReason() != tc.wantCode {
				t.Fatalf("RateLimitError = (%q, %q), want %q", tc.err.Error(), tc.err.JobReason(), tc.wantCode)
			}
		})
	}
}
