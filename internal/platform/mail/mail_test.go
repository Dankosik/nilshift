package mail_test

import (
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
