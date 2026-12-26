package smtp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	netmail "net/mail"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
	"example.com/backend/internal/platform/runtime/configerr"
)

func TestConfigValidationAndRedaction(t *testing.T) {
	var diagnostics bytes.Buffer
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&diagnostics, nil)))
	t.Cleanup(func() { slog.SetDefault(previousLogger) })

	srv := smtptest.Start(t, smtptest.STARTTLS, "")
	passPath := filepath.Join(t.TempDir(), "smtp.pass")
	const passSecret = "smtp_pass_canary_4422"
	if err := os.WriteFile(passPath, []byte(passSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	valid := smtp.Config{
		Host:                 "127.0.0.1",
		Port:                 srv.Port,
		Username:             "mailer",
		PasswordFile:         passPath,
		CAFile:               srv.CAFile,
		From:                 "Team <no-reply@example.test>",
		ReplyTo:              "support@example.test",
		RequestTimeoutMillis: 2000,
	}
	client, err := smtp.New(valid)
	if err != nil {
		t.Fatalf("New(valid) = %v", err)
	}
	for _, host := range []string{"unix-relay.internal", "2001:db8::1"} {
		relay := valid
		relay.Host = host
		if _, err := smtp.New(relay); err != nil {
			t.Errorf("New(%s) = %v", host, err)
		}
	}
	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("cfg", "cfg", valid, "client", client)
	formatted := fmt.Sprintf("%v %+v %#v %v %+v %#v %s", valid, valid, valid, client, client, client, logBuf.String())
	if strings.Contains(formatted, passSecret) || strings.Contains(formatted, passPath) {
		t.Fatalf("secret leaked in formatted output: %s", formatted)
	}

	cases := []struct {
		name   string
		field  string
		mutate func(*smtp.Config)
	}{
		{"empty_host", "Host", func(c *smtp.Config) { c.Host = "" }},
		{"uppercase_dns", "Host", func(c *smtp.Config) { c.Host = "SMTP.example.test" }},
		{"malformed_dns", "Host", func(c *smtp.Config) { c.Host = "smtp..example.test" }},
		{"unspecified", "Host", func(c *smtp.Config) { c.Host = "0.0.0.0" }},
		{"multicast", "Host", func(c *smtp.Config) { c.Host = "ff02::1" }},
		{"embedded_port", "Host", func(c *smtp.Config) { c.Host = "smtp.example.test:587" }},
		{"control_in_host", "Host", func(c *smtp.Config) { c.Host = "smtp\x00.test" }},
		{"unix_socket_rejected", "Host", func(c *smtp.Config) { c.Host = "unix:///tmp/mail.sock" }},
		{"port_out_of_range", "Port", func(c *smtp.Config) { c.Port = 70000 }},
		{"username_without_password", "PasswordFile", func(c *smtp.Config) { c.PasswordFile = "" }},
		{"password_without_username", "Username", func(c *smtp.Config) { c.Username = "" }},
		{"invalid_from", "From", func(c *smtp.Config) { c.From = "not-valid" }},
		{"crlf_reply_to", "ReplyTo", func(c *smtp.Config) { c.ReplyTo = "a@b.test\r\nBcc: evil@x.test" }},
		{"timeout_too_small", "RequestTimeoutMillis", func(c *smtp.Config) { c.RequestTimeoutMillis = 50 }},
		{"timeout_too_large", "RequestTimeoutMillis", func(c *smtp.Config) { c.RequestTimeoutMillis = 9000 }},
		{"missing_ca", "CAFile", func(c *smtp.Config) { c.CAFile = filepath.Join(t.TempDir(), "missing.crt") }},
		{"invalid_username", "Username", func(c *smtp.Config) { c.Username = "bad\nname" }},
		{"missing_password", "PasswordFile", func(c *smtp.Config) { c.PasswordFile = filepath.Join(t.TempDir(), "missing") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			client, err := smtp.New(cfg)
			if client != nil || !errors.Is(err, smtp.ErrConfig) || err.Error() != "field "+tc.field+": smtp_config" {
				t.Fatalf("New(%s) = %v, want smtp.ErrConfig identifying only %s", tc.name, err, tc.field)
			}
			if provider, field, ok := configerr.ProviderField(err); !ok || provider != "smtp" || field != tc.field {
				t.Errorf("unexpected field diagnostic %q %q", provider, field)
			}
		})
	}
	if diagnostics.Len() != 0 {
		t.Fatal("New emitted diagnostics")
	}
}

func TestSendSTARTTLSImplicitTLSNoDowngradeAndErrors(t *testing.T) {
	sample := mail.Message{
		DeliveryID:      "019ff8c0-7248-795e-8260-53bec31e66a1",
		To:              "alice@example.test",
		Subject:         "Welcome aboard",
		Text:            "Plain hello",
		HTML:            "<p>HTML hello</p>",
		TemplateName:    "invitation",
		TemplateVersion: 1,
	}

	t.Run("starttls_sends_mime_plain_and_html", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.STARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.Port,
			CAFile:               srv.CAFile,
			From:                 "Team <no-reply@example.test>",
			ReplyTo:              "support@example.test",
			RequestTimeoutMillis: 3000,
		})
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := client.Send(t.Context(), sample)
		if err != nil {
			t.Fatalf("Send(STARTTLS) = %v", err)
		}
		if receipt.Provider != "smtp" || receipt.MessageID != sample.DeliveryID+"@example.test" {
			t.Fatalf("unexpected receipt: %+v", receipt)
		}
		received := srv.Messages()
		if len(received) != 1 {
			t.Fatalf("received %d messages, want 1", len(received))
		}
		raw := received[0]
		for _, want := range []string{"Subject: Welcome aboard", "Plain hello", "<p>HTML hello</p>", "X-Entity-Ref-ID: " + sample.DeliveryID} {
			if !strings.Contains(raw, want) {
				t.Fatalf("MIME body missing %q:\n%s", want, raw)
			}
		}
		assertMIMEAddresses(t, raw, map[string]netmail.Address{
			"From":     {Name: "Team", Address: "no-reply@example.test"},
			"Reply-To": {Address: "support@example.test"},
			"To":       {Address: "alice@example.test"},
		})
	})

	t.Run("cancel_while_waiting_for_acceptance", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.STARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host: "127.0.0.1", Port: srv.Port, CAFile: srv.CAFile, From: "sender@example.test",
		})
		if err != nil {
			t.Fatal(err)
		}
		received := srv.HoldNextReply()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := client.Send(ctx, sample)
			done <- err
		}()
		select {
		case <-received:
		case err := <-done:
			t.Fatalf("send ended before DATA: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("server did not receive DATA")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled send returned %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("canceled send still waiting for DATA reply")
		}
	})

	t.Run("acceptance_survives_disconnect", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.CloseAfterAcceptance, "")
		client, err := smtp.New(smtp.Config{
			Host: "127.0.0.1", Port: srv.Port, CAFile: srv.CAFile, From: "sender@example.test", ImplicitTLS: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		srv.DropNextReply()
		if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("unconfirmed DATA returned %v", err)
		}
		receipt, err := client.Send(t.Context(), sample)
		if err != nil || !receipt.Valid() || len(srv.Messages()) != 2 {
			t.Fatalf("accepted DATA returned %+v, %v", receipt, err)
		}
		longID := sample
		longID.DeliveryID = strings.Repeat("x", 256)
		if _, err := client.Send(t.Context(), longID); !errors.Is(err, mail.ErrPermanent) || len(srv.Messages()) != 2 {
			t.Fatalf("oversize message ID reached transport or returned %v", err)
		}
	})

	t.Run("implicit_tls_sends_over_tls", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.ImplicitTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.Port,
			CAFile:               srv.CAFile,
			From:                 "Team <no-reply@example.test>",
			ImplicitTLS:          true,
			RequestTimeoutMillis: 3000,
		})
		if err != nil {
			t.Fatal(err)
		}
		msg := sample
		msg.From = "Sender Name <sender@other.example.test>"
		msg.ReplyTo = "Reply Name <reply@other.example.test>"
		receipt, err := client.Send(t.Context(), msg)
		if err != nil {
			t.Fatalf("Send(ImplicitTLS) = %v", err)
		}
		if receipt.MessageID != msg.DeliveryID+"@other.example.test" {
			t.Fatalf("MessageID = %q, want the override sender domain", receipt.MessageID)
		}
		received := srv.Messages()
		if len(received) != 1 {
			t.Fatalf("received %d messages, want 1", len(received))
		}
		assertMIMEAddresses(t, received[0], map[string]netmail.Address{
			"From":     {Name: "Sender Name", Address: "sender@other.example.test"},
			"Reply-To": {Name: "Reply Name", Address: "reply@other.example.test"},
		})
	})

	t.Run("quoted_local_part_does_not_change_message_id_domain", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.STARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host: "127.0.0.1", Port: srv.Port, CAFile: srv.CAFile, From: `"team@eu"@example.test`,
		})
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := client.Send(t.Context(), sample)
		if err != nil {
			t.Fatal(err)
		}
		messages := srv.Messages()
		if len(messages) != 1 {
			t.Fatalf("got %d messages, want one", len(messages))
		}
		msg, err := netmail.ReadMessage(strings.NewReader(messages[0]))
		if err != nil {
			t.Fatal(err)
		}
		want := sample.DeliveryID + "@example.test"
		if header := msg.Header.Get("Message-ID"); header != "<"+want+">" || receipt.MessageID != want {
			t.Fatalf("Message-ID %q, receipt %q, want %q", header, receipt.MessageID, want)
		}
	})

	t.Run("plaintext_server_refused_without_downgrade", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.PlaintextOnly, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.Port,
			CAFile:               srv.CAFile,
			From:                 "Team <no-reply@example.test>",
			RequestTimeoutMillis: 2000,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("Send(plaintext) = %v, want ErrRetryable", err)
		}
		received := srv.Messages()
		if len(received) != 0 {
			t.Fatalf("plaintext server received %d messages, want 0", len(received))
		}
	})

	t.Run("crlf_subject_rejected_permanently", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.STARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:   "127.0.0.1",
			Port:   srv.Port,
			CAFile: srv.CAFile,
			From:   "Team <no-reply@example.test>",
		})
		if err != nil {
			t.Fatal(err)
		}
		bad := sample
		bad.Subject = "Hello\r\nBcc: evil@example.test"
		if _, err := client.Send(t.Context(), bad); !errors.Is(err, mail.ErrPermanent) {
			t.Fatalf("Send(CRLF subject) = %v, want ErrPermanent", err)
		}
	})

	t.Run("smtp_5xx_permanent_and_4xx_retryable", func(t *testing.T) {
		for _, tc := range []struct {
			code string
			want error
		}{
			{"550 5.1.1 user unknown", mail.ErrPermanent},
			{"451 4.7.1 try again later", mail.ErrRetryable},
		} {
			srv := smtptest.Start(t, smtptest.STARTTLS, tc.code)
			client, err := smtp.New(smtp.Config{
				Host:                 "127.0.0.1",
				Port:                 srv.Port,
				CAFile:               srv.CAFile,
				From:                 "Team <no-reply@example.test>",
				RequestTimeoutMillis: 2000,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Send(t.Context(), sample); !errors.Is(err, tc.want) {
				t.Fatalf("Send(%q) = %v, want %v", tc.code, err, tc.want)
			}
		}
	})
}

func assertMIMEAddresses(t *testing.T, raw string, want map[string]netmail.Address) {
	t.Helper()
	message, err := netmail.ReadMessage(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	for name, address := range want {
		got, err := netmail.ParseAddress(message.Header.Get(name))
		if err != nil || *got != address {
			t.Errorf("%s header = %v, %v, want %v", name, got, err, address)
		}
	}
}
