package smtp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	netmail "net/mail"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
	"example.com/backend/internal/platform/service/configerr"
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
	boundary := valid
	boundary.From = "a@" + strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("a", 22) + ".test"
	if _, err := smtp.New(boundary); err != nil {
		t.Fatalf("sender with a 256-byte queue Message-ID rejected: %v", err)
	}
	for _, port := range []int{0, 65535} {
		relay := valid
		relay.Port = port
		if _, err := smtp.New(relay); err != nil {
			t.Errorf("New with port %d: %v", port, err)
		}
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
		{"embedded_port", "Host", func(c *smtp.Config) { c.Host = "smtp.example.test:587" }},
		{"negative_port", "Port", func(c *smtp.Config) { c.Port = -1 }},
		{"port_out_of_range", "Port", func(c *smtp.Config) { c.Port = 65536 }},
		{"username_without_password", "PasswordFile", func(c *smtp.Config) { c.PasswordFile = "" }},
		{"password_without_username", "Username", func(c *smtp.Config) { c.Username = "" }},
		{"invalid_from", "From", func(c *smtp.Config) { c.From = "not-valid" }},
		{"invalid_idna", "From", func(c *smtp.Config) { c.From = "ops@bücher_.example" }},
		{"unusable_message_id", "From", func(c *smtp.Config) {
			c.From = "a@" + strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("a", 23) + ".test"
		}},
		{"crlf_reply_to", "ReplyTo", func(c *smtp.Config) { c.ReplyTo = "a@b.test\r\nBcc: evil@x.test" }},
		{"timeout_too_small", "RequestTimeoutMillis", func(c *smtp.Config) { c.RequestTimeoutMillis = 50 }},
		{"timeout_too_large", "RequestTimeoutMillis", func(c *smtp.Config) { c.RequestTimeoutMillis = 9000 }},
		{"missing_ca", "CAFile", func(c *smtp.Config) { c.CAFile = filepath.Join(t.TempDir(), "missing.crt") }},
		{"invalid_username", "Username", func(c *smtp.Config) { c.Username = "bad\nname" }},
		{"missing_password", "PasswordFile", func(c *smtp.Config) { c.PasswordFile = filepath.Join(t.TempDir(), "missing") }},
		{"control_char_password", "PasswordFile", func(c *smtp.Config) {
			p := filepath.Join(t.TempDir(), "bad.pass")
			if err := os.WriteFile(p, []byte("bad\x00pass\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			c.PasswordFile = p
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			client, err := smtp.New(cfg)
			d, ok := configerr.Details(err)
			if client != nil || !errors.Is(err, smtp.ErrConfig) || !errors.Is(err, configerr.ErrInvalid) ||
				!ok || d.Component != "smtp" || d.Field != tc.field || d.Reason == "" || err.Error() != d.String() {
				t.Fatalf("New(%s) = %v, want smtp.ErrConfig identifying only %s", tc.name, err, tc.field)
			}
		})
	}
	if diagnostics.Len() != 0 {
		t.Fatal("New emitted diagnostics")
	}
}

func sampleMessage() mail.Message {
	return mail.Message{
		DeliveryID:      "019ff8c0-7248-795e-8260-53bec31e66a1",
		To:              "alice@example.test",
		Subject:         "Welcome aboard",
		Text:            "Plain hello",
		HTML:            "<p>HTML hello</p>",
		TemplateName:    "invitation",
		TemplateVersion: 1,
	}
}

func relayClient(t *testing.T, srv *smtptest.Server, cfg smtp.Config) *smtp.Client {
	t.Helper()
	cfg.Host, cfg.Port, cfg.CAFile = "127.0.0.1", srv.Port, srv.CAFile
	client, err := smtp.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestSTARTTLSMultipartMessage(t *testing.T) {
	sample := sampleMessage()
	srv := smtptest.Start(t, smtptest.STARTTLS, "")
	client := relayClient(t, srv, smtp.Config{
		From:                 "Team <no-reply@example.test>",
		ReplyTo:              "support@example.test",
		RequestTimeoutMillis: 3000,
	})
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
}

func TestRelayAuthenticationFailure(t *testing.T) {
	srv := smtptest.Start(t, smtptest.ImplicitTLSAuth, "")
	cfg := smtp.Config{ImplicitTLS: true, From: "sender@example.test"}
	for _, user := range []string{"", "mailer"} {
		if user != "" {
			cfg.Username = user
			cfg.PasswordFile = filepath.Join(t.TempDir(), "password")
			if err := os.WriteFile(cfg.PasswordFile, []byte("old-password"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		client := relayClient(t, srv, cfg)
		_, err := client.Send(t.Context(), sampleMessage())
		if !errors.Is(err, mail.ErrRetryable) || !errors.Is(err, smtp.ErrAuthentication) ||
			strings.Contains(err.Error(), "canary") || len(srv.Messages()) != 0 {
			t.Errorf("authentication failure with credentials=%t: %v", user != "", err)
		}
	}
}

func TestInternationalSenderMessageID(t *testing.T) {
	sample := sampleMessage()
	srv := smtptest.Start(t, smtptest.ImplicitTLS, "")
	client := relayClient(t, srv, smtp.Config{ImplicitTLS: true, From: "ops@bücher.example"})
	receipt, err := client.Send(t.Context(), sample)
	want := sample.DeliveryID + "@xn--bcher-kva.example"
	if err != nil || receipt.MessageID != want || len(srv.Messages()) != 1 {
		t.Fatalf("international sender: message ID %q, err=%v", receipt.MessageID, err)
	}
	message, err := netmail.ReadMessage(strings.NewReader(srv.Messages()[0]))
	if err != nil || message.Header.Get("Message-ID") != "<"+want+">" {
		t.Fatalf("wire ID differs from receipt: %v", err)
	}
	msg := sample
	for _, invalid := range []string{"order-é", "order:123", "order..123"} {
		msg.DeliveryID = invalid
		if _, err := client.Send(t.Context(), msg); !errors.Is(err, mail.ErrPermanent) || len(srv.Messages()) != 1 {
			t.Fatalf("invalid ID %q reached relay or returned %v", invalid, err)
		}
	}
	msg.DeliveryID = "order.123"
	if receipt, err := client.Send(t.Context(), msg); err != nil || receipt.MessageID != "order.123@xn--bcher-kva.example" {
		t.Fatalf("dotted ID returned %q, %v", receipt.MessageID, err)
	}
}

func TestInternationalMailboxRequiresSMTPUTF8(t *testing.T) {
	for _, mode := range []smtptest.Mode{smtptest.ImplicitTLS, smtptest.ImplicitTLSUTF8} {
		srv := smtptest.Start(t, mode, "")
		client := relayClient(t, srv, smtp.Config{ImplicitTLS: true, From: "sender@example.test"})
		msg := sampleMessage()
		msg.To = "élise@example.test"
		_, err := client.Send(t.Context(), msg)
		if mode == smtptest.ImplicitTLS {
			if !errors.Is(err, mail.ErrPermanent) || len(srv.Messages()) != 0 {
				t.Fatalf("without SMTPUTF8: err=%v, accepted=%d", err, len(srv.Messages()))
			}
		} else if err != nil || len(srv.Messages()) != 1 {
			t.Fatalf("with SMTPUTF8: err=%v, accepted=%d", err, len(srv.Messages()))
		}
	}
}

func TestCancelDuringEHLO(t *testing.T) {
	sample := sampleMessage()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatal("expected TCP listener")
	}
	client, err := smtp.New(smtp.Config{Host: "127.0.0.1", Port: addr.Port, From: "sender@example.test"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Send(ctx, sample)
		done <- err
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("220 ready\r\n")); err != nil {
		t.Fatal(err)
	}
	var buf [256]byte
	if _, err := conn.Read(buf[:]); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("cancel before submission: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled send stayed blocked on EHLO")
	}
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	if _, err := client.Send(expired, sample); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired send: %v", err)
	}
}

func TestCancelWhileWaitingForAcceptance(t *testing.T) {
	t.Run("recipient", func(t *testing.T) { checkCanceledSubmission(t, false) })
	t.Run("data", func(t *testing.T) { checkCanceledSubmission(t, true) })
}

func checkCanceledSubmission(t *testing.T, submitted bool) {
	t.Helper()
	srv := smtptest.Start(t, smtptest.STARTTLS, "")
	client := relayClient(t, srv, smtp.Config{From: "sender@example.test"})
	var received <-chan struct{}
	if submitted {
		received = srv.HoldNextReply()
	} else {
		received = srv.HoldCommand("RCPT")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Send(ctx, sampleMessage())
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
		if !errors.Is(err, context.Canceled) || errors.Is(err, mail.ErrRetryable) != submitted {
			t.Fatalf("canceled send returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled send still waiting for DATA reply")
	}
}

func TestReplySurvivesCancellation(t *testing.T) {
	for _, tc := range []struct {
		command string
		mode    smtptest.Mode
		want    error
	}{
		{"*", smtptest.ImplicitTLSAuth, smtp.ErrAuthentication},
		{"RSET", smtptest.ImplicitTLS, mail.ErrRetryable},
	} {
		t.Run(tc.command, func(t *testing.T) {
			srv := smtptest.Start(t, tc.mode, "451 unavailable")
			cfg := smtp.Config{ImplicitTLS: true, From: "sender@example.test"}
			if tc.mode == smtptest.ImplicitTLSAuth {
				cfg.Username, cfg.PasswordFile = "mailer", filepath.Join(t.TempDir(), "password")
				if err := os.WriteFile(cfg.PasswordFile, []byte("old-password"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			client := relayClient(t, srv, cfg)
			replied := srv.HoldCommand(tc.command)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			done := make(chan error, 1)
			go func() { _, err := client.Send(ctx, sampleMessage()); done <- err }()
			select {
			case <-replied:
				stop()
			case err := <-done:
				t.Fatalf("no cleanup after reply: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("no command after refusal")
			}
			if err := <-done; !errors.Is(err, tc.want) || errors.Is(err, context.Canceled) || len(srv.Messages()) != 0 {
				t.Fatalf("refusal became %v", err)
			}
		})
	}
}

func TestAcceptanceSurvivesDisconnect(t *testing.T) {
	sample := sampleMessage()
	srv := smtptest.Start(t, smtptest.CloseAfterAcceptance, "")
	client := relayClient(t, srv, smtp.Config{From: "sender@example.test", ImplicitTLS: true})
	srv.DropNextReply()
	if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) || errors.Is(err, context.Canceled) {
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
	badSubject := sample
	badSubject.Subject = "Hello\r\nBcc: evil@example.test"
	if _, err := client.Send(t.Context(), badSubject); !errors.Is(err, mail.ErrPermanent) || len(srv.Messages()) != 2 {
		t.Fatalf("CRLF subject reached transport or returned %v", err)
	}
}

func TestImplicitTLSAddressOverrides(t *testing.T) {
	srv := smtptest.Start(t, smtptest.ImplicitTLS, "")
	client := relayClient(t, srv, smtp.Config{
		From:                 "Team <no-reply@example.test>",
		ImplicitTLS:          true,
		RequestTimeoutMillis: 3000,
	})
	msg := sampleMessage()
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
}

func TestQuotedSenderMessageID(t *testing.T) {
	sample := sampleMessage()
	srv := smtptest.Start(t, smtptest.STARTTLS, "")
	client := relayClient(t, srv, smtp.Config{From: `"team@eu"@example.test`})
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
}

func TestSTARTTLSRefusesPlaintext(t *testing.T) {
	srv := smtptest.Start(t, smtptest.PlaintextOnly, "")
	client := relayClient(t, srv, smtp.Config{
		From:                 "Team <no-reply@example.test>",
		RequestTimeoutMillis: 2000,
	})
	if _, err := client.Send(t.Context(), sampleMessage()); !errors.Is(err, mail.ErrRetryable) {
		t.Fatalf("Send(plaintext) = %v, want ErrRetryable", err)
	}
	received := srv.Messages()
	if len(received) != 0 {
		t.Fatalf("plaintext server received %d messages, want 0", len(received))
	}
}

func TestRecipientReplyClassification(t *testing.T) {
	for _, tc := range []struct {
		code string
		want error
	}{
		{"500 5.5.1 syntax error", mail.ErrPermanent},
		{"550 5.1.1 user unknown", mail.ErrPermanent},
		{"451 4.7.1 try again later", mail.ErrRetryable},
	} {
		srv := smtptest.Start(t, smtptest.STARTTLS, tc.code)
		client := relayClient(t, srv, smtp.Config{
			From:                 "Team <no-reply@example.test>",
			RequestTimeoutMillis: 2000,
		})
		if _, err := client.Send(t.Context(), sampleMessage()); !errors.Is(err, tc.want) {
			t.Fatalf("Send(%q) = %v, want %v", tc.code, err, tc.want)
		}
	}
}

func TestInvalidUTF8BodiesRejectedBeforeTransport(t *testing.T) {
	srv := smtptest.Start(t, smtptest.STARTTLS, "")
	client := relayClient(t, srv, smtp.Config{
		From:                 "Team <no-reply@example.test>",
		RequestTimeoutMillis: 2000,
	})
	for name, mutate := range map[string]func(*mail.Message){
		"invalid_text": func(m *mail.Message) { m.Text = "Hello\xff" },
		"invalid_html": func(m *mail.Message) { m.HTML = "<p>Hello\xff</p>" },
	} {
		t.Run(name, func(t *testing.T) {
			msg := sampleMessage()
			mutate(&msg)
			receipt, err := client.Send(t.Context(), msg)
			if !errors.Is(err, mail.ErrPermanent) || receipt != (mail.Receipt{}) || len(srv.Messages()) != 0 {
				t.Fatalf("Send(%s) = (%+v, %v), delivered=%d, want ErrPermanent and 0 delivered", name, receipt, err, len(srv.Messages()))
			}
		})
	}
	valid := sampleMessage()
	valid.Text = "Привет, мир — café"
	valid.HTML = "<p>Übung — café</p>"
	receipt, err := client.Send(t.Context(), valid)
	if err != nil || !receipt.Valid() || len(srv.Messages()) != 1 {
		t.Fatalf("Send(valid UTF-8) = (%+v, %v), delivered=%d, want 1 delivered", receipt, err, len(srv.Messages()))
	}
}

func TestNilAndZeroClientFailClosed(t *testing.T) {
	var nilClient *smtp.Client
	if nilClient.Timeout() != 0 {
		t.Fatalf("nil Client.Timeout() = %v, want 0", nilClient.Timeout())
	}
	if _, err := nilClient.Send(t.Context(), sampleMessage()); !errors.Is(err, mail.ErrPermanent) {
		t.Fatalf("nil Client.Send() = %v, want ErrPermanent", err)
	}
	zeroClient := &smtp.Client{}
	if zeroClient.Timeout() != 0 {
		t.Fatalf("zero Client.Timeout() = %v, want 0", zeroClient.Timeout())
	}
	if _, err := zeroClient.Send(t.Context(), sampleMessage()); !errors.Is(err, mail.ErrPermanent) {
		t.Fatalf("zero Client.Send() = %v, want ErrPermanent", err)
	}
}

func TestInvalidAddressOverridesRejectedBeforeTransport(t *testing.T) {
	srv := smtptest.Start(t, smtptest.ImplicitTLS, "")
	client := relayClient(t, srv, smtp.Config{ImplicitTLS: true, From: "sender@example.test"})
	for _, tc := range []struct {
		name   string
		mutate func(*mail.Message)
	}{
		{name: "invalid_from_override", mutate: func(m *mail.Message) { m.From = "not-an-address" }},
		{name: "invalid_reply_to_override", mutate: func(m *mail.Message) { m.ReplyTo = "bad\r\naddress" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := sampleMessage()
			tc.mutate(&msg)
			if receipt, err := client.Send(t.Context(), msg); !errors.Is(err, mail.ErrPermanent) || receipt != (mail.Receipt{}) || len(srv.Messages()) != 0 {
				t.Fatalf("Send(%s) = (%+v, %v), delivered=%d, want ErrPermanent and 0 delivered", tc.name, receipt, err, len(srv.Messages()))
			}
		})
	}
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
