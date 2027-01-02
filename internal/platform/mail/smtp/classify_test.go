package smtp

import (
	"context"
	"errors"
	"net"
	"net/textproto"
	"strings"
	"testing"
	"time"

	gomail "github.com/wneessen/go-mail"

	"example.com/backend/internal/platform/mail"
)

func TestClassifySendErrorDataCloseReplySurvivesCancellation(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		wire := textproto.NewConn(conn)
		if wire.PrintfLine("220 localhost ESMTP ready") != nil {
			return
		}
		for {
			line, err := wire.ReadLine()
			if err != nil {
				return
			}
			cmd, _, _ := strings.Cut(line, " ")
			switch strings.ToUpper(cmd) {
			case "EHLO":
				_ = wire.PrintfLine("250-localhost\r\n250 SIZE 1048576")
			case "DATA":
				if wire.PrintfLine("354 End data") != nil {
					return
				}
				if _, err := wire.ReadDotBytes(); err != nil {
					return
				}
				_ = wire.PrintfLine("451 4.7.1 try again later")
				return
			default:
				_ = wire.PrintfLine("250 OK")
			}
		}
	}()

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected addr %T", ln.Addr())
	}
	mc, err := gomail.NewClient("127.0.0.1",
		gomail.WithPort(tcpAddr.Port),
		gomail.WithTLSPolicy(gomail.NoTLS),
		gomail.WithoutNoop(),
		gomail.WithoutRset(),
	)
	if err != nil {
		t.Fatal(err)
	}
	session, err := mc.DialToSMTPClientWithContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mc.CloseWithSMTPClient(session) }()

	m := gomail.NewMsg()
	if err := m.From("sender@example.test"); err != nil {
		t.Fatal(err)
	}
	if err := m.To("alice@example.test"); err != nil {
		t.Fatal(err)
	}
	m.Subject("Hi")
	m.SetBodyString(gomail.TypeTextPlain, "Hello")

	rawErr := mc.SendWithSMTPClient(session, m)
	<-done
	sendErr, ok := errors.AsType[*gomail.SendError](rawErr)
	if !ok || sendErr.Reason != gomail.ErrSMTPDataClose || sendErr.ErrorCode() != 451 {
		t.Fatalf("expected ErrSMTPDataClose 451, got %v", rawErr)
	}

	canceled, stop := context.WithCancel(t.Context())
	stop()
	classified := classifySendError(canceled, rawErr)
	if !errors.Is(classified, mail.ErrRetryable) || errors.Is(classified, context.Canceled) {
		t.Fatalf("451 DATA close under cancel = %v, want pure mail.ErrRetryable", classified)
	}
}
