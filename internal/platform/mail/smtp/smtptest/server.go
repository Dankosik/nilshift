// Package smtptest provides an in-process loopback SMTP test server supporting
// STARTTLS, implicit TLS, auth failure, SMTPUTF8, and fault-injection modes.
package smtptest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/textproto"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Mode selects the TLS, extension, and protocol behavior simulated by Server.
type Mode int

const (
	// STARTTLS advertises and upgrades connections via STARTTLS.
	STARTTLS Mode = iota
	// ImplicitTLS wraps connections in TLS immediately upon accept.
	ImplicitTLS
	// PlaintextOnly serves cleartext without advertising STARTTLS.
	PlaintextOnly
	// CloseAfterAcceptance uses implicit TLS and drops the connection right after accepting DATA.
	CloseAfterAcceptance
	// ImplicitTLSUTF8 uses implicit TLS and advertises/requires SMTPUTF8 on MAIL FROM.
	ImplicitTLSUTF8
	// ImplicitTLSAuth uses implicit TLS and rejects AUTH with 535 and unauthenticated MAIL with 530.
	ImplicitTLSAuth
)

const sessionDeadline = 5 * time.Second

func (m Mode) usesImplicitTLS() bool {
	switch m {
	case ImplicitTLS, CloseAfterAcceptance, ImplicitTLSUTF8, ImplicitTLSAuth:
		return true
	case STARTTLS, PlaintextOnly:
		return false
	default:
		return false
	}
}

// Server is a loopback SMTP test server with an ephemeral self-signed CA.
type Server struct {
	Port        int
	CAFile      string
	rcptCode    string
	mu          sync.Mutex
	received    []string
	dropNext    bool
	holdNext    chan struct{}
	holdCommand string
	requested   chan struct{}
}

// Start launches a loopback Server in mode on an ephemeral port, writes its CA
// certificate to t.TempDir, and registers shutdown on t.Cleanup. Non-empty
// rcptCode overrides the RCPT reply line.
func Start(t *testing.T, mode Mode, rcptCode string) *Server {
	t.Helper()
	cert, caPEM := generateLocalCert(t)
	caPath := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if mode.usesImplicitTLS() {
		ln = tls.NewListener(ln, tlsCfg)
	}
	var workers sync.WaitGroup
	t.Cleanup(func() {
		_ = ln.Close()
		workers.Wait()
	})

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected addr %T", ln.Addr())
	}
	s := &Server{Port: tcpAddr.Port, CAFile: caPath, rcptCode: rcptCode}
	workers.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			workers.Go(func() {
				stop := context.AfterFunc(t.Context(), func() { _ = conn.Close() })
				defer stop()
				s.serve(conn, mode, tlsCfg)
			})
		}
	})
	return s
}

// HoldCommand stalls the server when command is next received, closing the
// returned channel once reached until the client disconnects.
func (s *Server) HoldCommand(command string) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.holdCommand = strings.ToUpper(command)
	s.requested = make(chan struct{})
	return s.requested
}

// HoldNextReply stalls the server after receiving the next DATA body before
// sending 250 Queued, closing the returned channel once stalled.
func (s *Server) HoldNextReply() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.holdNext = make(chan struct{})
	return s.holdNext
}

// DropNextReply causes the server to close the connection without sending
// 250 Queued after receiving the next DATA body.
func (s *Server) DropNextReply() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropNext = true
}

// Messages returns a defensive copy of all raw DATA bodies received so far.
func (s *Server) Messages() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.received)
}

func (s *Server) shouldHoldCommand(command string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.requested == nil || command != s.holdCommand {
		return false
	}
	close(s.requested)
	s.requested = nil
	return true
}

func ehloReply(mode Mode) string {
	switch mode {
	case STARTTLS:
		return "250-localhost\r\n250 STARTTLS"
	case ImplicitTLSUTF8:
		return "250-localhost\r\n250 SMTPUTF8"
	case ImplicitTLSAuth:
		return "250-localhost\r\n250 AUTH PLAIN"
	case ImplicitTLS, CloseAfterAcceptance, PlaintextOnly:
		return "250-localhost\r\n250 SIZE 1048576"
	default:
		return "250-localhost\r\n250 SIZE 1048576"
	}
}

func (s *Server) serve(conn net.Conn, mode Mode, tlsCfg *tls.Config) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(sessionDeadline))
	wire := textproto.NewConn(conn)
	if wire.PrintfLine("220 localhost ESMTP ready") != nil {
		return
	}
	for {
		line, err := wire.ReadLine()
		if err != nil {
			return
		}
		command, _, _ := strings.Cut(line, " ")
		reply := "250 OK"
		command = strings.ToUpper(command)
		if s.shouldHoldCommand(command) {
			_, _ = wire.ReadLine()
			return
		}
		switch command {
		case "EHLO":
			reply = ehloReply(mode)
		case "AUTH":
			reply = "535 5.7.8 invalid credentials canary"
		case "MAIL":
			if mode == ImplicitTLSAuth {
				reply = "530 5.7.0 authentication required canary"
			} else if mode == ImplicitTLSUTF8 && !strings.Contains(line, " SMTPUTF8") {
				reply = "550 SMTPUTF8 required"
			}
		case "STARTTLS":
			if mode != STARTTLS || wire.PrintfLine("220 Ready to start TLS") != nil {
				return
			}
			conn = tls.Server(conn, tlsCfg)
			wire = textproto.NewConn(conn)
			mode = ImplicitTLS
			continue
		case "RCPT":
			if s.rcptCode != "" {
				reply = s.rcptCode
			}
		case "DATA":
			if !s.receiveData(wire) || mode == CloseAfterAcceptance {
				return
			}
			continue
		case "QUIT":
			_ = wire.PrintfLine("221 Bye")
			return
		}
		if wire.PrintfLine("%s", reply) != nil {
			return
		}
	}
}

func (s *Server) receiveData(wire *textproto.Conn) bool {
	if wire.PrintfLine("354 End data with <CR><LF>.<CR><LF>") != nil {
		return false
	}
	body, err := wire.ReadDotBytes()
	if err != nil {
		return false
	}
	s.mu.Lock()
	s.received = append(s.received, string(body))
	drop, hold := s.dropNext, s.holdNext
	s.dropNext, s.holdNext = false, nil
	s.mu.Unlock()
	if hold != nil {
		close(hold)
		_, _ = wire.ReadLine()
		return false
	}
	return !drop && wire.PrintfLine("250 Queued") == nil
}

func generateLocalCert(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert, certPEM
}
