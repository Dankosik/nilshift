package providerhttp_test

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/providerhttp"
	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/tlsroots"
)

var rates = configerr.New("rates")

func TestAttach(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "canary.pem")
	if err := os.WriteFile(bad, []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	large := filepath.Join(dir, "large-canary.pem")
	if err := os.WriteFile(large, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(large, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	cfg := providerhttp.Config{
		BaseURL: "https://rates.test/canary", CAFile: "system",
		TimeoutMillis: 350, MaxResponseBytes: 1024,
	}
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		e, err := providerhttp.Attach(life, cfg, rates)
		if err != nil {
			return err
		}
		if e.BaseURL.String() != cfg.BaseURL || e.Client().Timeout != 350*time.Millisecond {
			t.Error("lost provider route or timeout")
		}
		var logs bytes.Buffer
		slog.New(slog.NewJSONHandler(&logs, nil)).Info("ready", "settings", cfg, "endpoint", e)
		if strings.Contains(logs.String()+fmt.Sprintf("%v %#v %v %#v", cfg, cfg, e, e), "canary") {
			t.Error("provider configuration disclosed")
		}
		for _, tc := range []struct {
			field, reason string
			cause         error
			change        func(*providerhttp.Config)
		}{
			{"BaseURL", "invalid", nil, func(c *providerhttp.Config) { c.BaseURL += "#" }},
			{"CAFile", "required", nil, func(c *providerhttp.Config) { c.CAFile = "" }},
			{"CAFile", "invalid", tlsroots.ErrInvalid, func(c *providerhttp.Config) { c.CAFile = bad }},
			{"CAFile", "unreadable", regfile.ErrRead, func(c *providerhttp.Config) { c.CAFile = bad + ".missing" }},
			{"CAFile", "not_regular", regfile.ErrNotRegular, func(c *providerhttp.Config) { c.CAFile = dir }},
			{"CAFile", "too_large", regfile.ErrTooLarge, func(c *providerhttp.Config) { c.CAFile = large }},
			{"TimeoutMillis", "out_of_range", nil, func(c *providerhttp.Config) { c.TimeoutMillis = 0 }},
			{"TimeoutMillis", "out_of_range", nil, func(c *providerhttp.Config) { c.TimeoutMillis = 18_446_744_074_710 }},
			{"MaxResponseBytes", "out_of_range", nil, func(c *providerhttp.Config) { c.MaxResponseBytes = 0 }},
		} {
			invalid := cfg
			tc.change(&invalid)
			got, err := providerhttp.Attach(life, invalid, rates)
			d, ok := configerr.Details(err)
			if got != nil || !errors.Is(err, rates) || !ok || d.Field != tc.field || d.Reason != tc.reason || err.Error() != d.String() {
				t.Errorf("expected safe %s %s, got %v, %v", tc.field, tc.reason, got, err)
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Errorf("expected cause %v for %s %s, got %v", tc.cause, tc.field, tc.reason, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resources.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, err := providerhttp.Attach(nil, cfg, rates); got != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("rejected registration: %v, %v", got, err)
	}
}

func TestUnconfiguredEndpoint(t *testing.T) {
	var e providerhttp.Endpoint
	req := httptest.NewRequest(http.MethodGet, "https://rates.test", http.NoBody)
	if status, body, err := e.Read(req); status != 0 || body != nil || !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("unconfigured read: %d, %q, %v", status, body, err)
	}
}

func TestReadCompleteResponse(t *testing.T) {
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/partial":
			w.Header().Set("Content-Length", "6")
		case "/v1/overflow":
			_, _ = io.WriteString(w, "extra")
		case "/v1/lost":
			panic(http.ErrAbortHandler)
		case "/v1/refused":
			w.WriteHeader(http.StatusForbidden)
		default:
			t.Errorf("unexpected provider path %q", r.URL.Path)
		}
		_, _ = io.WriteString(w, "reply")
	}))
	server.StartTLS()
	dir := t.TempDir()
	ca := filepath.Join(dir, "rates.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "service.yaml")
	settings := fmt.Sprintf("BaseURL: %s/v1\nCAFile: %s\nTimeoutMillis: 5000\nMaxResponseBytes: 5\n", server.URL, ca)
	if err := os.WriteFile(cfgPath, []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := service.Load[providerhttp.Config](cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var e *providerhttp.Endpoint
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		e, err = providerhttp.Attach(life, cfg, rates)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resources.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	t.Run("foreign authority", func(t *testing.T) {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GetConn: func(string) { t.Error("attempted connection for a different authority") },
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v1/refused", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = "other.test"
		if status, body, err := e.Read(req); status != 0 || body != nil || !errors.Is(err, providerhttp.ErrUnavailable) {
			t.Fatalf("foreign authority: %d, %q, %v", status, body, err)
		}
	})
	for _, path := range []string{"refused", "partial", "overflow", "lost"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, e.BaseURL.JoinPath(path).String()+"?q=canary", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		status, body, err := e.Read(req)
		if path == "refused" {
			if err != nil || status != http.StatusForbidden || string(body) != "reply" {
				t.Fatalf("complete refusal: %d, %q, %v", status, body, err)
			}
		} else if status != 0 || body != nil || !errors.Is(err, providerhttp.ErrUnavailable) || strings.Contains(err.Error(), "canary") {
			t.Errorf("%s returned %d, %q, %v", path, status, body, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{PutIdleConn: func(error) { cancel() }})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v1/refused", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	if status, body, err := e.Read(req); status != 0 || body != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled at end of response: %d, %q, %v", status, body, err)
	}
}
