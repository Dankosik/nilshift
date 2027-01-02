package s3store_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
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

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func config(t *testing.T, handler http.HandlerFunc) s3store.Config {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	file := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return s3store.Config{
		Endpoint: server.URL, Region: "us-east-1", Bucket: "private-bucket",
		CAFile:          file("ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})),
		AccessKeyIDFile: file("access", []byte("accessCanary\n")), SecretAccessKeyFile: file("secret", []byte("secretCanary\n")),
		RequestTimeoutMillis: 3000,
	}
}

func openStore(t *testing.T, cfg s3store.Config) *s3store.Store {
	t.Helper()
	store, err := s3store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.CloseIdleConnections)
	return store
}

func TestClientPinsSignedRequests(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	accept := func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(http.StatusNoContent) }
	cfg := config(t, accept)
	other := httptest.NewTLSServer(http.HandlerFunc(accept))
	defer other.Close()
	client := openStore(t, cfg).Client().Options().HTTPClient
	for _, tc := range []struct {
		url, host string
		allowed   bool
	}{
		{cfg.Endpoint, "", true},
		{cfg.Endpoint, "different.example", false},
		{other.URL, "", false},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, tc.url+"/object", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = tc.host
		resp, err := client.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		if (err == nil) != tc.allowed || calls.Load() != 1 {
			t.Errorf("target %s Host %q: err=%v requests=%d", tc.url, tc.host, err, calls.Load())
		}
	}
}

func TestLocalConfig(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	cfg := config(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	openStore(t, cfg)
	t.Cleanup(func() {
		if calls.Load() != 0 {
			t.Fatal("New contacted storage")
		}
	})
	maxTimeoutMillis := time.Duration(math.MaxInt64).Milliseconds()
	maxCfg := cfg
	maxCfg.RequestTimeoutMillis = maxTimeoutMillis
	if store := openStore(t, maxCfg); store.RequestTimeout() != time.Duration(maxTimeoutMillis)*time.Millisecond {
		t.Fatalf("max RequestTimeout = %v", store.RequestTimeout())
	}
	for name, change := range map[string]func(*s3store.Config){
		"http":             func(c *s3store.Config) { c.Endpoint = "http://localhost" },
		"userinfo":         func(c *s3store.Config) { c.Endpoint = "https://user@localhost" },
		"host":             func(c *s3store.Config) { c.Endpoint = "https://localhost:0" },
		"path":             func(c *s3store.Config) { c.Endpoint += "/bucket" },
		"query":            func(c *s3store.Config) { c.Endpoint += "?key" },
		"fragment":         func(c *s3store.Config) { c.Endpoint += "#fragment" },
		"region":           func(c *s3store.Config) { c.Region = "" },
		"region path":      func(c *s3store.Config) { c.Region = "us/east" },
		"region delimiter": func(c *s3store.Config) { c.Region = "-east" },
		"region scope":     func(c *s3store.Config) { c.Region = "us east" },
		"bucket":           func(c *s3store.Config) { c.Bucket = "bad/path" },
		"bucket escape":    func(c *s3store.Config) { c.Bucket = "bad%2Fpath" },
		"bucket dots":      func(c *s3store.Config) { c.Bucket = "bad..bucket" },
		"bucket ARN":       func(c *s3store.Config) { c.Bucket = "arn:aws:s3:us-east-1:123456789012:accesspoint/demo" },
		"CA":               func(c *s3store.Config) { c.CAFile = c.AccessKeyIDFile },
		"access":           func(c *s3store.Config) { c.AccessKeyIDFile = c.CAFile },
		"secret":           func(c *s3store.Config) { c.SecretAccessKeyFile = "" },
		"timeout":          func(c *s3store.Config) { c.RequestTimeoutMillis = 0 },
		"negative timeout": func(c *s3store.Config) { c.RequestTimeoutMillis = -1 },
		"overflow":         func(c *s3store.Config) { c.RequestTimeoutMillis = maxTimeoutMillis + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bad := cfg
			change(&bad)
			if store, err := s3store.New(bad); store != nil || !errors.Is(err, s3store.ErrConfig) {
				t.Fatalf("invalid config: store=%v, err=%v", store, err)
			}
		})
	}
}

func TestCredentialFileDiagnostics(t *testing.T) {
	t.Parallel()
	cfg := config(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected storage request") })
	openStore(t, cfg)
	bad := cfg
	bad.SecretAccessKeyFile = t.TempDir()
	if store, err := s3store.New(bad); store != nil || !errors.Is(err, regfile.ErrNotRegular) ||
		!errors.Is(err, s3store.ErrConfig) || strings.Contains(err.Error(), bad.SecretAccessKeyFile) {
		t.Fatalf("missing or unsafe credential file cause: %v", err)
	}
	for _, tc := range []struct{ field, path, value string }{
		{"SecretAccessKeyFile", cfg.SecretAccessKeyFile, "secret\u00a0canary"},
		{"AccessKeyIDFile", cfg.AccessKeyIDFile, "access\x01canary"},
	} {
		if err := os.WriteFile(tc.path, []byte(tc.value), 0o600); err != nil {
			t.Fatal(err)
		}
		store, err := s3store.New(cfg)
		diagnostic, ok := configerr.Diagnostic(err)
		if store != nil || !errors.Is(err, s3store.ErrConfig) || !ok ||
			diagnostic != "configuration_invalid component=s3store field="+tc.field+" reason=invalid" {
			t.Errorf("expected a redacted invalid-field diagnostic for %s", tc.field)
		}
	}
}

func TestShutdown(t *testing.T) {
	t.Parallel()
	conns := make(chan string, 4)
	cfg := config(t, func(w http.ResponseWriter, r *http.Request) {
		conns <- r.RemoteAddr
		if r.URL.Path != "/archive.2026/key" {
			t.Errorf("unexpected bucket path %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	cfg.Bucket = "archive.2026"
	store := openStore(t, cfg)
	httpClient, ok := store.Client().Options().HTTPClient.(*http.Client)
	if !ok {
		t.Fatalf("unexpected SDK HTTPClient type %T", store.Client().Options().HTTPClient)
	}
	for i := range 4 {
		if err := store.Delete(t.Context(), "key"); err != nil {
			t.Fatal(err)
		}
		switch i {
		case 1:
			store.CloseIdleConnections()
		case 2:
			httpClient.CloseIdleConnections()
		}
	}
	first, second, third, fourth := <-conns, <-conns, <-conns, <-conns
	if first != second || second == third || third == fourth {
		t.Fatal("connection not returned to pool or not closed on shutdown")
	}
}

func TestUntrustedTLSAndRedirect(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	cfg := config(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/redirected" {
			t.Error("followed redirect")
		}
		http.Redirect(w, r, "/redirected", http.StatusTemporaryRedirect)
	})
	untrusted := cfg
	untrusted.CAFile = "system"
	if !errors.Is(openStore(t, untrusted).Delete(t.Context(), "key"), s3store.ErrUnavailable) || calls.Load() != 0 {
		t.Fatal("untrusted TLS accepted")
	}
	if !errors.Is(openStore(t, cfg).Delete(t.Context(), "key"), s3store.ErrUnavailable) || calls.Load() != 1 {
		t.Fatal("redirect accepted or retried")
	}
}

func TestBudgets(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"caller", "store", "cancel"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx := parent
			cfg := config(t, func(_ http.ResponseWriter, r *http.Request) {
				if name == "cancel" {
					cancel()
				}
				select {
				case <-r.Context().Done():
				case <-time.After(5 * time.Second):
					t.Error("request not canceled")
				}
			})
			want := context.DeadlineExceeded
			cfg.RequestTimeoutMillis = 10000
			switch name {
			case "caller":
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(parent, 80*time.Millisecond)
				defer stop()
			case "store":
				cfg.RequestTimeoutMillis = 80
			case "cancel":
				want = context.Canceled
			}
			store := openStore(t, cfg)
			if name == "store" && store.RequestTimeout() != 80*time.Millisecond {
				t.Fatalf("RequestTimeout = %v, want 80ms", store.RequestTimeout())
			}
			if body, err := store.ReadVerified(ctx, reference(), 3); body != nil || !errors.Is(err, want) {
				t.Fatalf("want %v, got %v", want, err)
			}
		})
	}
}

func TestSafeFailures(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	exporter := tracetest.NewInMemoryExporter()
	oteltest.RecordSpans(t, sdktrace.WithSyncer(exporter))
	ctx, span := otel.Tracer("test").Start(t.Context(), "caller")
	payload := []byte("bodyCanary")
	obj := reference()
	obj.Size = int64(len(payload))
	obj.SHA256 = sha256.Sum256(payload)
	var calls atomic.Int32
	cfg := config(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprintf(w, "<Error><Code>SlowDown</Code><Message>%s %s %s %s %s bodyCanary secretCanary</Message></Error>", r.Host, r.URL, r.Header.Get("Authorization"), r.Header.Get("X-Amz-Checksum-Sha256"), obj.Key)
	})
	store := openStore(t, cfg)
	_, putErr := store.PutVerified(ctx, obj.Key, payload)
	_, readErr := store.ReadVerified(ctx, obj, obj.Size)
	deleteErr := store.Delete(ctx, obj.Key)
	if calls.Load() != 3 {
		t.Fatalf("want one attempt per operation, got %d calls", calls.Load())
	}
	for op, err := range map[string]error{"put": putErr, "read": readErr, "delete": deleteErr} {
		if !errors.Is(err, s3store.ErrUnavailable) || !strings.Contains(err.Error(), op) {
			t.Fatalf("wrong outcome for %s", op)
		}
		span.RecordError(err)
		slog.ErrorContext(ctx, "storage failed", "error", err, "cfg", cfg, "store", store, "object", obj)
	}
	span.End()
	spans := exporter.GetSpans()
	out := logs.String()
	if !strings.Contains(out, "s3 put") || len(spans) != 1 || len(spans[0].Events) != 3 {
		t.Fatal("missing caller logs or trace events")
	}
	var diag strings.Builder
	diag.WriteString(out)
	for _, v := range []any{putErr, readErr, deleteErr, cfg, store, obj, spans} {
		_, _ = fmt.Fprintf(&diag, "%v %+v %#v", v, v, v)
	}
	for _, marker := range []string{cfg.Endpoint, strings.TrimPrefix(cfg.Endpoint, "https://"), cfg.Bucket, "accessCanary", "secretCanary", "bodyCanary", "keyCanary", hex.EncodeToString(obj.SHA256[:]), base64.StdEncoding.EncodeToString(obj.SHA256[:])} {
		if strings.Contains(diag.String(), marker) {
			t.Fatal("sensitive marker in diagnostics")
		}
	}
}

func TestZeroStoreRejectsOperations(t *testing.T) {
	t.Parallel()
	for _, store := range []*s3store.Store{nil, {}} {
		store.CloseIdleConnections()
		if store.Client() != nil {
			t.Fatalf("unopened Client = %v, want nil", store.Client())
		}
		if store.RequestTimeout() != 0 {
			t.Fatalf("unopened RequestTimeout = %v, want 0", store.RequestTimeout())
		}
		if _, err := store.PutVerified(t.Context(), "key", []byte("abc")); !errors.Is(err, s3store.ErrConfig) {
			t.Fatalf("unopened PutVerified = %v, want ErrConfig", err)
		}
		if _, err := store.ReadVerified(t.Context(), reference(), 10); !errors.Is(err, s3store.ErrConfig) {
			t.Fatalf("unopened ReadVerified = %v, want ErrConfig", err)
		}
		if _, err := store.ReadVersionVerified(t.Context(), reference(), "v1", 10); !errors.Is(err, s3store.ErrConfig) {
			t.Fatalf("unopened ReadVersionVerified = %v, want ErrConfig", err)
		}
		if err := store.Delete(t.Context(), "key"); !errors.Is(err, s3store.ErrConfig) {
			t.Fatalf("unopened Delete = %v, want ErrConfig", err)
		}
	}
}
