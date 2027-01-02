package redis_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/redis/go-redis/v9/push"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

const filePassword = " literal+%?&user=other@host "

func testFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testConfig(t *testing.T) (redis.Config, *x509.Certificate) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		DNSNames:    []string{"valkey.test"},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return redis.Config{
		Address: "127.0.0.1:16379", User: "service2_cache", MaxConns: 4,
		CAFile:       testFile(t, "cache CA.pem", string(data)),
		PasswordFile: testFile(t, "password", filePassword+"\r\n"),
	}, ca
}

func newClient(t *testing.T, cfg redis.Config) *goredis.Client {
	t.Helper()
	client, err := redis.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func TestNewClientPinsAddressCredentialsAndTrust(t *testing.T) {
	base, ca := testConfig(t)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	for _, host := range []string{"127.0.0.1", "::1", "valkey.test"} {
		t.Run(host, func(t *testing.T) {
			cfg := base
			cfg.Address = net.JoinHostPort(host, "16379")
			client := newClient(t, cfg)
			opts := client.Options()
			if opts.Network != "tcp" || opts.Addr != cfg.Address || opts.Username != cfg.User || opts.Password != filePassword {
				t.Fatal("expected the selected address, role, and literal file password")
			}
			if strings.Contains(client.String(), "literal") || strings.Contains(client.String(), cfg.PasswordFile) {
				t.Fatal("client description disclosed the password or its source")
			}
			secure := opts.TLSConfig
			if secure == nil || secure.InsecureSkipVerify || secure.MinVersion < tls.VersionTLS12 ||
				secure.ServerName != host || !roots.Equal(secure.RootCAs) {
				t.Fatal("expected TLS with the configured CA and host verification")
			}
		})
	}

	t.Run("arbitrary_acl_roles", func(t *testing.T) {
		for _, user := range []string{"a", "z", "a09_-", "orders-cache", "a" + strings.Repeat("b", 62)} {
			cfg := base
			cfg.User = user
			client := newClient(t, cfg)
			if client.Options().Username != user {
				t.Fatalf("username = %q, want %q", client.Options().Username, user)
			}
		}
	})

	t.Run("system_roots", func(t *testing.T) {
		t.Chdir(t.TempDir())
		cfg := base
		cfg.Address = "valkey.test:16379"
		cfg.CAFile = "system"
		client := newClient(t, cfg)
		wantSystem, err := x509.SystemCertPool()
		if err != nil {
			t.Fatal(err)
		}
		if secure := client.Options().TLSConfig; secure == nil || !wantSystem.Equal(secure.RootCAs) || roots.Equal(secure.RootCAs) {
			t.Fatal("CAFile=system did not load host system roots")
		}
	})
}

type failedDial struct {
	calls atomic.Int32
}

func (d *failedDial) DialHook(goredis.DialHook) goredis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		d.calls.Add(1)
		return nil, io.EOF
	}
}

func (*failedDial) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return next
}

func (*failedDial) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

type driverLog struct{ called atomic.Bool }

func (l *driverLog) Printf(context.Context, string, ...any) { l.called.Store(true) }

func TestNewClientPreservesProcessLogger(t *testing.T) {
	cfg, _ := testConfig(t)
	existing := newClient(t, cfg)
	existing.AddHook(new(failedDial))
	logs := new(driverLog)
	goredis.SetLogger(logs)
	t.Cleanup(logging.Enable)
	newClient(t, cfg)
	if err := existing.Get(t.Context(), "key").Err(); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if !logs.called.Load() {
		t.Fatal("creating a client silenced the existing client's dial diagnostic")
	}
}

func TestNewClientUsesOneBoundedAttempt(t *testing.T) {
	cfg, _ := testConfig(t)
	large := newClient(t, cfg)
	cfg.MaxConns = 1
	small := newClient(t, cfg)
	for _, tc := range []struct {
		client       *goredis.Client
		limit, dials int
	}{
		{large, 4, 2},
		{small, 1, 1},
	} {
		opts := tc.client.Options()
		if opts.PoolSize != tc.limit || opts.MaxActiveConns != tc.limit || opts.MaxConcurrentDials != tc.dials {
			t.Errorf("limit %d yielded pool %d, active %d, concurrent dials %d",
				tc.limit, opts.PoolSize, opts.MaxActiveConns, opts.MaxConcurrentDials)
		}
		stats := tc.client.PoolStats()
		if stats.TotalConns != 0 || opts.MinIdleConns != 0 || stats.PipelineStats != nil {
			t.Error("expected lazy connections and no separate pipeline pool")
		}
	}

	opts := large.Options()
	if opts.Protocol != 3 || !opts.DisableIdentity || opts.MaintNotificationsConfig == nil ||
		opts.MaintNotificationsConfig.Mode != maintnotifications.ModeDisabled {
		t.Fatal("expected RESP3 without identity or maintenance commands")
	}
	if _, ok := opts.PushNotificationProcessor.(*push.VoidProcessor); !ok {
		t.Fatal("cache lookups must not wait for push notifications after the reply")
	}
	if !opts.ContextTimeoutEnabled || opts.PoolTimeout != 15*time.Millisecond || opts.DialTimeout != 100*time.Millisecond ||
		opts.ReadTimeout != 120*time.Millisecond || opts.WriteTimeout != 90*time.Millisecond {
		t.Fatal("expected context deadlines and bounded pool, dial, read and write operations")
	}
	if opts.MaxRetries != 0 || opts.DialerRetries != 1 {
		t.Fatalf("command retries %d, dial attempts %d", opts.MaxRetries, opts.DialerRetries)
	}
	dial := new(failedDial)
	large.AddHook(dial)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := large.Get(ctx, "missing").Err(); !errors.Is(err, io.EOF) || dial.calls.Load() != 1 {
		t.Fatalf("GET returned %v after %d dial attempts", err, dial.calls.Load())
	}

	cancel()
	if err := large.Get(ctx, "canceled").Err(); !errors.Is(err, context.Canceled) || dial.calls.Load() != 1 {
		t.Fatalf("canceled GET returned %v after %d total dial attempts", err, dial.calls.Load())
	}
}

func TestConfigRedaction(t *testing.T) {
	const canary = "redisConfigSecretCanary91"
	cfg := redis.Config{
		Address:      "127.0.0.1:16379",
		User:         "role_" + canary,
		PasswordFile: "/secret/" + canary + "/password",
		CAFile:       "/secret/" + canary + "/ca.pem",
		MaxConns:     4,
	}
	logs := oteltest.CaptureLogs(t)
	slog.Info("cache", slog.Any("config", cfg), slog.Any("config_ptr", &cfg))
	for _, out := range []string{cfg.String(), fmt.Sprintf("%+v", cfg), fmt.Sprintf("%#v", cfg), logs.String()} {
		if strings.Contains(out, canary) || strings.Contains(out, cfg.Address) || !strings.Contains(out, "[redacted]") {
			t.Fatalf("config formatting leaked sensitive fields: %q", out)
		}
	}
}

func TestTransportOverridesRejected(t *testing.T) {
	for _, field := range []string{"PoolTimeoutMillis", "DialTimeoutMillis", "ReadTimeoutMillis", "WriteTimeoutMillis"} {
		path := testFile(t, "cache.yaml", field+": 100\n")
		if _, err := service.Load[redis.Config](path); !errors.Is(err, configerr.ErrInvalid) {
			t.Errorf("%s: expected unknown configuration field, got %v", field, err)
		}
	}
}

func TestNewClientRejectsInvalidConfig(t *testing.T) {
	base, _ := testConfig(t)
	dir := t.TempDir()
	const canary = "redisConfigSecretCanary91"
	requireRefusal := func(t *testing.T, cfg redis.Config, field string, reason configerr.Reason) {
		t.Helper()
		client, err := redis.NewClient(cfg)
		if client != nil {
			_ = client.Close()
		}
		want := configerr.Detail{Component: "redis", Field: field, Reason: string(reason)}
		detail, ok := configerr.Details(err)
		if client != nil || !errors.Is(err, redis.ErrConfig) || !ok || detail != want {
			t.Fatalf("NewClient = (handle=%t, %v), want %v", client != nil, err, want)
		}
		if err.Error() != want.String() {
			t.Fatalf("error = %q, want redacted %q", err.Error(), want.String())
		}
		if strings.Contains(err.Error(), canary) {
			t.Fatalf("error disclosed sensitive input: %q", err.Error())
		}
	}
	for _, user := range []string{"", "2service", "-role", "_role", "`role", "{role", "Upper", "bad role", "a/b", "a:b", "a`b", "a{b", "a\u00e9", "a\xff", "a" + strings.Repeat("x", 63), canary} {
		cfg := base
		cfg.User = user
		requireRefusal(t, cfg, "User", configerr.Invalid)
	}
	for _, addr := range []string{"", "redis://127.0.0.1:6379", canary + "@host:6379"} {
		cfg := base
		cfg.Address = addr
		requireRefusal(t, cfg, "Address", configerr.Invalid)
	}
	for _, limit := range []int{-1, 0} {
		cfg := base
		cfg.MaxConns = limit
		requireRefusal(t, cfg, "MaxConns", configerr.OutOfRange)
	}
	if math.MaxInt > math.MaxInt32 {
		for _, limit := range []int{math.MaxInt32 + 1, math.MaxInt} {
			cfg := base
			cfg.MaxConns = limit
			requireRefusal(t, cfg, "MaxConns", configerr.OutOfRange)
		}
	}
	missing := filepath.Join(dir, "missing-"+canary)
	requireRedactedFileRefusal := func(t *testing.T, cfg redis.Config, field string, reason configerr.Reason, cause error) {
		t.Helper()
		client, err := redis.NewClient(cfg)
		if client != nil {
			_ = client.Close()
		}
		want := configerr.Detail{Component: "redis", Field: field, Reason: string(reason)}
		detail, ok := configerr.Details(err)
		if client != nil || !errors.Is(err, redis.ErrConfig) || !errors.Is(err, cause) || !ok || detail != want {
			t.Fatalf("NewClient = (handle=%t, %v), want %v wrapping %v", client != nil, err, want, cause)
		}
		if err.Error() != want.String() || fmt.Sprintf("%#v", err) != want.String() {
			t.Fatalf("file error leaked raw detail: Error=%q GoString=%#v want=%q", err.Error(), err, want.String())
		}
		if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), cause.Error()) {
			t.Fatalf("error disclosed sensitive or raw cause text: %q", err.Error())
		}
	}
	for _, tc := range []struct {
		path   string
		reason configerr.Reason
		cause  error
	}{
		{"", configerr.Invalid, tlsroots.ErrInvalid},
		{missing, configerr.Unreadable, regfile.ErrRead},
		{dir, configerr.NotRegular, regfile.ErrNotRegular},
		{testFile(t, "ca.pem", "invalid "+canary), configerr.Invalid, tlsroots.ErrInvalid},
	} {
		cfg := base
		cfg.CAFile = tc.path
		requireRedactedFileRefusal(t, cfg, "CAFile", tc.reason, tc.cause)
	}
	for _, tc := range []struct {
		path   string
		reason configerr.Reason
		cause  error
	}{
		{"", configerr.Unreadable, regfile.ErrRead},
		{missing, configerr.Unreadable, regfile.ErrRead},
		{dir, configerr.NotRegular, regfile.ErrNotRegular},
		{testFile(t, "empty-"+canary, ""), configerr.Invalid, secretfile.ErrInvalid},
		{testFile(t, "password", canary+"\nsecond"), configerr.Invalid, secretfile.ErrInvalid},
	} {
		cfg := base
		cfg.PasswordFile = tc.path
		requireRedactedFileRefusal(t, cfg, "PasswordFile", tc.reason, tc.cause)
	}
}
