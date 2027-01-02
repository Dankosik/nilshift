package valkeyview_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/cache/valkeyview"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func config(t *testing.T) *redis.Config {
	t.Helper()
	file := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(file, []byte("test-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &redis.Config{Address: "127.0.0.1:1", CAFile: "system", PasswordFile: file, User: "test", MaxConns: 1}
}

func TestAttach(t *testing.T) {
	c := config(t)

	t.Run("disabled_when_config_nil", func(t *testing.T) {
		if disabled, err := valkeyview.Attach(nil, nil); disabled != nil || err != nil {
			t.Fatalf("nil scope disabled cache = (%v, %v), want (nil, nil)", disabled, err)
		}
		r, err := proc.Assemble(func(life *proc.Scope) error {
			if disabled, err := valkeyview.Attach(life, nil); disabled != nil || err != nil {
				t.Fatalf("disabled cache = (%v, %v), want (nil, nil)", disabled, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("invalid_scope", func(t *testing.T) {
		if client, err := valkeyview.Attach(nil, &redis.Config{}); client != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("nil scope with invalid config = (%v, %v), want proc.ErrRegistration", client, err)
		}
		if client, err := valkeyview.Attach(nil, c); client != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("nil scope = (%v, %v), want proc.ErrRegistration", client, err)
		}
		if client, err := valkeyview.Attach(new(proc.Scope), c); client != nil || !errors.Is(err, proc.ErrRegistration) {
			t.Fatalf("unowned scope = (%v, %v), want proc.ErrRegistration", client, err)
		}
	})

	t.Run("validation_and_lifecycle", func(t *testing.T) {
		var client *valkeyview.Client
		r, err := proc.Assemble(func(life *proc.Scope) error {
			timeouts := valkeyview.Timeouts{Get: time.Second, Write: time.Second}
			if _, err := valkeyview.Attach(life, &redis.Config{}); !errors.Is(err, redis.ErrConfig) {
				t.Fatalf("invalid client %v", err)
			}
			for _, tc := range []struct {
				timeouts valkeyview.Timeouts
				field    string
			}{
				{valkeyview.Timeouts{}, "Get"},
				{valkeyview.Timeouts{Get: -1, Write: time.Second}, "Get"},
				{valkeyview.Timeouts{Get: time.Second, Write: 0}, "Write"},
				{valkeyview.Timeouts{Get: time.Second, Write: -1}, "Write"},
			} {
				_, err := valkeyview.AttachWithTimeouts(life, c, tc.timeouts)
				want := configerr.Detail{Component: "valkeyview", Field: tc.field, Reason: string(configerr.OutOfRange)}
				if detail, ok := configerr.Details(err); !ok || detail != want || !errors.Is(err, sharedread.ErrConfig) {
					t.Errorf("invalid %s timeout: %v", tc.field, err)
				}
			}
			var err error
			client, err = valkeyview.AttachWithTimeouts(life, c, timeouts)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		missing := valkeyview.JSON[int](new(valkeyview.Client), 0).Check(time.Second)
		if _, diagnosed := configerr.Details(missing); diagnosed || !errors.Is(missing, sharedread.ErrConfig) {
			t.Errorf("missing client: %v", missing)
		}
		want := configerr.Detail{Component: "valkeyview", Field: "TTL", Reason: string(configerr.Invalid)}
		for _, ttl := range []time.Duration{0, time.Millisecond + time.Nanosecond} {
			err := valkeyview.JSON[int](client, ttl).Check(2 * time.Second)
			if detail, ok := configerr.Details(err); !ok || detail != want || !errors.Is(err, sharedread.ErrConfig) {
				t.Errorf("invalid TTL %s: %v", ttl, err)
			}
		}
		if err := valkeyview.JSON[int](client, time.Millisecond).Check(2 * time.Second); err != nil {
			t.Errorf("minimum TTL: %v", err)
		}
		if err := r.CheckAccess(t.Context()); err != nil {
			t.Fatalf("offline cache affected readiness: %v", err)
		}
		if err := r.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := client.Raw().Ping(ctx).Err(); !errors.Is(err, goredis.ErrClosed) {
			t.Fatalf("after close: %v", err)
		}
	})
}

func TestZeroClientAndRedaction(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	zero := new(valkeyview.Client)
	copies := valkeyview.JSON[int](zero, time.Second)
	if got, lookup := copies.Get(t.Context(), "k", func(int) error { return nil }); got != 0 || lookup != sharedread.Bypass {
		t.Fatalf("zero client Get = (%d, %v), want (0, Bypass)", got, lookup)
	}
	copies.Set(t.Context(), "k", 42)
	if logs.String() != "" {
		t.Fatalf("zero client emitted unexpected log: %s", logs.String())
	}

	var client *valkeyview.Client
	r, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		client, err = valkeyview.Attach(life, config(t))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	for _, c := range []*valkeyview.Client{nil, zero, client} {
		logs.Reset()
		slog.Info("cache", slog.Any("client", c))
		for _, out := range []string{c.String(), fmt.Sprintf("%+v", c), fmt.Sprintf("%#v", c), logs.String()} {
			if strings.Contains(out, "test-secret") || strings.Contains(out, "127.0.0.1") || !strings.Contains(out, "[redacted]") {
				t.Fatalf("client formatting leaked internal state: %q", out)
			}
		}
	}
}
