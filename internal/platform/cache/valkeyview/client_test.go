package valkeyview_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/cache/valkeyview"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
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
	var client *valkeyview.Client
	r, err := proc.Assemble(func(life *proc.Scope) error {
		if disabled, err := valkeyview.Attach(life, nil); disabled != nil || err != nil {
			t.Fatalf("disabled cache: %v, %v", disabled, err)
		}
		timeouts := valkeyview.Timeouts{Get: time.Second, Write: time.Second}
		if _, err := valkeyview.Attach(life, &redis.Config{}); !errors.Is(err, redis.ErrConfig) {
			t.Fatalf("invalid client %v", err)
		}
		for _, tc := range []struct {
			timeouts valkeyview.Timeouts
			field    string
		}{
			{valkeyview.Timeouts{}, "Get"},
			{valkeyview.Timeouts{Get: time.Second, Write: -1}, "Write"},
		} {
			_, err := valkeyview.AttachWithTimeouts(life, c, tc.timeouts)
			want := configerr.Detail{Component: "valkeyview", Field: tc.field, Reason: "out_of_range"}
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
	want := configerr.Detail{Component: "valkeyview", Field: "TTL", Reason: "invalid"}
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
}
