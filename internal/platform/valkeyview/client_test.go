package valkeyview_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/sharedread"
	"example.com/backend/internal/platform/valkeyview"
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
		if _, err := valkeyview.Attach(life, nil, time.Second, time.Second); err != nil {
			t.Fatal(err)
		}
		if _, err := valkeyview.Attach(life, &redis.Config{}, time.Second, time.Second); !errors.Is(err, redis.ErrConfig) {
			t.Fatalf("invalid client %v", err)
		}
		for _, durations := range [][2]time.Duration{{0, time.Second}, {time.Second, -1}} {
			if _, err := valkeyview.Attach(life, c, durations[0], durations[1]); err == nil {
				t.Error("bad command timeout accepted")
			}
		}
		var err error
		client, err = valkeyview.Attach(life, c, time.Second, time.Second)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := valkeyview.JSON[int, int](client, 0).Check(); !errors.Is(err, sharedread.ErrConfig) {
		t.Fatalf("ttl: %v", err)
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
