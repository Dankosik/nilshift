//go:build integration

package legacy

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
)

func TestCloseClients(t *testing.T) {
	c, err := service.Load[Config]("/config/service.yaml")
	if err != nil {
		t.Fatal("missing service settings")
	}
	invalid := c
	cacheConfig := *c.Cache
	cacheConfig.User = "Invalid Role"
	invalid.Cache = &cacheConfig
	bad := ServiceContext{Config: invalid, allowed: func() bool { return true }}
	if err := bad.run(t.Context()); !errors.Is(err, redis.ErrConfig) || bad.Notes.DB != nil {
		t.Fatal("expected invalid cache configuration to fail before opening a pool")
	}
	t.Run("release", func(t *testing.T) { checkClose(t, c, false) })
	t.Run("timeout", func(t *testing.T) { checkClose(t, c, true) })
}

func checkClose(t *testing.T, c Config, timeout bool) {
	t.Helper()
	ready := make(chan struct{})
	signal := sync.OnceFunc(func() { close(ready) })
	s := ServiceContext{Config: c, allowed: func() bool { signal(); return true }}
	process, startClose := context.WithCancel(t.Context())
	closeDone := make(chan struct{})
	var closeErr error
	go func() {
		closeErr = s.run(process)
		close(closeDone)
	}()
	defer func() { startClose(); <-closeDone }()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		select {
		case <-closeDone:
			return struct{}{}, backoff.Permanent(errors.New("Notes failed to start"))
		default:
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+c.ListenOn+"/v1/notes/get", strings.NewReader("{}"))
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return struct{}{}, err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusBadRequest {
			return struct{}{}, backoff.Permanent(errors.New("missing request validation"))
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("request did not reach service")
	}
	pool, cache := s.Notes.DB, s.Cache.Raw()
	var sessions int
	if pool.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename='notes_app'").Scan(&sessions) != nil || sessions != 1 {
		t.Fatal("cache setup failure left an open application connection")
	}
	const key = "local:notes:display:closing"
	if err := cache.Get(ctx, key).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatal("expected an authenticated miss before close")
	}
	if err := cache.Del(ctx, display.DatabaseKey(1)).Err(); err != nil {
		t.Fatal("could not prepare a cold display")
	}
	gate := &delayedSet{previewTrace: &previewTrace{}, entered: make(chan struct{}), release: make(chan struct{})}
	cache.AddHook(gate)
	unblock := sync.OnceFunc(func() { close(gate.release) })
	defer unblock()
	request, leave := context.WithCancel(ctx)
	defer leave()
	reader := showAsync(request, s.Display, 1)
	select {
	case <-gate.entered:
	case <-reader:
		t.Fatal("reader returned before SET")
	case <-ctx.Done():
		t.Fatal("display did not start SET")
	}
	leave()
	if result := <-reader; !errors.Is(result.err, context.Canceled) {
		t.Fatal("reader did not detach from SET")
	}
	if timeout {
		startClose()
		select {
		case <-closeDone:
		case <-ctx.Done():
			t.Fatal("service exceeded the cleanup budget")
		}
		if !errors.Is(closeErr, proc.ErrDrain) || !errors.Is(closeErr, proc.ErrCleanupTimeout) {
			t.Fatalf("unexpected drain failure: %v", closeErr)
		}
		if pool.Ping(ctx) != nil || !errors.Is(cache.Get(ctx, key).Err(), goredis.Nil) {
			t.Fatal("timeout released clients under the outstanding SET")
		}
		return
	}
	lease, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal("expected an active lease")
	}
	releaseLease := sync.OnceFunc(lease.Release)
	defer releaseLease()
	next, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal("expected spare pool capacity")
	}
	next.Release()
	startClose()
	unblock()
	pending := errors.New("pool still admitting")
	_, err = backoff.Retry(ctx, func() (struct{}, error) {
		select {
		case <-closeDone:
			t.Fatalf("close returned while the database lease was active (success=%t)", closeErr == nil)
		default:
		}
		if next, acquireErr := pool.Acquire(ctx); acquireErr == nil {
			next.Release()
			return struct{}{}, pending
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil || ctx.Err() != nil {
		t.Fatal("database pool did not close admission")
	}
	if err := cache.Get(ctx, key).Err(); !errors.Is(err, goredis.ErrClosed) {
		t.Fatal("cache client still usable after pool admission closed")
	}
	var alive bool
	if lease.QueryRow(ctx, "SELECT current_user='notes_app'").Scan(&alive) != nil || !alive {
		t.Fatal("client shutdown interrupted an active lease")
	}
	select {
	case <-closeDone:
		t.Fatalf("close returned before release (success=%t)", closeErr == nil)
	default:
	}
	releaseLease()
	select {
	case <-closeDone:
		if closeErr != nil || pool.Stat().TotalConns() != 0 {
			t.Fatal("service failed to release clients")
		}
	case <-ctx.Done():
		t.Fatal("close did not finish after release")
	}
	next, err = pool.Acquire(ctx)
	if err == nil {
		next.Release()
		t.Fatal("closed pool accepted another user")
	}
	if ctx.Err() != nil {
		t.Fatal("pool rejection depended on expiration")
	}
}
