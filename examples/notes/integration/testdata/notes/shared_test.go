//go:build integration

package notes

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

type subscriptionContext struct {
	context.Context
	afterGet <-chan struct{}
	joined   chan struct{}
	ready    atomic.Bool
	once     sync.Once
}

func (c *subscriptionContext) Err() error {
	select {
	case <-c.afterGet:
		c.ready.Store(true)
	default:
	}
	return c.Context.Err()
}

func (c *subscriptionContext) Done() <-chan struct{} {
	if c.afterGet == nil || c.ready.Load() {
		c.once.Do(func() { close(c.joined) })
	}
	return c.Context.Done()
}

type mixedGetTrace struct {
	*previewTrace
	afterGet chan struct{}
	gets     atomic.Int32
}

func (p *mixedGetTrace) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		err := next(ctx, cmd)
		switch {
		case cmd.Name() != "get":
			p.appendEvent(cmd.Name())
		case errors.Is(err, goredis.Nil):
			p.appendEvent("miss")
		case err != nil && strings.HasPrefix(err.Error(), "WRONGTYPE"):
			p.appendEvent("wrong_type")
		default:
			p.appendEvent("unexpected_get")
		}
		if cmd.Name() == "get" && p.gets.Add(1) == 2 {
			close(p.afterGet)
		}
		return err
	}
}

func (e *previewEnv) mixedGets(t *testing.T, ctx context.Context) {
	const key = "local:notes:display:v2:1:public:ru:140"
	for _, leaderMiss := range []bool{true, false} {
		cache := newDisplayCache(t)
		afterGet := make(chan struct{})
		view := NewPreview(e.notes, cache)
		seed := func(client *goredis.Client, miss bool) error {
			if err := client.Del(ctx, key).Err(); err != nil || miss {
				return err
			}
			return e.admin.Do(ctx, "LPUSH", key, "wrong-type").Err()
		}
		if seed(cache, leaderMiss) != nil {
			t.Fatal("cannot prepare initiating GET")
		}
		cache.AddHook(&mixedGetTrace{previewTrace: e.trace, afterGet: afterGet})
		e.trace.reset()
		selected, release := make(chan struct{}), make(chan struct{})
		e.trace.setAfterSelect(func() {
			close(selected)
			<-release
		})
		var readers sync.WaitGroup
		unblock := sync.OnceFunc(func() { close(release) })
		defer func() {
			unblock()
			readers.Wait()
		}()
		show := func(ctx context.Context) {
			got, err := view.Show(ctx, 140, func() bool { return true })
			if err != nil || got != e.before {
				t.Error("shared display failed")
			}
		}
		readers.Go(func() { show(ctx) })
		select {
		case <-selected:
		case <-ctx.Done():
			t.Fatal("initiator did not reach SELECT")
		}
		if seed(e.admin, !leaderMiss) != nil {
			t.Fatal("cannot prepare subscriber GET")
		}
		follower := &subscriptionContext{Context: ctx, afterGet: afterGet, joined: make(chan struct{})}
		readers.Go(func() { show(follower) })
		select {
		case <-follower.joined:
		case <-ctx.Done():
			t.Fatal("reader did not subscribe after GET")
		}
		unblock()
		readers.Wait()
		want := "wrong_type source miss"
		if leaderMiss {
			want = "miss source wrong_type set"
		}
		if got := strings.Join(e.trace.takeEvents(), " "); got != want {
			t.Fatalf("shared reads: got %q, want %q", got, want)
		}
		err := e.witness.Get(ctx, key).Err()
		if leaderMiss && err != nil || !leaderMiss && !errors.Is(err, goredis.Nil) {
			t.Fatal("cache contents disagree with initiating GET")
		}
	}
}
