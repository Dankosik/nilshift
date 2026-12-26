//go:build integration

package legacy

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/examples/notes/internal/notes"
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

func (e *previewEnv) twoReaders(t *testing.T, ctx context.Context, view *display.Preview, cache *goredis.Client, id int64, revoke bool, afterCancel func()) displayResult {
	t.Helper()
	before := e.reads(t, ctx)
	leader, cancel := context.WithCancel(ctx)
	defer cancel()
	defer view.Wait()
	follower := &subscriptionContext{Context: ctx, joined: make(chan struct{})}
	hook := &failedGetHook{previewTrace: e.trace, failed: make(chan struct{})}
	if cache != nil {
		cache.AddHook(hook)
		follower.afterGet = hook.failed
	}
	first, release := e.holdDisplay(t, leader, view, id)
	var readers sync.WaitGroup
	defer func() {
		release()
		readers.Wait()
	}()
	hook.armed.Store(true)
	var revoked atomic.Bool
	second := make(chan displayResult, 1)
	readers.Go(func() {
		note, err := view.Show(follower, id, func() bool { return !revoked.Load() })
		second <- displayResult{note, err}
	})
	select {
	case <-follower.joined:
	case <-second:
		t.Fatal("second reader returned before subscribing to the held snapshot")
	case <-ctx.Done():
		t.Fatal("second reader did not subscribe")
	}
	cancel()
	select {
	case left := <-first:
		if !errors.Is(left.err, context.Canceled) || left.note != (display.Note{}) {
			t.Fatal("first reader did not leave without a value")
		}
	case <-ctx.Done():
		t.Fatal("first reader still waiting for the snapshot")
	}
	if afterCancel != nil {
		afterCancel()
	}
	revoked.Store(revoke)
	release()
	result := <-second
	if e.reads(t, ctx)-before != 1 || e.reader.Stat().AcquiredConns() != 0 {
		t.Fatal("expected one shared SELECT and no outstanding reader lease")
	}
	return result
}

func (e *previewEnv) readers(t *testing.T, ctx context.Context) {
	offline := unavailableCache(t)
	offline.AddHook(e.trace)
	for _, tc := range []struct {
		name            string
		id              byte
		cache           *goredis.Client
		revoke, missing bool
		events          string
	}{
		{"no_cache", 151, nil, false, false, "source"},
		{"offline", 152, offline, false, false, "get source get del"},
		{"revoked", 153, e.cache, true, false, "get source get del set"},
		{"revoked_offline", 154, offline, true, false, "get source get del"},
		{"missing", 155, e.cache, true, true, "get source get"},
		{"missing_offline", 156, offline, true, true, "get source get"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := int64(tc.id)
			e.trace.reset()
			view := e.notes.Preview(tc.cache, nil)
			var update func()
			if !tc.missing {
				if _, err := e.observer.Exec(ctx, "INSERT INTO app.note(space_id,id,title,revision) VALUES(1,$1,'before',7)", id); err != nil {
					t.Fatal("cannot seed prior revision")
				}
				update = func() {
					editor := e.writer
					editor.Invalidate = view.Invalidate
					got, err := editor.Rename(ctx, alice, notes.Edit{ID: id, Expected: 7, Op: [16]byte{tc.id}, Title: "after"})
					if err != nil || got != (notes.EditResult{Revision: 8, Changed: true}) {
						t.Fatal("concurrent change did not commit")
					}
				}
			}
			got := e.twoReaders(t, ctx, view, tc.cache, id, tc.revoke, update)
			if observed := strings.Join(e.trace.takeEvents(), " "); observed != tc.events {
				t.Fatalf("shared reads: got %q, want %q", observed, tc.events)
			}
			prior := display.Note{Title: "before", Revision: 7}
			if !tc.revoke {
				if got.err != nil || got.note != prior {
					t.Fatal("failed cache reads lost the shared snapshot")
				}
				return
			}
			if !errors.Is(got.err, display.ErrPermission) || errors.Is(got.err, notes.ErrNotFound) || got.note != (display.Note{}) {
				t.Fatal("revocation exposed the value or source outcome")
			}
			switch {
			case tc.missing:
				e.trace.show(t, ctx, view, id, display.Note{}, notes.ErrNotFound, "get source")
			case tc.cache == e.cache:
				e.trace.show(t, ctx, view, id, prior, nil, "get")
			default:
				e.trace.show(t, ctx, view, id, display.Note{Title: "after", Revision: 8}, nil, "get source")
			}
		})
	}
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
		view := e.notes.Preview(cache, nil)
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
