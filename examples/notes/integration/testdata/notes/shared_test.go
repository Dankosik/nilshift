//go:build integration

package legacy

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/examples/notes/internal/notes"
)

type subscriptionContext struct {
	context.Context
	joined  chan struct{}
	revoked atomic.Bool
	once    sync.Once
}

func (c *subscriptionContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	return c.Context.Done()
}

func (e *previewEnv) twoReaders(t *testing.T, ctx context.Context, view *display.View, id int64, revoke bool, afterCancel func()) displayResult {
	t.Helper()
	before := e.reads(t, ctx)
	leader, cancel := context.WithCancel(ctx)
	defer cancel()

	follower := &subscriptionContext{Context: ctx, joined: make(chan struct{})}
	first, release := e.holdDisplay(t, leader, view, id)
	var readers sync.WaitGroup
	defer func() {
		release()
		readers.Wait()
	}()
	second := make(chan displayResult, 1)
	readers.Go(func() {
		note, err := view.Get(follower, id)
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
	follower.revoked.Store(revoke)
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
		cache           *observedCache
		revoke, missing bool
		events          string
	}{
		{"no_cache", 151, nil, false, false, "source"},
		{"offline", 152, offline, false, false, "get source del"},
		{"revoked", 153, e.cache, true, false, "get source del set"},
		{"revoked_offline", 154, offline, true, false, "get source del"},
		{"missing", 155, e.cache, true, true, "get source"},
		{"missing_offline", 156, offline, true, true, "get source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := int64(tc.id)
			e.trace.reset()
			view := testView(t, e.notes, tc.cache)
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
			got := e.twoReaders(t, ctx, view, id, tc.revoke, update)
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
