//go:build integration

package legacy

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/examples/notes/internal/display"
	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/sharedread"
)

func (p *previewTrace) holdSelect() (<-chan struct{}, func()) {
	entered, release := make(chan struct{}), make(chan struct{})
	p.setAfterSelect(func() {
		close(entered)
		<-release
	})
	return entered, sync.OnceFunc(func() { close(release) })
}

type displayResult struct {
	note display.Note
	err  error
}

func showAsync(ctx context.Context, view *display.View, id int64) <-chan displayResult {
	done := make(chan displayResult, 1)
	go func() {
		note, err := view.Get(ctx, id)
		done <- displayResult{note, err}
	}()
	return done
}

func (e *previewEnv) holdDisplay(t *testing.T, ctx context.Context, view *display.View, id int64) (<-chan displayResult, func()) {
	t.Helper()
	entered, release := e.trace.holdSelect()
	done := showAsync(ctx, view, id)
	select {
	case <-entered:
	case res := <-done:
		release()
		t.Fatalf("display returned before SELECT: %v", res.err)
	case <-ctx.Done():
		release()
		t.Fatal("display did not reach SELECT")
	}
	return done, release
}

func (e *previewEnv) reads(t *testing.T, ctx context.Context) int {
	t.Helper()
	var count int
	if err := e.observer.QueryRow(ctx, `SELECT coalesce(sum(calls),0)::bigint FROM public.pg_stat_statements
		WHERE userid='notes_app'::regrole AND query ILIKE 'SELECT title, revision%FROM app.note%'`).Scan(&count); err != nil {
		t.Fatal("read accounting unavailable")
	}
	return count
}

func expectRefusal(t *testing.T, ctx context.Context, pool *pgxpool.Pool, view *display.View, id int64) {
	t.Helper()
	before := pool.Stat()
	note, err := view.Get(ctx, id)
	after := pool.Stat()
	if !errors.Is(err, sharedread.ErrUnavailable) || note != (display.Note{}) || after.AcquireCount() != before.AcquireCount() ||
		after.CanceledAcquireCount() != before.CanceledAcquireCount() {
		t.Fatalf("saturated display: err=%v, new acquisitions=%d, waits canceled=%d", err,
			after.AcquireCount()-before.AcquireCount(), after.CanceledAcquireCount()-before.CanceledAcquireCount())
	}
}

type failedGetHook struct {
	*previewTrace
	armed  atomic.Bool
	failed chan struct{}
}

func (h *failedGetHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "get" && err != nil && h.armed.Swap(false) {
			close(h.failed)
		}
		return err
	}
}

func (e *previewEnv) checkReserve(t *testing.T, ctx context.Context, cache *observedCache, id int64) {
	t.Helper()
	hook := &failedGetHook{previewTrace: e.trace, failed: make(chan struct{})}
	if cache != nil {
		cache.AddHook(hook)
	}
	first, second := testView(t, e.notes, cache), testView(t, e.notes, cache)
	e.notes.Invalidate = first.Invalidate
	defer func() { e.notes.Invalidate = nil }()

	before := e.reads(t, ctx)
	leader, cancel := context.WithCancel(ctx)
	defer cancel()
	left, releaseLeft := e.holdDisplay(t, leader, first, id)
	defer releaseLeft()
	right, releaseRight := e.holdDisplay(t, ctx, second, 143)
	defer releaseRight()
	cancel()
	if !errors.Is((<-left).err, context.Canceled) {
		t.Fatal("first reader did not leave its shared load")
	}
	expectRefusal(t, ctx, e.reader, first, 142)
	if e.reader.Stat().AcquiredConns() != 2 || e.reads(t, ctx)-before != 2 {
		t.Fatal("expected two active leases and two SELECT statements across views")
	}

	follower := &subscriptionContext{Context: ctx, joined: make(chan struct{})}
	if cache != nil {
		hook.armed.Store(true)
		follower.afterGet = hook.failed
	}
	waiting := showAsync(follower, first, id)
	select {
	case <-follower.joined:
	case <-waiting:
		t.Fatal("subscriber left before the held read completed")
	case <-ctx.Done():
		t.Fatal("subscriber did not join the held read")
	}
	e.editWhileChecking(t, ctx, id)
	releaseRight()
	if res := <-right; res.err != nil || res.note != e.before {
		t.Fatal("second view did not return its snapshot")
	}
	if note, err := second.Get(ctx, id); err != nil || note != e.after {
		t.Fatal("released capacity did not admit a fresh display")
	}
	releaseLeft()
	if res := <-waiting; res.err != nil || res.note != e.before {
		t.Fatal("subscriber did not receive the original snapshot")
	}

	if e.reader.Stat().AcquiredConns() != 0 || e.reads(t, ctx)-before != 4 {
		t.Fatal("unexpected outstanding leases or extra reads")
	}
}

func (e *previewEnv) editWhileChecking(t *testing.T, ctx context.Context, id int64) {
	t.Helper()
	service := ServiceContext{Notes: e.notes}
	acquired := e.reader.Stat().AcquireCount()
	var ready bool
	var leases int32
	e.trace.afterUpdate = func() {
		e.trace.setAfterSelect(func() { leases = e.reader.Stat().AcquiredConns() })
		ready = service.Ready(ctx)
	}
	defer func() { e.trace.afterUpdate = nil }()
	edit := notes.Edit{ID: id, Expected: 1, Op: [16]byte{byte(id)}, Title: "after"}
	result, err := e.notes.Rename(ctx, alice, edit)
	if err != nil || result != (notes.EditResult{Revision: 2, Changed: true}) {
		t.Fatalf("write failed while two reads held leases: result=%+v err=%v", result, err)
	}
	if !ready || leases != 4 || e.reader.Stat().AcquireCount() != acquired+2 {
		t.Fatalf("expected readiness, one writer and two display reads sharing the pool: ready=%v leases=%d", ready, leases)
	}
	var committed bool
	if err := e.observer.QueryRow(ctx, `SELECT n.revision=2 AND n.title='after' AND e.expected=1 AND e.title=n.title
		FROM app.note n JOIN app.edit e ON e.space_id=n.space_id AND e.note_id=n.id
		WHERE n.space_id=1 AND n.id=$1 AND e.actor=7 AND e.op=$2`, id, edit.Op).Scan(&committed); err != nil || !committed {
		t.Fatal("missing committed change or receipt")
	}
	if note, err := e.notes.readDisplay(ctx, id); err != nil || note != e.after {
		t.Fatal("direct read could not see committed change")
	}
}

func (e *previewEnv) recoverCache(t *testing.T, ctx context.Context) {
	const warm = "local:notes:display:v2:1:public:ru:146"
	const corrupt = "local:notes:display:v2:1:public:ru:147"
	if e.witness.Set(ctx, warm, `{"id":146,"revision":9,"title":"cached"}`, time.Minute).Err() != nil ||
		e.witness.Set(ctx, corrupt, "corrupt", time.Minute).Err() != nil {
		t.Fatal("could not seed recovery keys")
	}
	view := testView(t, e.notes, e.cache)

	before := e.reads(t, ctx)
	hold := e.cache.Conn()
	recoverClient := sync.OnceFunc(func() { _ = hold.Close() })
	defer recoverClient()
	if hold.Get(ctx, warm).Err() != nil {
		t.Fatal("could not borrow the cache connection")
	}
	timeouts := e.cache.PoolStats().Timeouts
	left, releaseLeft := e.holdDisplay(t, ctx, view, 148)
	defer releaseLeft()
	right, releaseRight := e.holdDisplay(t, ctx, view, 149)
	defer releaseRight()
	expectRefusal(t, ctx, e.reader, view, 146)
	if e.cache.PoolStats().Timeouts != timeouts+3 {
		t.Fatal("expected three GET timeouts")
	}
	recoverClient()
	expectRefusal(t, ctx, e.reader, view, 147)
	expectRefusal(t, ctx, e.reader, view, 150)
	if note, err := view.Get(ctx, 146); err != nil || note != (display.Note{Title: "cached", Revision: 9}) ||
		e.reads(t, ctx)-before != 2 {
		t.Fatal("recovered cache did not serve a hit independently of saturated reads")
	}
	releaseLeft()
	releaseRight()
	for _, read := range []<-chan displayResult{left, right} {
		if res := <-read; res.err != nil || res.note != e.before {
			t.Fatal("cache timeout changed the source response")
		}
	}
	e.trace.reset()
	e.trace.show(t, ctx, view, 147, e.before, nil, "get source set")
	e.trace.show(t, ctx, view, 147, e.before, nil, "get")
}

type delayedSet struct {
	*previewTrace
	entered chan struct{}
	release chan struct{}
}

func (d *delayedSet) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if cmd.Name() == "set" {
			close(d.entered)
			<-d.release
		}
		return next(ctx, cmd)
	}
}

func (e *previewEnv) singleRelease(t *testing.T, ctx context.Context, editor store) {
	view := testView(t, editor, nil)

	held, release := e.holdDisplay(t, ctx, view, 143)
	defer release()
	pool := editor.DB
	expectRefusal(t, ctx, pool, view, 142)
	release()
	if res := <-held; res.err != nil || res.note != e.before {
		t.Fatal("single-connection display did not complete")
	}
	e.trace.setAfterSelect(func() { panic("test read failure") })
	if note, err := view.Get(ctx, 143); err == nil || note != (display.Note{}) || pool.Stat().AcquiredConns() != 0 {
		t.Fatal("read panic leaked a lease or returned data")
	}

	cache := newDisplayCache(t)
	gate := &delayedSet{previewTrace: e.trace, entered: make(chan struct{}), release: make(chan struct{})}
	cache.AddHook(gate)
	cached := testView(t, editor, cache)

	unblock := sync.OnceFunc(func() { close(gate.release) })
	defer unblock()
	setting := showAsync(ctx, cached, 143)
	select {
	case <-gate.entered:
	case <-setting:
		t.Fatal("fresh display did not reach SET after panic")
	case <-ctx.Done():
		t.Fatal("display stopped before SET")
	}
	if pool.Stat().AcquiredConns() != 0 {
		t.Fatal("SET retained a database lease")
	}
	if note, err := view.Get(ctx, 142); err != nil || note != e.before {
		t.Fatal("SET retained the source slot")
	}
	editor.Invalidate = cached.Invalidate
	edit := notes.Edit{ID: 143, Expected: 1, Op: [16]byte{143}, Title: "confirmed"}
	if result, err := editor.Rename(ctx, alice, edit); err != nil || result != (notes.EditResult{Changed: true, Revision: 2}) {
		t.Fatalf("write during SET: %+v, %v", result, err)
	}
	if current, err := editor.readDisplay(ctx, 143); err != nil || current != (display.Note{Title: "confirmed", Revision: 2}) {
		t.Fatal("confirmation did not bypass the delayed fill")
	}
	unblock()
	if res := <-setting; res.err != nil || res.note != e.before {
		t.Fatal("delayed SET changed the display")
	}
}
