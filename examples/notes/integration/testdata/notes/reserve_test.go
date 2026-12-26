//go:build integration

package notes

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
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
	note Note
	err  error
}

func showAsync(ctx context.Context, view *Preview, id int64) <-chan displayResult {
	done := make(chan displayResult, 1)
	go func() {
		note, err := view.Show(ctx, id, func() bool { return true })
		done <- displayResult{note, err}
	}()
	return done
}

func (e *previewEnv) holdDisplay(t *testing.T, ctx context.Context, view *Preview, id int64) (<-chan displayResult, func()) {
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

func expectRefusal(t *testing.T, ctx context.Context, pool *pgxpool.Pool, view *Preview, id int64) {
	t.Helper()
	before := pool.Stat()
	note, err := view.Show(ctx, id, func() bool { return true })
	after := pool.Stat()
	if !errors.Is(err, ErrUnavailable) || note != (Note{}) || after.AcquireCount() != before.AcquireCount() ||
		after.CanceledAcquireCount() != before.CanceledAcquireCount() {
		t.Fatalf("saturated display: err=%v, new acquisitions=%d, waits canceled=%d", err,
			after.AcquireCount()-before.AcquireCount(), after.CanceledAcquireCount()-before.CanceledAcquireCount())
	}
}

func (e *previewEnv) checkReserve(t *testing.T, ctx context.Context, cache *goredis.Client, id int64) {
	t.Helper()
	first, second := NewPreview(e.notes, cache), NewPreview(e.notes, cache)
	defer first.Wait()
	defer second.Wait()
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
		t.Fatal("expected two active leases and two SELECTs across views")
	}

	service := ServiceContext{Notes: e.notes}
	checking, resume := e.trace.holdSelect()
	defer resume()
	ready := make(chan bool, 1)
	go func() { ready <- service.Ready(ctx) }()
	select {
	case <-checking:
	case <-ready:
		t.Fatal("readiness did not use the third connection")
	case <-ctx.Done():
		t.Fatal("readiness did not reach SELECT")
	}
	edit := Edit{ID: id, Actor: 7, Expected: 1, Op: [16]byte{byte(id)}, Title: "after"}
	result, err := e.notes.Rename(ctx, edit)
	if err != nil || result != (EditResult{Revision: 2, Changed: true}) || e.reader.Stat().AcquiredConns() != 3 {
		t.Fatalf("write failed while readiness and two reads held leases: result=%+v err=%v", result, err)
	}
	resume()
	if !<-ready {
		t.Fatal("readiness failed during saturated display reads")
	}
	var committed bool
	if err := e.observer.QueryRow(ctx, `SELECT n.revision=2 AND n.title='after' AND e.expected=1 AND e.title=n.title
		FROM app.note n JOIN app.edit e ON e.space_id=n.space_id AND e.note_id=n.id
		WHERE n.space_id=1 AND n.id=$1 AND e.actor=7 AND e.op=$2`, id, edit.Op).Scan(&committed); err != nil || !committed {
		t.Fatal("missing committed change or receipt")
	}
	if note, err := e.notes.Get(ctx, id); err != nil || note != e.after {
		t.Fatal("direct read could not see committed change")
	}
	releaseRight()
	if res := <-right; res.err != nil || res.note != e.before {
		t.Fatal("second view did not return its snapshot")
	}
	if note, err := second.Show(ctx, id, func() bool { return true }); err != nil || note != e.after {
		t.Fatal("released capacity did not admit a fresh display")
	}
	releaseLeft()
	first.Wait()
	if e.reader.Stat().AcquiredConns() != 0 || e.reads(t, ctx)-before != 4 {
		t.Fatal("unexpected outstanding leases or extra reads")
	}
}
