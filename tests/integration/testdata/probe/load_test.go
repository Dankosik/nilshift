//go:build integration

package probe_test

import (
	"context"
	"sync"
	"testing"
)

func TestOffline(t *testing.T) {
	ctx := t.Context()
	observer := session(t, "postgres")
	blocker := session(t, "postgres")
	var warmWG sync.WaitGroup
	warm := make(chan reply, 8)
	for range 4 {
		for _, endpoint := range []string{api, replica} {
			warmWG.Go(func() { warm <- request(ctx, endpoint, "/v1/notes/get", item(5)) })
		}
	}
	warmWG.Wait()
	close(warm)
	for r := range warm {
		r.expect(t, 200, representation(5))
	}
	before := reads(t, observer)
	execSQL(t, blocker, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	var heldWG sync.WaitGroup
	heldCtx, stopHeld := context.WithCancel(ctx)
	defer func() {
		stopHeld()
		execCleanupSQL(t, blocker, "ROLLBACK")
		heldWG.Wait()
	}()
	done := make(chan reply, 4)
	for _, endpoint := range []string{api, replica, api, replica} {
		heldWG.Go(func() { done <- request(heldCtx, endpoint, display, item(5)) })
	}
	held(t, observer, "notes_app", 2)
	for _, endpoint := range []string{api, replica} {
		get(ctx, endpoint, "/livez").expect(t, 200, "")
	}
	assertSQL(t, observer, `SELECT count(*)=2 FROM pg_stat_activity WHERE usename='notes_app' AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0`)
	execSQL(t, blocker, "ROLLBACK")
	heldWG.Wait()
	close(done)
	for r := range done {
		r.expect(t, 200, representation(5))
	}
	if reads(t, observer) != before+2 {
		t.Fatalf("expected two coalesced reads across replicas, got %d", reads(t, observer)-before)
	}
	for _, endpoint := range []string{api, replica} {
		get(ctx, endpoint, "/readyz").expect(t, 200, "")
		request(ctx, endpoint, "/v1/notes/get", item(5)).expect(t, 200, representation(5))
	}
	for step, many := range []bool{false, true} {
		note := 90 + step
		const total = 16
		type sample struct {
			r  reply
			id int
		}
		results := make(chan sample, total+2)
		var loadWG sync.WaitGroup
		loadCtx, stopLoad := context.WithCancel(ctx)
		before = reads(t, observer)
		for i := range total {
			loadWG.Go(func() {
				address := []string{api, replica}[i%2]
				id := 5
				if many {
					id = 5 + i%total
				}
				results <- sample{r: request(loadCtx, address, display, item(id)), id: id}
			})
		}
		loadWG.Go(func() {
			results <- sample{r: request(loadCtx, api, rename, change(note, 1, note, "committed")), id: -1}
		})
		loadWG.Go(func() { results <- sample{r: get(loadCtx, replica, "/readyz"), id: -2} })
		loadWG.Wait()
		stopLoad()
		close(results)
		ok := 0
		for got := range results {
			switch got.id {
			case -1:
				got.r.expect(t, 200, `{"revision":2}`)
			case -2:
				got.r.expect(t, 200, "")
			default:
				switch got.r.status {
				case 200:
					got.r.expect(t, 200, representation(got.id))
					ok++
				case 503:
					got.r.expect(t, 503, "unavailable")
				default:
					t.Fatalf("offline response %d", got.r.status)
				}
			}
		}
		calls := reads(t, observer) - before
		if ok == 0 || calls == 0 || calls > ok {
			t.Fatalf("unbounded or unavailable fallback: many=%t ok=%d sql=%d", many, ok, calls)
		}
		request(ctx, api, "/v1/notes/get", item(note)).expect(t, 200, `{"title":"committed","revision":2}`)
		assertSQL(t, observer, "SELECT count(*)=1 AND bool_and(expected=1 AND title='committed') FROM app.edit WHERE space_id=1 AND note_id=$1 AND actor=7", note)
	}
}
