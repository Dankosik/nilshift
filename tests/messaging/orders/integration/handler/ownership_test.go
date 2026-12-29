//go:build integration

package handler_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/messaging/orders/integration/buyer"
	"example.com/backend/tests/messaging/orders/internal/repository"
)

func testOrdersConnectionOwnership(t *testing.T, cluster *pgtest.Cluster, _ *pgx.Conn, catalog *controlledCatalog, target string) {
	singleCfg := cluster.Config("orders_app")
	singleCfg.MaxConns = 1
	service, replica := mountWithConfig(t, singleCfg, target, buyer.Access(""))

	t.Run("releases_connection_before_catalog", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		k1 := `"` + uuid.New().String() + `"`
		first := post(ctx, replica, body, k1)
		if first.Code != http.StatusCreated {
			t.Fatalf("seed draft returned %d %s", first.Code, first.Body.String())
		}
		var seedDraft repository.Response
		check(t, json.Unmarshal(first.Body.Bytes(), &seedDraft))

		entered := make(chan struct{})
		hold, release := context.WithCancel(ctx)
		reqCtx, cancelReq := context.WithCancel(ctx)
		var wg sync.WaitGroup
		defer func() {
			cancelReq()
			release()
			wg.Wait()
			select {
			case <-catalog.next:
			default:
			}
		}()
		catalog.next <- func(rpcCtx context.Context) error {
			close(entered)
			select {
			case <-hold.Done():
				return nil
			case <-rpcCtx.Done():
				return rpcCtx.Err()
			}
		}

		k2 := `"` + uuid.New().String() + `"`
		resCh := make(chan *httptest.ResponseRecorder, 1)
		wg.Go(func() { resCh <- post(reqCtx, replica, body, k2) })
		select {
		case <-entered:
		case early := <-resCh:
			t.Fatalf("Create finished before the Catalog hook ran: %d %s", early.Code, early.Body.String())
		case <-ctx.Done():
			t.Fatalf("waiting for Catalog: %v", ctx.Err())
		}

		if got := service.Drafts.Store.Pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("Create held %d pool connections during Catalog RPC", got)
		}
		concurrentCancel := cancelDraft(ctx, replica, seedDraft.DraftID, 1, `"`+uuid.New().String()+`"`)
		if concurrentCancel.Code != http.StatusOK {
			t.Fatalf("concurrent cancel during Catalog RPC returned %d %s", concurrentCancel.Code, concurrentCancel.Body.String())
		}
		release()
		second := <-resCh
		if second.Code != http.StatusCreated {
			t.Fatalf("Create after RPC returned %d %s", second.Code, second.Body.String())
		}
	})

	t.Run("busy_pool_returns_503_with_acquire_diagnostic", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		seed := post(ctx, replica, body, `"`+uuid.New().String()+`"`)
		if seed.Code != http.StatusCreated {
			t.Fatalf("seed draft returned %d %s", seed.Code, seed.Body.String())
		}
		var draft repository.Response
		check(t, json.Unmarshal(seed.Body.Bytes(), &draft))

		logs := captureLogs(t)
		before := logs.String()
		held, err := service.Drafts.Store.Pool.Acquire(ctx)
		check(t, err)
		releaseHeld := sync.OnceFunc(held.Release)
		defer releaseHeld()
		start := time.Now()
		busyCreate := post(ctx, replica, body, `"`+uuid.New().String()+`"`)
		elapsed := time.Since(start)
		if busyCreate.Code != http.StatusServiceUnavailable || elapsed >= 500*time.Millisecond {
			t.Fatalf("busy pool Create = %d in %v body=%s, want 503 under 500ms", busyCreate.Code, elapsed, busyCreate.Body.String())
		}
		busyCancel := cancelDraft(ctx, replica, draft.DraftID, 1, `"`+uuid.New().String()+`"`)
		releaseHeld()
		if busyCancel.Code != http.StatusServiceUnavailable {
			t.Fatalf("busy pool Cancel = %d %s, want 503", busyCancel.Code, busyCancel.Body.String())
		}
		if got := service.Drafts.Store.Pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("busy pool leaked %d connections", got)
		}
		delta := strings.TrimPrefix(logs.String(), before)
		sawCancelAcquire := false
		for line := range strings.Lines(delta) {
			var ev struct {
				Msg     string `json:"msg"`
				Phase   string `json:"phase"`
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &ev) == nil && ev.Msg == "orders cancel postgres" && ev.Phase == "acquire" && ev.Outcome == "unavailable" {
				sawCancelAcquire = true
				break
			}
		}
		if !sawCancelAcquire {
			t.Fatalf("Orders Cancel missed busy acquire diagnostic:\n%s", delta)
		}
	})
}
