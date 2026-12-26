//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

type enqueueTrace struct {
	denied atomic.Bool
}

type enqueueQuery struct{}

func (*enqueueTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, "river_job") && strings.Contains(strings.ToUpper(q.SQL), "INSERT") {
		return context.WithValue(ctx, enqueueQuery{}, true)
	}
	return ctx
}

func (tr *enqueueTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if ctx.Value(enqueueQuery{}) == true && postgres.IsInsufficientPrivilege(q.Err) {
		tr.denied.Store(true)
	}
}

func TestCreateEnqueueRollback(t *testing.T) {
	site := newSite(t)
	trace := new(enqueueTrace)
	cfg := appPool(t, site.config).Config()
	cfg.ConnConfig.Tracer = trace
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatalf("open traced application pool: %T", err)
	}
	t.Cleanup(pool.Close)
	api := site.mount(t, pool)
	site.observe(t).requireEmpty(t)

	failed := httptest.NewRecorder()
	func() {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := site.control.Exec(ctx, "REVOKE INSERT (args) ON app.river_job FROM invitations_app"); err != nil {
			t.Fatalf("revoke job insert: %T", err)
		}
		defer func() {
			restore, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if _, err := site.control.Exec(restore, "GRANT INSERT (args) ON app.river_job TO invitations_app"); err != nil {
				t.Errorf("restore job insert: %T", err)
			}
		}()
		api.ServeHTTP(failed, site.createRequest(t, email))
	}()
	if !trace.denied.Load() {
		t.Fatal("PostgreSQL did not deny the job insert")
	}
	result := failed.Result()
	defer result.Body.Close()
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if result.StatusCode != http.StatusServiceUnavailable || len(result.Header.Values("Location")) != 0 ||
		json.Unmarshal(failed.Body.Bytes(), &problem) != nil || problem.Status != 503 || problem.Code != "dependency_unavailable" {
		t.Fatalf("job insert denied: HTTP %d, want 503 dependency_unavailable without Location", result.StatusCode)
	}
	site.observe(t).requireEmpty(t)

	retry := httptest.NewRecorder()
	api.ServeHTTP(retry, site.createRequest(t, email))
	if requireCreated(t, retry) != site.observe(t).requireCreate(t) {
		t.Fatal("retry response differs from the accepted invitation")
	}
}
