//go:build integration

package integration_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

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
	api := site.mountTraced(t, site.config, trace)
	site.observe(t).requireEmpty(t)

	failed := httptest.NewRecorder()
	func() {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		defer func() {
			restore, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			control := connect(t, restore, site.control.Config().ConnString())
			if _, err := control.Exec(restore, "GRANT INSERT (args) ON app.river_job TO invitations_app"); err != nil {
				t.Errorf("restore job insert: %T", err)
			}
		}()
		if _, err := site.control.Exec(ctx, "REVOKE INSERT (args) ON app.river_job FROM invitations_app"); err != nil {
			t.Fatalf("revoke job insert: %T", err)
		}
		api.ServeHTTP(failed, site.createRequest(t, email))
	}()
	if !trace.denied.Load() {
		t.Fatal("PostgreSQL did not deny the job insert")
	}
	requireCreateProblem(t, failed, http.StatusServiceUnavailable, "dependency_unavailable", "")
	site.observe(t).requireEmpty(t)

	retry := site.create(t, api, email)
	if requireCreated(t, retry) != site.observe(t).requireCreate(t) {
		t.Fatal("retry response differs from the accepted invitation")
	}
}
