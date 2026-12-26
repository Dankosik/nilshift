//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/web/webtest"
)

const changedEmail = "second@example.test"

func TestCreateConcurrent(t *testing.T) {
	site := newSite(t)
	cfg := site.config
	cfg.MaxConns = 2
	pool := appPool(t, cfg)
	api := site.mount(t, pool)
	site.observe(t).requireEmpty(t)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("prepare first writer: %T", err)
	}
	err = pool.Ping(ctx)
	first.Release()
	if err != nil {
		t.Fatalf("prepare second writer: %T", err)
	}
	requests := [2]*http.Request{site.createRequest(t, email), site.createRequest(t, email)}
	replies := [2]*httptest.ResponseRecorder{httptest.NewRecorder(), httptest.NewRecorder()}
	err = postgrestest.ConcurrentWrites(ctx, site.control, pgx.Identifier{"app", "request_receipt"}, len(requests), func(ctx context.Context, i int) error {
		api.ServeHTTP(replies[i], requests[i].WithContext(ctx))
		return nil
	})
	if err != nil {
		t.Fatalf("receipt contention (HTTP %d, %d): %v", replies[0].Code, replies[1].Code, err)
	}
	accepted := site.observe(t)
	id := accepted.requireCreate(t)
	for i, reply := range replies {
		for reply.Code == http.StatusConflict {
			requireCreateProblem(t, reply, 409, "idempotency_in_progress", id)
			select {
			case <-ctx.Done():
				t.Fatalf("writer %d did not recover: %v", i, ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
			reply = httptest.NewRecorder()
			api.ServeHTTP(reply, site.createRequest(t, email).WithContext(ctx))
		}
		if requireCreated(t, reply) != id {
			t.Fatalf("writer %d returned a different invitation", i)
		}
	}
	accepted.requireSame(t, site.observe(t))
}

func TestCreateLostHTTPReply(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, appPool(t, site.config))
	site.observe(t).requireEmpty(t)

	lost, err := webtest.LoseReply(api, site.createRequest(t, email))
	if err != nil {
		t.Fatal(err)
	}
	accepted := site.observe(t)
	id := accepted.requireCreate(t)
	var created struct {
		ID string `json:"id"`
	}
	if lost.StatusCode != 201 || json.Unmarshal(lost.Body, &created, json.RejectUnknownMembers(true)) != nil ||
		created.ID != id || !slices.Equal(lost.Header.Values("Location"), []string{collection + "/" + id}) ||
		!slices.Equal(lost.Header.Values("Cache-Control"), []string{"no-store"}) {
		t.Fatalf("lost response differs from the accepted invitation (HTTP %d)", lost.StatusCode)
	}

	if requireCreated(t, site.create(t, api, email)) != id {
		t.Fatal("HTTP recovery changed the invitation ID")
	}
	accepted.requireSame(t, site.observe(t))
}

type holdCommitReply struct {
	gate *postgrestest.Gate
}

func (tr holdCommitReply) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(q.SQL, "commit") {
		tr.gate.Hold()
	}
	return ctx
}

func (holdCommitReply) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestCreateLostCommitReply(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, appPool(t, site.config))
	gate := postgrestest.NewGate(t, site.config)
	cfg := appPool(t, gate.Config).Config()
	cfg.MaxConns = 1
	cfg.ConnConfig.Tracer = holdCommitReply{gate}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatalf("configure commit tracing: %T", err)
	}
	t.Cleanup(pool.Close)
	gated := site.mount(t, pool)
	site.observe(t).requireEmpty(t)

	req := site.createRequest(t, email)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		gated.ServeHTTP(rec, req.WithContext(ctx))
	}()
	defer func() {
		cancel()
		gate.Drop()
		<-done
	}()
	gate.Wait(t)
	accepted := site.observe(t)
	id := accepted.requireCreate(t)
	select {
	case <-done:
		t.Fatal("request completed before dropping the COMMIT reply")
	default:
	}
	gate.Drop()
	<-done
	requireCreateProblem(t, rec, 500, "outcome_unknown", id)

	if requireCreated(t, site.create(t, api, email)) != id {
		t.Fatal("COMMIT recovery changed the invitation ID")
	}
	accepted.requireSame(t, site.observe(t))
}

func TestCreateReplayAccess(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, appPool(t, site.config))
	site.observe(t).requireEmpty(t)

	first := site.create(t, api, email)
	id := requireCreated(t, first)
	accepted := site.observe(t)
	if accepted.requireCreate(t) != id {
		t.Fatal("response differs from the accepted invitation")
	}
	requireCreateProblem(t, site.create(t, api, changedEmail), 422, "idempotency_payload_mismatch", id)
	accepted.requireSame(t, site.observe(t))

	site.revoke(t, id, true)
	revoked := accepted
	revoked.Invitations = slices.Clone(accepted.Invitations)
	revoked.Invitations[0].Revoked = true
	revoked.requireSame(t, site.observe(t))
	for _, address := range []string{email, changedEmail} {
		requireCreateProblem(t, site.create(t, api, address), 403, "forbidden", id)
		revoked.requireSame(t, site.observe(t))
	}

	site.revoke(t, id, false)
	if requireCreated(t, site.create(t, api, email)) != id {
		t.Fatal("restoring access changed the invitation ID")
	}
	accepted.requireSame(t, site.observe(t))
	requireCreateProblem(t, site.create(t, api, changedEmail), 422, "idempotency_payload_mismatch", id)
	accepted.requireSame(t, site.observe(t))
}

func (s *site) revoke(t *testing.T, id string, revoked bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tag, err := s.control.Exec(ctx, "UPDATE app.invitations SET access_revoked=$2 WHERE id=$1", id, revoked)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("change invitation access: rows=%d error=%T", tag.RowsAffected(), err)
	}
}

func (s *site) create(t *testing.T, api http.Handler, address string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, s.createRequest(t, address))
	return rec
}

func requireCreateProblem(t *testing.T, rec *httptest.ResponseRecorder, status int, code, id string) {
	t.Helper()
	res := rec.Result()
	defer res.Body.Close()
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	if res.StatusCode != status || json.UnmarshalRead(res.Body, &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Status != status || problem.Code != code || problem.Title == "" {
		t.Fatalf("unexpected create response (HTTP %d), want %d %s", res.StatusCode, status, code)
	}
	if !slices.Equal(res.Header.Values("Content-Type"), []string{"application/problem+json"}) ||
		!slices.Equal(res.Header.Values("Cache-Control"), []string{"no-store"}) || len(res.Header.Values("Location")) != 0 {
		t.Fatalf("wrong problem headers for %s", code)
	}
	details := strings.ToLower(fmt.Sprint(res.Header, problem.Title))
	for _, private := range []string{id, email, changedEmail, team, principal, key, "idempotency_payload_mismatch"} {
		if private != "" && strings.Contains(details, private) {
			t.Fatalf("private invitation data in %s response", code)
		}
	}
}
