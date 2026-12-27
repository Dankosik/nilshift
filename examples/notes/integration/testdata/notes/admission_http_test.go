//go:build integration

package legacy

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

const (
	displayPath = "/v1/notes/display"
	initialCard = `{"title":"initial","revision":1}`
	routeLimit  = 8
)

type slowGets struct {
	*previewTrace
	count   atomic.Int32
	release chan struct{}
}

func (g *slowGets) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if cmd.Name() == "get" && g.count.Add(1) == 1 {
			<-g.release
		}
		return next(ctx, cmd)
	}
}

func (e *previewEnv) admission(t *testing.T, ctx context.Context) {
	t.Helper()
	cfg, err := service.Load[Config]("/config/service.yaml")
	if err != nil || cfg.MaxConcurrent != 32 || cfg.Postgres.MaxConns != e.reader.Stat().MaxConns() {
		t.Fatal("expected the Notes HTTP and database limits")
	}
	if _, err := e.observer.Exec(ctx, `INSERT INTO app.note(space_id,id,title) SELECT 1,id,'initial' FROM generate_series(170,175) id`); err != nil {
		t.Fatal("could not seed admission checks")
	}
	cache := attachCache(t, cfg.Cache)
	cache.AddHook(e.trace)
	s := &ServiceContext{Config: cfg, Notes: e.notes, allowed: func() bool { return true }, Cache: cache.managed}
	s.Display = testView(t, s.Notes, cache)
	s.Notes.Invalidate = s.Display.Invalidate
	server := serveNotes(t, s)
	defer server.Close()
	t.Run("route", func(t *testing.T) {
		gate := &slowGets{previewTrace: e.trace, release: make(chan struct{})}
		cache.AddHook(gate)
		e.routeFull(t, server, gate)
	})
	t.Run("source", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		e.sourceFull(t, server)
		counts := displayCounts(t, oteltest.CollectMetrics(t, reader))
		if counts["view_rejected"] != 0 || counts["source_rejected"] != 1 {
			t.Fatalf("expected one database refusal, got %v", counts)
		}
	})
	t.Run("single_http", func(t *testing.T) {
		small := *s
		small.Config.MaxConcurrent = 1
		single := serveNotes(t, &small)
		defer single.Close()
		entered, resume := e.trace.holdSelect()
		var held sync.WaitGroup
		defer held.Wait()
		defer resume()
		held.Go(func() { expectHTTP(t, single, displayPath, `{"id":175}`, 200, initialCard) })
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("single HTTP slot did not admit a display")
		}
		expectHTTP(t, single, "/readyz", "", 503, "unavailable")
		expectHTTP(t, single, "/livez", "", 200, "")
		resume()
		held.Wait()
		expectHTTP(t, single, "/readyz", "", 200, "")
	})
}

func serveNotes(t *testing.T, s *ServiceContext) *httptest.Server {
	t.Helper()
	handler, err := s.server()
	if err != nil {
		t.Fatal("could not mount Notes routes")
	}
	server := httptest.NewServer(handler)
	server.Client().Timeout = 3 * time.Second
	return server
}

func expectHTTP(t *testing.T, server *httptest.Server, path, body string, status int, want string) {
	t.Helper()
	method := http.MethodPost
	if body == "" {
		method = http.MethodGet
	}
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Error(err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := server.Client().Do(req)
	if err != nil {
		t.Error(err)
		return
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 4096))
	if err != nil || res.StatusCode != status || res.Header.Get("Cache-Control") != "no-store" {
		t.Errorf("%s returned %d (want %d), cache-control=%q, read error=%v", path, res.StatusCode, status, res.Header.Get("Cache-Control"), err)
		return
	}
	if status == http.StatusOK {
		if string(raw) != want {
			t.Errorf("%s returned unexpected content", path)
		}
		return
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if res.Header.Get("Content-Type") != "application/problem+json" || json.Unmarshal(raw, &problem) != nil || problem.Status != status || problem.Code != want {
		t.Errorf("%s missing %s problem", path, want)
	}
}

func (e *previewEnv) routeFull(t *testing.T, server *httptest.Server, gate *slowGets) {
	t.Helper()
	reader := oteltest.RecordMetrics(t)
	var held sync.WaitGroup
	release := sync.OnceFunc(func() { close(gate.release) })
	defer func() {
		release()
		held.Wait()
	}()
	e.trace.reset()
	before := e.reader.Stat()
	for range routeLimit {
		held.Go(func() { expectHTTP(t, server, displayPath, `{"id":170}`, 200, initialCard) })
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if gate.count.Load() == 1 && displayCounts(t, oteltest.CollectMetrics(t, reader))["reader"] == routeLimit {
			return struct{}{}, nil
		}
		return struct{}{}, errors.New("expected eight readers sharing one GET")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	expectHTTP(t, server, displayPath, `{"id":171}`, 503, "unavailable")
	after := e.reader.Stat()
	counts := displayCounts(t, oteltest.CollectMetrics(t, reader))
	if counts["view_rejected"] != 1 || counts["source_rejected"] != 0 {
		t.Fatalf("expected one route refusal, got %v", counts)
	}
	if gate.count.Load() != 1 || after.AcquiredConns() != 0 || before.AcquireCount() != after.AcquireCount() ||
		before.CanceledAcquireCount() != after.CanceledAcquireCount() || !slices.Equal(e.trace.takeEvents(), []string{"get"}) {
		t.Fatal("a display reached the cache or database beyond the route limit")
	}
	const edit = `{"id":171,"expected":1,"title":"changed","op":"ff8f7dee-594a-4410-8aa2-ce15807d0511"}`
	for range 2 {
		expectHTTP(t, server, "/v1/notes/rename", edit, 200, `{"revision":2}`)
	}
	expectHTTP(t, server, "/v1/notes/get", `{"id":171}`, 200, `{"title":"changed","revision":2}`)
	expectHTTP(t, server, "/readyz", "", 200, "")
	expectHTTP(t, server, "/livez", "", 200, "")
	release()
	held.Wait()
	expectHTTP(t, server, displayPath, `{"id":171}`, 200, `{"title":"changed","revision":2}`)
}

func (e *previewEnv) sourceFull(t *testing.T, server *httptest.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var held sync.WaitGroup
	var releases []func()
	release := func() {
		for _, resume := range releases {
			resume()
		}
		held.Wait()
	}
	defer release()
	beforeReads := e.reads(t, ctx)
	for _, body := range []string{`{"id":172}`, `{"id":173}`} {
		entered, resume := e.trace.holdSelect()
		releases = append(releases, resume)
		held.Go(func() { expectHTTP(t, server, displayPath, body, 200, initialCard) })
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("display did not reach SELECT")
		}
	}
	before := e.reader.Stat()
	e.trace.reset()
	expectHTTP(t, server, displayPath, `{"id":174}`, 503, "unavailable")
	after := e.reader.Stat()
	if after.AcquiredConns() != 2 || before.AcquireCount() != after.AcquireCount() ||
		before.CanceledAcquireCount() != after.CanceledAcquireCount() || e.reads(t, ctx)-beforeReads != 2 ||
		!slices.Equal(e.trace.takeEvents(), []string{"get"}) {
		t.Fatal("expected a GET and no further lease or SELECT while two source loads were held")
	}
	release()
	expectHTTP(t, server, displayPath, `{"id":174}`, 200, initialCard)
}
