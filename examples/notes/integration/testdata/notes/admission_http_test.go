//go:build integration

package notes

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	displayPath = "/v1/notes/display"
	initialCard = `{"title":"initial","revision":1}`
	routeLimit  = 8
)

type slowGets struct {
	*previewTrace
	count   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (g *slowGets) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	record := g.previewTrace.ProcessHook(next)
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if cmd.Name() == "get" && g.count.Add(1) <= routeLimit {
			g.entered <- struct{}{}
			<-g.release
		}
		return record(ctx, cmd)
	}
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
	for range routeLimit {
		select {
		case <-gate.entered:
		case <-ctx.Done():
			t.Fatalf("only %d displays reached GET", gate.count.Load())
		}
	}
	expectHTTP(t, server, displayPath, `{"id":171}`, 503, "unavailable")
	after := e.reader.Stat()
	if gate.count.Load() != routeLimit || after.AcquiredConns() != 0 || before.AcquireCount() != after.AcquireCount() ||
		before.CanceledAcquireCount() != after.CanceledAcquireCount() || len(e.trace.takeEvents()) != 0 {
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
