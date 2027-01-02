//go:build integration

package probe_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/probe"
)

const (
	api     = "http://127.0.0.1:8080"
	replica = "http://127.0.0.1:8083"
	rename  = "/v1/notes/rename"
)

func change(id, expected, key int, title string) string {
	encoded, err := json.Marshal(title)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf(`{"id":%d,"expected":%d,"op":"%08x-4c17-41d9-bc14-c391a1c99901","title":%s}`, id, expected, key, encoded)
}

type reply struct {
	status int
	body   string
	header http.Header
	err    error
}

func get(ctx context.Context, address, path string) reply {
	r := probe.Get(ctx, address+path, 8192)
	return reply{r.Status, strings.TrimSpace(string(r.Body)), r.Header, r.Err}
}

func request(ctx context.Context, address, path, body string) reply {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address+path, strings.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	probe.Mark(req)
	r := probe.Send(req, 8192)
	return reply{r.Status, strings.TrimSpace(string(r.Body)), r.Header, r.Err}
}

func (r reply) expect(t *testing.T, status int, body string) {
	t.Helper()
	if r.err != nil || r.status != status {
		t.Fatalf("expected HTTP %d, got %d (%T)", status, r.status, r.err)
	}
	if status >= 400 {
		if r.header.Get("Content-Type") != "application/problem+json" {
			t.Fatalf("expected application/problem+json for HTTP %d, got %q", status, r.header.Get("Content-Type"))
		}
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
			Title  string `json:"title"`
		}
		if err := json.Unmarshal([]byte(r.body), &problem, json.RejectUnknownMembers(true)); err != nil ||
			problem.Status != status || problem.Code != body || problem.Title == "" {
			t.Fatalf("unexpected HTTP %d problem: %+v (%v)", r.status, problem, err)
		}
		return
	}
	if r.body != body {
		got, want := jsontext.Value(r.body), jsontext.Value(body)
		if got.Canonicalize() != nil || want.Canonicalize() != nil || string(got) != string(want) {
			t.Fatalf("unexpected HTTP %d representation", r.status)
		}
	}
}

func awaitReady(t *testing.T, address string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := probe.WaitReady(ctx, address, 200, 8192)
	if r.Err != nil || r.Status != 200 {
		t.Fatalf("API readiness failed, HTTP %d (%T)", r.Status, r.Err)
	}
}

func held(t *testing.T, admin *pgx.Conn, who string, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	peak := 0
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		var count int
		if err := admin.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid))>0`, who).Scan(&count); err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		peak = max(peak, count)
		if count >= n {
			return struct{}{}, nil
		}
		return struct{}{}, errors.New("lock waiters not yet observed")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("expected %d observed lock waiters, peak %d", n, peak)
	}
}
