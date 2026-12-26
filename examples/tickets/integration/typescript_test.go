//go:build integration && typescript

package integration_test

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
)

type exchange struct {
	method, path, body string
	keys               []string
	reply              probe.HTTPResult
}

func TestTypeScriptClient(t *testing.T) {
	db := tickettest.Start(t)
	site := newAPI(t, db)
	open, _ := site.Start(t, tickettest.TenantID, true)
	closed, _ := site.Start(t, tickettest.TenantID, false)
	tickettest.StartWorker(t, db.Config("tickets_worker"))

	var paused, dropped atomic.Bool
	var mu sync.Mutex
	var calls []exchange
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target := open
		if paused.Load() {
			target = closed
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		if err != nil {
			t.Error(err)
			panic(http.ErrAbortHandler)
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, target+r.URL.RequestURI(), bytes.NewReader(body))
		if err != nil {
			t.Error(err)
			panic(http.ErrAbortHandler)
		}
		req.Header = r.Header.Clone()
		reply := probe.SendWith(site.Client, req, export.MaxCSVBytes)
		if reply.Err != nil {
			t.Error(reply.Err)
			panic(http.ErrAbortHandler)
		}
		mu.Lock()
		calls = append(calls, exchange{r.Method, r.URL.Path, string(body), r.Header.Values("Idempotency-Key"), reply})
		mu.Unlock()
		if reply.Status == http.StatusAccepted && !dropped.Swap(true) {
			panic(http.ErrAbortHandler)
		}
		maps.Copy(w.Header(), reply.Header)
		w.WriteHeader(reply.Status)
		if _, err := w.Write(reply.Body); err != nil {
			t.Error(err)
		}
	}))
	defer proxy.Close()

	const all = "exports.read exports.create exports.download"
	run := func(dir, action, scopes, want string) []exchange {
		t.Helper()
		token := site.Token(t, tickettest.Subject, uuid.New().String(), scopes)
		cmd := exec.CommandContext(t.Context(), "node", "export.ts", action, dir, proxy.URL,
			tickettest.TenantID, site.Issuer, tickettest.Subject, "20000")
		cmd.Dir = os.Getenv("TYPESCRIPT_DIR")
		cmd.Stdin = strings.NewReader(token)
		out, err := cmd.CombinedOutput()
		if bytes.Contains(out, []byte(token)) {
			t.Fatal("access token in client output")
		}
		result := strings.TrimSpace(string(out))
		if want == "succeeded available" || want == "succeeded expired" {
			expiry := strings.TrimPrefix(result, want+" ")
			_, parseErr := time.Parse(time.RFC3339, expiry)
			tickettest.Check(t, parseErr)
			result = want
		}
		if err != nil || result != want {
			t.Fatalf("Tickets %s: %v, got %q, want %q", action, err, out, want)
		}
		entries, err := os.ReadDir(dir)
		tickettest.Check(t, err)
		for _, entry := range entries {
			data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			tickettest.Check(t, err)
			if bytes.Contains(data, []byte(token)) {
				t.Fatal("access token in client storage")
			}
		}
		mu.Lock()
		defer mu.Unlock()
		got := calls
		calls = nil
		return got
	}

	dir := t.TempDir()
	first := run(dir, "start", all, "paused")
	if len(first) != 1 {
		t.Fatalf("lost response: got %d calls", len(first))
	}
	id := apiReceipt(t, first[0].reply)
	record, err := os.ReadFile(filepath.Join(dir, "intent.json"))
	tickettest.Check(t, err)
	var intent struct {
		Key string `json:"key"`
	}
	tickettest.Check(t, json.Unmarshal(record, &intent))
	key := `"` + intent.Key + `"`
	replay := run(dir, "resume", all, "succeeded downloaded")
	if len(replay) < 3 || apiReceipt(t, replay[0].reply) != id {
		t.Fatal("expected the original receipt followed by status and CSV")
	}
	for _, call := range []exchange{first[0], replay[0]} {
		if call.method != http.MethodPost || call.path != "/v1/ticket-exports" ||
			!slices.Equal(call.keys, []string{key}) || call.body != `{"format":"csv","filters":{"status":"closed"}}` {
			t.Fatal("expected the original quoted key and CSV filters on both POSTs")
		}
	}

	path := "/v1/ticket-exports/" + id
	for _, call := range replay[1 : len(replay)-1] {
		if call.method != http.MethodGet || call.path != path {
			t.Fatal("polling did not follow the original receipt")
		}
	}
	file := replay[len(replay)-1]
	csv, err := os.ReadFile(filepath.Join(dir, "tickets.csv"))
	tickettest.Check(t, err)
	if file.method != http.MethodGet || file.path != path+"/file" || string(csv) != tickettest.ClosedCSV {
		t.Fatal("expected one complete CSV for the original export")
	}
	var once bool
	tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT
        (SELECT count(*)=1 FROM app.ticket_exports)
        AND (SELECT count(*)=1 FROM app.request_receipt)
        AND (SELECT count(*)=1 FROM app.river_job WHERE kind='tickets_generate_export')`).Scan(&once))
	if !once {
		t.Fatal("expected one export, one receipt and one generation job")
	}

	metadata := run(dir, "resume", "exports.read", "succeeded available")
	if len(metadata) != 1 || metadata[0].method != http.MethodGet || metadata[0].path != path {
		t.Fatal("read-only owner should only inspect metadata")
	}
	tickettest.Expire(t, site.Admin, id)
	expired := run(dir, "resume", all, "succeeded expired")
	if len(expired) != 1 || expired[0].method != http.MethodGet || expired[0].path != path {
		t.Fatal("expiry should preserve historical success without a new export")
	}
	fresh := site.Token(t, tickettest.Subject, uuid.New().String(), all)
	apiSend(t, site, apiRequest(t, open+file.path, fresh, ""), http.StatusGone, "gone")

	for _, tc := range []struct {
		scopes string
		status int
		code   string
	}{
		{"exports.read", http.StatusForbidden, "forbidden"},
		{all, http.StatusServiceUnavailable, "unavailable"},
	} {
		dir := t.TempDir()
		paused.Store(tc.status == http.StatusServiceUnavailable)
		refused := run(dir, "start", tc.scopes, "reconcile")
		if len(refused) != 1 || refused[0].method != http.MethodPost {
			t.Fatal("expected one rejected POST")
		}
		apiCheck(t, refused[0].reply, tc.status, tc.code)
		paused.Store(false)
		if len(run(dir, "resume", all, "reconcile")) != 0 {
			t.Fatal("a fresh login and reopened admission must not revive a stopped request")
		}
	}
}
