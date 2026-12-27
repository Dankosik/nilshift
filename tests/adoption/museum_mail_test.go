//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func (m *museumLab) notify(t *testing.T) {
	t.Helper()
	m.exec(t, `UPDATE app.mail_deliveries d SET send_by=clock_timestamp()-interval '1 minute'
 FROM app.request_receipt r WHERE d.delivery_key='rename:'||(r.response->>'change') AND r.response->>'revision'='5'`)
	var mu sync.Mutex
	accepted := map[string]string{}
	calls := 0
	arrived := make(chan struct{})
	release := make(chan struct{})
	provider := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		key := r.Header.Get("Idempotency-Key")
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/emails" || key == "" || !strings.Contains(string(raw), "curator@museum.test") || !strings.Contains(string(raw), exhibitID) {
			t.Error("invalid provider request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		calls++
		if prev, seen := accepted[key]; seen && prev != string(raw) {
			t.Error("changed contents on resend")
		}
		accepted[key] = string(raw)
		if calls == 1 {
			panic(http.ErrAbortHandler)
		}
		if calls == 2 {
			close(arrived)
			select {
			case <-release:
			case <-r.Context().Done():
				t.Error("provider call abandoned")
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.MarshalWrite(w, map[string]string{"id": key}); err != nil {
			t.Error(err)
		}
	}))
	provider.StartTLS()
	write(t, m.bin+"/provider.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}))
	write(t, m.bin+"/provider-key", probe.Password())
	cfg := m.configFile(t, map[string]any{
		"Postgres": m.db.Config("museum_worker"), "MaxWorkers": 1,
		"Mail": map[string]any{"BaseURL": provider.URL, "CAFile": m.bin + "/provider.crt", "APIKeyFile": m.bin + "/provider-key", "From": "museum@museum.test"},
	})
	start := func() *probe.Process { return startHostProc(t, hostProcConfig{dir: m.dir}, m.bin+"/mail", "-f", cfg) }
	first := start()
	select {
	case <-arrived:
	case <-first.Done():
		t.Fatalf("mail worker exited: %s", first.Output())
	case <-time.After(12 * time.Second):
		t.Fatalf("provider calls did not arrive: %s", first.Output())
	}
	check(t, first.Signal(syscall.SIGTERM))
	close(release)
	check(t, first.Wait())
	assertLogsRedacted(t, first.Output(), probe.Marker, "curator@museum.test")
	worker := start()
	pgtest.AwaitSQLWhileRunning(t, m.admin, worker, 20*time.Second, 30*time.Millisecond, `SELECT count(*)=4 AND sum(attempt_count)=4 AND bool_and(j.state='completed')
 AND count(*) FILTER(WHERE d.status='sent' AND provider_message_id=d.delivery_id::text)=3
 AND count(*) FILTER(WHERE d.status='cancelled' AND d.last_error_code='expired' AND attempt_count=0)=1
 FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id`)
	stopHostProc(t, worker, "mail", probe.Marker, "curator@museum.test")
	mu.Lock()
	defer mu.Unlock()
	if calls != 4 || len(accepted) != 3 {
		t.Fatalf("%d sends for %d distinct keys", calls, len(accepted))
	}
	var key, change string
	check(t, m.admin.QueryRow(t.Context(), `SELECT idempotency_key,response->>'change' FROM app.request_receipt WHERE response->>'revision'='2'`).Scan(&key, &change))
	m.exec(t, "DELETE FROM app.river_job WHERE state='completed'")
	recovered := m.send(t.Context(), m.first+renamePath, m.token, key, `{"revision":1,"title":"Glass"}`)
	m.expect(t, recovered, 200, "")
	var intact bool
	check(t, m.admin.QueryRow(t.Context(), "SELECT NOT EXISTS(SELECT FROM app.river_job) AND (SELECT count(*)=4 FROM app.mail_deliveries)").Scan(&intact))
	if !intact || !strings.Contains(string(recovered.Body), change) {
		t.Fatal("cleanup changed recovery or queued another letter")
	}
}
