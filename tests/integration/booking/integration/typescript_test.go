//go:build integration && typescript

package booking_test

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/booking/internal/ownerapi"
)

func TestTypeScriptClient(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..")
	set := newReservationSet(t, cluster)
	k1, _ := cursorKey(t)
	k2, _ := cursorKey(t)
	first := httptest.NewServer(set.replica(k1, k2))
	defer first.Close()
	second := set.replica(k2, k1)
	var attempts atomic.Int32
	var lost atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("Page-Token")
		if r.Header.Get("Page-Size") != "2" || token == "" {
			t.Error("continuation missing page headers")
		}
		switch attempts.Add(1) {
		case 1:
			r.Header.Del("Page-Token")
			reply := httptest.NewRecorder()
			second.ServeHTTP(reply, r)
			var page ownerapi.ReservationPage
			if reply.Code != 200 || json.Unmarshal(reply.Body.Bytes(), &page) != nil ||
				len(page.Items) != 2 || page.Items[0].Room != "room-A" || page.Items[1].Room != "room-B" {
				t.Error("stripped token did not return the first page")
			}
			w.Header().Set("Content-Type", reply.Header().Get("Content-Type"))
			w.WriteHeader(reply.Code)
			_, _ = w.Write(reply.Body.Bytes())
			return
		case 2:
			lost.Store(token)
			reply := httptest.NewRecorder()
			second.ServeHTTP(reply, r)
			if reply.Code != 200 {
				t.Errorf("lost reply status = %d", reply.Code)
			}
			panic(http.ErrAbortHandler)
		case 3:
			if lost.Load() != token {
				t.Error("retry changed the last applied position")
			}
		case 4:
			r.Header.Set("Page-Token", "invalid-position")
		}
		second.ServeHTTP(w, r)
	}))
	defer server.Close()

	cmd := exec.CommandContext(t.Context(), "node", "reservations.ts", first.URL, server.URL)
	cmd.Dir = os.Getenv("TYPESCRIPT_DIR")
	cmd.Stdin = strings.NewReader(set.bearer("employee", "web"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Booking client: %v\n%s", err, out)
	}
	if attempts.Load() != 4 {
		t.Fatal("expected stripped header, lost response, retry and invalid cursor")
	}
}
