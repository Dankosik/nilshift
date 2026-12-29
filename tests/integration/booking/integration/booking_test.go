//go:build integration

package booking_test

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

const operation = "/v1/reservations/count"

func assertReadInputs(t *testing.T, serve http.HandlerFunc, location string, credentials http.Header) {
	t.Helper()
	request := func(path, body string) *http.Request {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, strings.NewReader(body))
		r.Header = credentials.Clone()
		return r
	}
	for _, id := range []string{"not-a-uuid", "00000000-0000-0000-0000-000000000000", "ABCDEF00-0000-4000-8000-000000000001"} {
		assertProblem(t, serveRec(serve, request(reservations+"/"+id, "")), http.StatusBadRequest, "invalid_request", "")
	}
	escaped := strings.Replace(location, "-", "%2D", 1)
	expect(t, serve, request(escaped, ""), http.StatusOK)

	server := httptest.NewServer(serve)
	defer server.Close()
	for _, path := range []string{location, operation} {
		assertProblem(t, serveRec(serve, request(path+"?office=east", "")), http.StatusBadRequest, "invalid_request", "")
		withBody := request(path, "{}")
		withBody.Header.Set("Content-Type", "application/json")
		assertProblem(t, serveRec(serve, withBody), http.StatusBadRequest, "invalid_request", "")
		const key = `"` + requestKey + `"`
		for _, values := range [][]string{{""}, {key}, {key, key}} {
			r := request(path, "")
			r.Header["Idempotency-Key"] = values
			assertProblem(t, serveRec(serve, r), http.StatusBadRequest, "invalid_request", "")
		}

		r, err := http.NewRequestWithContext(t.Context(), http.MethodHead, server.URL+path, http.NoBody)
		check(t, err)
		r.Header = credentials.Clone()
		resp, err := server.Client().Do(r)
		check(t, err)
		body, err := io.ReadAll(resp.Body)
		check(t, resp.Body.Close())
		check(t, err)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Cache-Control") != "no-store" || len(body) != 0 {
			t.Fatalf("HEAD %s returned %d, cache=%q, %d bytes", path, resp.StatusCode, resp.Header.Get("Cache-Control"), len(body))
		}
	}
}

func TestBookingReadiness(t *testing.T) {
	dsn := setupDatabase(t)
	o := newOffice(t, dsn)
	probe := func(status int) {
		t.Helper()
		expect(t, o.serve, get(t, "/livez", nil), http.StatusOK)
		expect(t, o.serve, get(t, "/readyz", nil), status)
	}
	probe(http.StatusOK)
	for _, grant := range []string{"UPDATE (lock_anchor) ON office_staff", "SELECT ON office_staff", "SELECT ON reservations", "SELECT ON customers"} {
		_, err := o.owner.Exec(t.Context(), "REVOKE "+grant+" FROM "+o.role)
		check(t, err)
		probe(http.StatusServiceUnavailable)
		_, err = o.owner.Exec(t.Context(), "GRANT "+grant+" TO "+o.role)
		check(t, err)
		probe(http.StatusOK)
	}
	location := o.reserve(t)
	refusal(t, o.book(t, "employee", "R1", uuid.New().String(), http.StatusConflict), location)
	_, err := o.owner.Exec(t.Context(), "REVOKE INSERT ON reservations FROM "+o.role)
	check(t, err)
	probe(http.StatusServiceUnavailable)
	if o.reserve(t) != location {
		t.Fatal("failed to replay with INSERT unavailable")
	}
	_, err = o.owner.Exec(t.Context(), "GRANT INSERT (customer_id, office, request_key, room) ON reservations TO "+o.role)
	check(t, err)
	o.book(t, "employee", "R2", uuid.New().String(), http.StatusCreated)
	probe(http.StatusOK)
}

func issuer(t *testing.T) (*identitytest.Provider, *identity.Trust) {
	t.Helper()
	p := identitytest.New(t, "booking-web", "booking-api", "booking.read")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: p.Issuer, Roots: p.Roots, Now: p.Now, MaxBytes: 64 << 10,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second,
	})
	check(t, err)
	t.Cleanup(trust.Close)
	return p, trust
}

func concurrentInserts(t *testing.T, serve http.HandlerFunc, pool *pgxpool.Pool, table string, a, b *http.Request) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	control, err := pool.Acquire(ctx)
	check(t, err)
	defer control.Release()
	check(t, pool.AcquireFunc(ctx, func(*pgxpool.Conn) error {
		return pool.Ping(ctx)
	}))
	requests := [...]*http.Request{a, b}
	results := [...]*httptest.ResponseRecorder{httptest.NewRecorder(), httptest.NewRecorder()}
	check(t, postgrestest.ConcurrentWrites(ctx, control.Conn(), pgx.Identifier{table}, len(requests), func(ctx context.Context, i int) error {
		serve(results[i], requests[i].WithContext(ctx))
		return nil
	}))
	return results[0], results[1]
}

func get(t *testing.T, path string, cookie *http.Cookie) *http.Request {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
	if cookie != nil {
		r.AddCookie(cookie)
	}
	return r
}

func expect(t *testing.T, serve http.HandlerFunc, r *http.Request, status int) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	serve(w, r)
	if w.Code != status {
		t.Fatalf("%s %s returned %d, want %d", r.Method, r.URL.Path, w.Code, status)
	}
	return w
}

func serveRec(serve http.HandlerFunc, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	serve(w, r)
	return w
}

func assertProblem(t *testing.T, w *httptest.ResponseRecorder, status int, code, allow string) {
	t.Helper()
	if w.Code != status ||
		w.Header().Get("Content-Type") != "application/problem+json" ||
		w.Header().Get("Cache-Control") != "no-store" ||
		w.Header().Get("Location") != "" ||
		w.Header().Get("Allow") != allow {
		t.Fatalf("got status=%d headers=%v body=%q, want %d %s allow=%q", w.Code, w.Header(), w.Body.String(), status, code, allow)
	}
	var body struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &body))
	if body.Status != status || body.Code != code {
		t.Fatalf("problem=%+v, want %d %s", body, status, code)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
