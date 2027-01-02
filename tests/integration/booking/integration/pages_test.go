//go:build integration

package booking_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/pagination/cursor"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/booking/internal/access"
	"example.com/backend/tests/integration/booking/internal/api"
	"example.com/backend/tests/integration/booking/internal/handler"
	"example.com/backend/tests/integration/booking/internal/ownerapi"
	"example.com/backend/tests/integration/booking/internal/pages"
	"example.com/backend/tests/integration/booking/internal/svc"
)

func TestBookingReservationPages(t *testing.T) {
	o := newOffice(t, setupDatabase(t))
	request := func() *http.Request {
		r := get(t, reservations, nil)
		r.Header.Set("Authorization", "Bearer "+o.provider.Access(t, "employee", "device", "booking-api"))
		return r
	}
	t.Run("Admission", func(t *testing.T) {
		r := get(t, reservations, nil)
		r.Header.Set("Page-Size", "bad")
		w := serveRec(o.serve, r)
		assertProblem(t, w, 401, "unauthorized", "")
		if w.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatal("missing Bearer challenge")
		}
		for _, denied := range []string{
			o.provider.SignAccess(t, map[string]any{"sub": "employee", "scope": "booking.write"}),
			o.provider.Access(t, "inactive", "device", "booking-api"),
		} {
			r.Header.Set("Authorization", "Bearer "+denied)
			assertProblem(t, serveRec(o.serve, r), 403, "forbidden", "")
		}
	})
	t.Run("Inputs", func(t *testing.T) {
		for _, tc := range []struct {
			header string
			values []string
		}{
			{"Page-Size", []string{""}},
			{"Page-Size", []string{"1", "1"}},
			{"Page-Size", []string{"1, 1"}},
			{"Page-Size", []string{"0"}},
			{"Page-Size", []string{"-1"}},
			{"Page-Size", []string{"101"}},
			{"Page-Size", []string{"9223372036854775808"}},
			{"Page-Size", []string{"1.5"}},
			{"Page-Token", []string{""}},
			{"Page-Token", []string{"x", "y"}},
			{"Page-Token", []string{"x,y"}},
			{"Idempotency-Key", []string{""}},
		} {
			r := request()
			r.Header[tc.header] = tc.values
			assertProblem(t, serveRec(o.serve, r), 400, "invalid_request", "")
		}
		r := request()
		r.URL.RawQuery = "office=east"
		assertProblem(t, serveRec(o.serve, r), 400, "invalid_request", "")
		r = httptest.NewRequestWithContext(t.Context(), http.MethodGet, reservations, strings.NewReader("{}"))
		r.Header = request().Header
		assertProblem(t, serveRec(o.serve, r), 400, "invalid_request", "")
		for _, token := range []string{"damaged-private-position", strings.Repeat("A", 155)} {
			r := request()
			r.Header.Set("Page-Token", token)
			w := serveRec(o.serve, r)
			assertProblem(t, w, 400, "invalid_cursor", "")
			if strings.Contains(w.Body.String(), token) || !api.KnownProblemCode("invalid_cursor").Valid() {
				t.Fatal("unexpected public cursor problem")
			}
		}
	})
	read := func(size, token string, first, n int, more bool) string {
		t.Helper()
		r := request()
		if size != "" {
			r.Header.Set("Page-Size", size)
		}
		if token != "" {
			r.Header.Set("Page-Token", token)
		}
		w := expect(t, o.serve, r, http.StatusOK)
		if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Content-Type") != "application/json; charset=utf-8" {
			t.Fatal("expected a private JSON page")
		}
		var page ownerapi.ReservationPage
		check(t, json.Unmarshal(w.Body.Bytes(), &page, json.RejectUnknownMembers(true)))
		if page.Items == nil || len(page.Items) != n || (page.NextPageToken != nil) != more ||
			strings.Contains(w.Body.String(), `"next_page_token"`) != more {
			t.Fatalf("got %d items and continuation=%t, want %d and %t", len(page.Items), page.NextPageToken != nil, n, more)
		}
		for i, item := range page.Items {
			if item.ID != fmt.Sprintf("10000000-0000-0000-0000-%012d", first+i) || item.Room != fmt.Sprintf("R%03d", first+i) {
				t.Fatalf("wrong reservation at offset %d", i)
			}
		}
		if !more {
			return ""
		}
		if size == "100" {
			t.Logf("100 four-character rooms: %d bytes JSON, %d characters in continuation", w.Body.Len(), len(*page.NextPageToken))
		}
		if *page.NextPageToken == "" || len(*page.NextPageToken) > 154 {
			t.Fatal("continuation outside HTTP limits")
		}
		return *page.NextPageToken
	}
	read("", "", 1, 0, false)
	var account uuid.UUID
	check(t, o.owner.QueryRow(t.Context(), `WITH added AS (
		INSERT INTO reservations (reservation_id, customer_id, office, room, request_key)
		SELECT ('10000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid, account_id, 'west',
			'R' || lpad(i::text, 3, '0'), gen_random_uuid() FROM customers CROSS JOIN generate_series(1, 101) i
		WHERE subject = 'employee' RETURNING customer_id, room
	) UPDATE office_staff SET rooms = ARRAY(SELECT room FROM added)
		WHERE customer_id IN (SELECT customer_id FROM added) RETURNING customer_id`).Scan(&account))
	read("", "", 1, 20, true)
	read("1", "", 1, 1, true)
	next := read("100", "", 1, 100, true)
	read("2", next, 101, 1, false)
	read("1", next, 101, 1, false)

	codec, err := cursor.New[uuid.UUID, pages.Binding](pages.MaxTokenLength, o.key)
	check(t, err)
	binding := pages.Binding{
		Operation: "listReservations",
		Order:     "reservation_id:asc:v1",
		Account:   account,
		Office:    "west",
	}
	id, err := codec.Open(next, binding)
	check(t, err)
	if id.String() != "10000000-0000-0000-0000-000000000100" {
		t.Fatal("continuation skipped the last displayed position")
	}
	maxToken, err := codec.Issue(uuid.UUID{0: 255, 15: 255}, binding, time.Now().Add(time.Hour).Truncate(time.Second).Add(123456789))
	check(t, err)
	if len(maxToken) != 154 {
		t.Fatalf("full precision token length = %d", len(maxToken))
	}
	read("1", maxToken, 102, 0, false)

	t.Run("IssueFailure", func(t *testing.T) {
		store := svc.Reservations{Pool: o.owner}
		tooShort, err := cursor.New[uuid.UUID, pages.Binding](1, o.key)
		check(t, err)
		auth, err := bearer.Bearer(o.trust, identity.Profile{ClientID: "booking-web", Audience: "booking-api"}, access.ScopeRead)
		check(t, err)
		list, err := pages.NewReservations(store, tooShort)
		check(t, err)
		mux, err := bearer.Protect(handler.Routes(&svc.ServiceContext{
			Reservations: store,
			Customer:     func(context.Context) (uuid.UUID, error) { return account, nil },
		}, list)...)
		check(t, err)
		server, err := web.New(service.Server{ListenOn: "127.0.0.1:8080", MaxConcurrent: 1, TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096}, auth(mux))
		check(t, err)
		assertProblem(t, serveRec(server.ServeHTTP, request()), 500, "internal", "")
	})
}
