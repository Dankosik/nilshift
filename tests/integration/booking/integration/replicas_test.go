//go:build integration

package booking_test

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/cursor"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/booking/internal/api"
	"example.com/backend/tests/integration/booking/internal/ownerapi"
	"example.com/backend/tests/integration/booking/internal/pages"
	"example.com/backend/tests/integration/booking/internal/svc"
)

type reservationSet struct {
	owner   *pgx.Conn
	account uuid.UUID
	bearer  func(string, string) string
	replica func(...string) http.Handler
}

func TestReservationReplicas(t *testing.T) {
	set := newReservationSet(t)
	k1, raw1 := cursorKey(t)
	k2, raw2 := cursorKey(t)
	private := []string{"private-", "room-", "00000000-0000-4000-8000-00000000000", set.account.String(), k1, k2}
	for _, key := range [][]byte{raw1, raw2} {
		private = append(private, string(key), hex.EncodeToString(key), base64.StdEncoding.EncodeToString(key))
	}
	var diagnostics strings.Builder
	verify := observeReservationReads(t)

	first := httptest.NewServer(set.replica(k1, k2))
	defer first.Close()
	second := httptest.NewServer(set.replica(k2, k1))
	defer second.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	employee := set.bearer("employee", "original")
	renewed := set.bearer("employee", "renewed")
	read := func(server *httptest.Server, method, path, bearer, size, token string, status int, code string) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, http.NoBody)
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+bearer)
		private = append(private, bearer)
		if size != "" {
			req.Header.Set("Page-Size", size)
		}
		if token != "" {
			req.Header.Set("Page-Token", token)
			private = append(private, token)
		}
		resp, err := client.Do(req)
		check(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		check(t, err)
		fmt.Fprint(&diagnostics, resp.Header)
		if resp.StatusCode != status || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s status %d, want private %d", method, resp.StatusCode, status)
		}
		if method == http.MethodHead && len(body) != 0 {
			t.Fatal("HEAD returned a body")
		}
		if status != 200 {
			diagnostics.Write(body)
			var problem api.Problem
			check(t, json.Unmarshal(body, &problem, json.RejectUnknownMembers(true)))
			if int(problem.Status) != status || problem.Code != code || resp.Header.Get("Content-Type") != "application/problem+json" {
				t.Fatalf("expected problem %d %s", status, code)
			}
			if status == 401 && resp.Header.Get("WWW-Authenticate") != `Bearer error="invalid_token"` {
				t.Fatal("missing Bearer challenge")
			}
		}
		return body
	}
	page := func(server *httptest.Server, bearer, size, token, want string, more bool) string {
		t.Helper()
		body := read(server, "GET", reservations, bearer, size, token, 200, "")
		var got ownerapi.ReservationPage
		check(t, json.Unmarshal(body, &got, json.RejectUnknownMembers(true)))
		if got.Items == nil || len(got.Items) != len(want) || (got.NextPageToken != nil) != more {
			t.Fatalf("expected %q (more=%t), got %d rows (more=%t)", want, more, len(got.Items), got.NextPageToken != nil)
		}
		for i, row := range got.Items {
			label := want[i : i+1]
			if row.ID != "00000000-0000-4000-8000-00000000000"+strings.ToLower(label) || row.Room != "room-"+label {
				t.Fatalf("expected reservation %s at offset %d", label, i)
			}
		}
		if !more {
			return ""
		}
		if *got.NextPageToken == "" {
			t.Fatal("missing continuation")
		}
		private = append(private, *got.NextPageToken)
		return *got.NextPageToken
	}

	var next string
	for _, label := range "ABCDEF" {
		next = page(first, employee, "1", next, string(label), label != 'F')
	}
	afterB := page(first, employee, "2", "", "AB", true)
	afterD := page(second, renewed, "2", afterB, "CD", true)
	page(first, renewed, "2", afterD, "EF", false)
	read(second, "HEAD", reservations, renewed, "2", afterB, 200, "")

	issuer, err := cursor.New[uuid.UUID, pages.Binding](pages.MaxTokenLength, raw1)
	check(t, err)
	binding := pages.For(svc.Staff{ID: set.account, Office: "private-west"})
	now := time.Now()
	position := uuid.MustParse("00000000-0000-4000-8000-00000000000b")
	expired, err := issuer.Issue(position, binding, now)
	check(t, err)
	fresh, err := issuer.Issue(position, binding, now.Add(time.Minute))
	check(t, err)
	read(second, "GET", reservations, renewed, "2", expired, 400, "invalid_cursor")
	page(second, renewed, "2", fresh, "CD", true)
	retired := httptest.NewServer(set.replica(k2))
	defer retired.Close()
	read(retired, "GET", reservations, employee, "2", afterB, 400, "invalid_cursor")
	page(retired, employee, "2", afterD, "EF", false)

	peer := set.bearer("peer", "other")
	read(second, "GET", reservations, peer, "2", afterB, 400, "invalid_cursor")
	page(second, peer, "2", "", "9", false)
	read(second, "GET", reservations, set.bearer("inactive", "inactive"), "2", afterB, 403, "forbidden")
	read(second, "GET", reservations, "invalid-credential-marker", "2", afterB, 401, "unauthorized")

	card := reservations + "/00000000-0000-4000-8000-00000000000d"
	var opened api.Reservation
	check(t, json.Unmarshal(read(first, "GET", card, employee, "", "", 200, ""), &opened))
	if reservations+"/"+opened.ID != card || opened.Room != "room-D" {
		t.Fatal("wrong reservation card")
	}
	_, err = set.owner.Exec(t.Context(), `DELETE FROM reservations WHERE room = 'room-B';
		UPDATE office_staff SET rooms = array_remove(rooms, 'room-D'), manages = '{}'`)
	check(t, err)
	read(second, "GET", card, employee, "", "", 404, "not_found")
	afterE := page(second, renewed, "2", afterB, "CE", true)
	page(first, employee, "2", afterE, "F", false)
	_, err = set.owner.Exec(t.Context(), "DELETE FROM reservations WHERE room = 'room-F'")
	check(t, err)
	page(first, employee, "2", afterE, "", false)

	_, err = set.owner.Exec(t.Context(), "UPDATE office_staff SET office = 'private-east' WHERE customer_id = $1", set.account)
	check(t, err)
	read(first, "GET", reservations, employee, "2", afterB, 400, "invalid_cursor")
	page(first, employee, "2", "", "", false)
	verify(diagnostics.String(), private)
}

func observeReservationReads(t *testing.T) func(string, []string) {
	t.Helper()
	var logs probe.SyncBuffer
	previousLog := slog.Default()
	slog.SetDefault(correlation.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(previousLog) })
	recorder := oteltest.RecordSpans(t)
	return func(errors string, private []string) {
		t.Helper()
		var spans strings.Builder
		for _, span := range recorder.Ended() {
			fmt.Fprint(&spans, span.Name(), span.Attributes(), span.Status(), span.Events(), span.Links())
		}
		for signal, data := range map[string]string{"logs": logs.String(), "spans": spans.String(), "responses": errors} {
			if !strings.Contains(data, "invalid_cursor") {
				t.Errorf("missing cursor refusal in %s", signal)
			}
			for _, value := range private {
				if strings.Contains(data, value) {
					t.Fatalf("private reservation data in %s", signal)
				}
			}
		}
		t.Logf("%d HTTP logs and %d spans collected", strings.Count(logs.String(), "http request"), len(recorder.Ended()))
	}
}

func newReservationSet(t *testing.T) reservationSet {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "booking", "app")
	owner, err := pgx.Connect(t.Context(), cluster.DSN("booking_migrator"))
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := cleanupContext(t)
		defer cancel()
		check(t, owner.Close(ctx))
	})
	p, trust := issuer(t)
	var account uuid.UUID
	check(t, owner.QueryRow(t.Context(), `WITH people AS (
		INSERT INTO customers (issuer, subject)
		SELECT $1, name FROM unnest('{private-employee,private-peer,private-inactive}'::text[]) name
		RETURNING account_id, subject
	), staff AS (
		INSERT INTO office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'private-west', '{room-A,room-B,room-C,room-D,room-E,room-F,room-9}', '{room-D}'
		FROM people WHERE subject <> 'private-inactive'
	) SELECT account_id FROM people WHERE subject = 'private-employee'`, p.Issuer).Scan(&account))
	_, err = owner.Exec(t.Context(), `INSERT INTO reservations (reservation_id, customer_id, office, room, request_key)
		SELECT ('00000000-0000-4000-8000-00000000000' || lower(label))::uuid,
			account_id, 'private-west', 'room-' || label, gen_random_uuid()
		FROM customers CROSS JOIN unnest('{A,B,C,D,E,F,9}'::text[]) label
		WHERE subject = CASE WHEN label = '9' THEN 'private-peer' ELSE 'private-employee' END`)
	check(t, err)
	return reservationSet{
		owner: owner, account: account,
		bearer: func(subject, session string) string {
			return p.Access(t, "private-"+subject, session, "booking-api")
		},
		replica: func(keys ...string) http.Handler {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			pool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
			check(t, err)
			t.Cleanup(pool.Close)
			server, err := newProtectedAPI(t, pool, trust, keys...)
			check(t, err)
			return server
		},
	}
}
