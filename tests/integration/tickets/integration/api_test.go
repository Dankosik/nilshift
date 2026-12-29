//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/api"
	"example.com/backend/tests/integration/tickets/internal/app"
	"example.com/backend/tests/integration/tickets/internal/svc"
)

const (
	apiExports = "/v1/ticket-exports"
	apiKey     = `"019a0000-0000-7000-8000-000000000001"`
	apiClosed  = `{"format":"csv","filters":{"status":"closed"}}`
	apiOpen    = `{"format":"csv","filters":{"status":"open"}}`
	apiScopes  = "exports.read exports.create exports.download"
)

func TestTicketExportAPI(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	base, process := site.Start(t, tickettest.TenantID, true)
	create := site.Token(t, tickettest.Subject, "old", "exports.read exports.create")
	reader := site.Token(t, tickettest.Subject, "reader", "exports.read")
	collection := base + apiExports
	for _, tc := range []struct {
		token  string
		status int
		code   string
	}{
		{"", 401, "unauthorized"},
		{site.Token(t, tickettest.Subject, "no-read", "exports.create exports.download"), 403, "forbidden"},
		{site.Token(t, "unknown", "unknown", apiScopes), 403, "forbidden"},
		{reader, 403, "forbidden"},
	} {
		apiSend(t, site, apiRequest(t, collection, tc.token, "{"), tc.status, tc.code)
		apiSend(t, site, apiRequest(t, collection+"/bad/file", tc.token, ""), tc.status, tc.code)
	}
	_, err := site.Admin.Exec(t.Context(), "REVOKE SELECT ON app.ticket_users FROM tickets_app")
	tickettest.Check(t, err)
	apiSend(t, site, apiRequest(t, collection, reader, apiClosed, apiKey), 403, "forbidden")
	apiSend(t, site, apiRequest(t, collection+"/bad/file", reader, ""), 403, "forbidden")
	apiSend(t, site, apiRequest(t, collection, create, apiClosed, apiKey), 503, "dependency_unavailable")
	_, err = site.Admin.Exec(t.Context(), "GRANT SELECT ON app.ticket_users TO tickets_app")
	tickettest.Check(t, err)
	for _, keys := range [][]string{nil, {strings.Trim(apiKey, `"`)}, {`"00000000-0000-0000-0000-000000000000"`}, {apiKey, apiKey}} {
		apiSend(t, site, apiRequest(t, collection, create, apiClosed, keys...), 400, "invalid_request")
	}
	for _, body := range []string{
		`{}`, `null`, `{"format":"csv","filters":null}`, `{"format":"pdf","filters":{"status":"closed"}}`,
		`{"format":"csv","filters":{"status":"all"}}`, `{"format":"csv","filters":{"status":"open","tenant":"other"}}`,
		`{"format":"csv","filters":{"status":"open","status":"closed"}}`,
		`{"Format":"csv","filters":{"status":"closed"}}`, apiClosed + apiClosed,
	} {
		apiSend(t, site, apiRequest(t, collection, create, body, apiKey), 400, "invalid_request")
	}
	apiSend(t, site, apiRequest(t, collection+"?tenant=other", create, apiClosed, apiKey), 400, "invalid_request")
	apiSend(t, site, apiRequest(t, collection, create, apiClosed+strings.Repeat(" ", 512), apiKey), 413, "too_large")
	receipt := apiSend(t, site, apiRequest(t, collection, create, apiClosed, apiKey), 202, "")
	id := apiReceipt(t, receipt)
	location := receipt.Header.Get("Location")
	got := apiSend(t, site, apiRequest(t, base+location, reader, ""), 200, "")
	if got.Header.Get("Retry-After") != "1" || string(got.Body) != `{"status":"pending"}` {
		t.Fatalf("unexpected pending state: %v %s", got.Header, got.Body)
	}
	token := site.Token(t, tickettest.Subject, "new", apiScopes)
	apiSend(t, site, apiRequest(t, base+location+"/file", token, ""), 409, "conflict")
	for _, path := range []string{location, location + "/file"} {
		apiSend(t, site, apiRequest(t, base+path+"?x=1", token, ""), 400, "invalid_request")
		apiSend(t, site, apiRequest(t, base+path, token, "", apiKey), 400, "invalid_request")
		req := apiRequest(t, base+path, token, "{}")
		req.Method = http.MethodGet
		apiSend(t, site, req, 400, "invalid_request")
	}
	apiSend(t, site, apiRequest(t, collection+"/00000000-0000-0000-0000-000000000000", token, ""), 400, "invalid_request")
	apiSend(t, site, apiRequest(t, collection+"/bad/file", token, ""), 400, "invalid_request")
	testFailedExport(t, site, collection, token)
	_, err = site.Admin.Exec(t.Context(), `UPDATE app.export_runs SET
		status='succeeded', snapshot_at=created_at, finalized_at=statement_timestamp(),
		expires_at=statement_timestamp()+interval '24 hours', result_bytes=$2, size_bytes=octet_length($2::bytea)
		WHERE export_id=$1`, id, []byte(tickettest.ClosedCSV))
	tickettest.Check(t, err)
	tickettest.Check(t, process.Stop())
	base, _ = site.Start(t, tickettest.TenantID, false)
	replay := apiSend(t, site, apiRequest(t, base+apiExports, token, apiClosed, apiKey), 202, "")
	if apiReceipt(t, replay) != id || !bytes.Equal(receipt.Body, replay.Body) || receipt.Header.Get("Retry-After") != replay.Header.Get("Retry-After") {
		t.Fatal("lost original receipt after restart")
	}
	apiSend(t, site, apiRequest(t, base+apiExports, token, apiOpen, apiKey), 422, "idempotency_payload_mismatch")
	apiSend(t, site, apiRequest(t, base+apiExports, token, apiClosed, `"019a0000-0000-7000-8000-000000000003"`), 503, "unavailable")
	var unchanged bool
	tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT
		(SELECT count(*) FROM app.request_receipt)=2 AND (SELECT count(*) FROM app.river_job)=2
		AND (SELECT count(*) FROM app.export_runs)=2`).Scan(&unchanged))
	if !unchanged {
		t.Fatal("replay or refused key saved additional work")
	}
	testExportOwners(t, site, base, token, location)
	readOnly := checkExport(t, site, base, reader, id, "available", "")
	apiSend(t, site, apiRequest(t, base+location+"/file", reader, ""), 403, "forbidden")
	full := checkExport(t, site, base, token, id, "available", location+"/file")
	file := base + location + "/file"
	checkCSV(t, apiSend(t, site, apiRequest(t, file, token, ""), 200, ""))
	testInterruptedDownload(t, site, token, id)
	testReadFailure(t, site, base, token, id, full)
	testRevocation(t, site, base, token, location)
	if !bytes.Equal(readOnly.Body, checkExport(t, site, base, reader, id, "available", "").Body) {
		t.Fatal("access change rewrote result metadata")
	}
	tickettest.Expire(t, site.Admin, id)
	checkExport(t, site, base, token, id, "expired", "")
	apiSend(t, site, apiRequest(t, file, token, ""), 410, "gone")
	apiSend(t, site, apiRequest(t, file, reader, ""), 403, "forbidden")
	testRevocation(t, site, base, token, location)
	tag, err := site.Admin.Exec(t.Context(), `UPDATE app.export_runs SET cleaned_at=clock_timestamp(), result_bytes=NULL
		WHERE export_id=$1 AND result_bytes IS NOT NULL`, id)
	tickettest.Check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected expired bytes to survive until cleanup")
	}
	checkExport(t, site, base, token, id, "expired", "")
	apiSend(t, site, apiRequest(t, file, token, ""), 410, "gone")
}

func testFailedExport(t *testing.T, site *apiFixture, collection, token string) {
	t.Helper()
	receipt := apiSend(t, site, apiRequest(t, collection, token, apiOpen, `"019a0000-0000-7000-8000-000000000002"`), 202, "")
	id := apiReceipt(t, receipt)
	_, err := site.Admin.Exec(t.Context(), `UPDATE app.export_runs SET status='failed',
		finalized_at=clock_timestamp(), failure_code='attempts_exhausted' WHERE export_id=$1`, id)
	tickettest.Check(t, err)
	got := apiSend(t, site, apiRequest(t, collection+"/"+id, token, ""), 200, "")
	var failed api.FailedTicketExport
	tickettest.Check(t, json.Unmarshal(got.Body, &failed, json.RejectUnknownMembers(true)))
	if failed.Status != api.Failed || failed.FailureCode != api.AttemptsExhausted || got.Header.Get("Retry-After") != "" {
		t.Fatalf("unexpected failure: %v %s", got.Header, got.Body)
	}
	apiSend(t, site, apiRequest(t, collection+"/"+id+"/file", token, ""), 409, "conflict")
}

func testExportOwners(t *testing.T, site *apiFixture, base, token, location string) {
	t.Helper()
	other := site.Token(t, tickettest.OtherSubject, "other", apiScopes)
	tenant, _ := site.Start(t, tickettest.OtherTenantID, true)
	foreign := *site
	foreign.useIssuer(t, tickettest.OtherIssuer)
	issuer, _ := foreign.Start(t, tickettest.TenantID, true)
	foreignToken := foreign.Token(t, tickettest.Subject, "other", apiScopes)
	for _, tc := range []struct{ base, token, path string }{
		{base, other, location},
		{tenant, token, location},
		{issuer, foreignToken, location},
		{base, token, apiExports + "/019a0000-0000-7000-8000-000000000099"},
	} {
		apiSend(t, site, apiRequest(t, tc.base+tc.path, tc.token, ""), 404, "not_found")
		apiSend(t, site, apiRequest(t, tc.base+tc.path+"/file", tc.token, ""), 404, "not_found")
	}
	apiSend(t, site, apiRequest(t, base+location, foreignToken, ""), 401, "unauthorized")
	for _, tc := range []struct{ base, token string }{{tenant, token}, {issuer, foreignToken}} {
		receipt := apiSend(t, site, apiRequest(t, tc.base+apiExports, tc.token, apiClosed, apiKey), 202, "")
		if apiExports+"/"+apiReceipt(t, receipt) == location {
			t.Fatal("same key leaked the original receipt")
		}
	}
}

type interruptedCSV struct {
	http.ResponseWriter
	writes int
	pool   *pgxpool.Pool
	leased int32
}

func (w *interruptedCSV) Write(p []byte) (int, error) {
	w.writes++
	w.leased = w.pool.Stat().AcquiredConns()
	n, err := w.ResponseWriter.Write(p[:min(1, len(p))])
	return n, errors.Join(err, io.ErrClosedPipe)
}

func testInterruptedDownload(t *testing.T, site *apiFixture, token, id string) {
	t.Helper()
	cfg := site.Config
	cfg.TenantID = tickettest.TenantID
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "tickets", cfg.Postgres)
	tickettest.Check(t, err)
	defer pool.Close()
	trust, err := identity.OpenTrust(cfg.Identity.TrustSource)
	tickettest.Check(t, err)
	defer trust.Close()
	auth, err := identity.Bearer(trust, cfg.Identity.Profile, app.ReadScope)
	tickettest.Check(t, err)
	mux := http.NewServeMux()
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		api, err := app.Mount(pool, cfg, life)
		if err != nil {
			return err
		}
		return identity.Protect(mux, api.Routes...)
	})
	tickettest.Check(t, err)
	defer func() { tickettest.Check(t, resources.Close(ctx)) }()
	tickettest.Check(t, resources.CheckAccess(ctx))
	handler := auth(mux)
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		broken := &interruptedCSV{ResponseWriter: w, pool: pool}
		handler.ServeHTTP(broken, r)
		if broken.leased != 0 {
			t.Errorf("held %d database connections during CSV transfer", broken.leased)
		}
		if broken.writes != 1 || broken.Header().Get("Content-Type") != "text/csv; charset=utf-8" {
			t.Errorf("short CSV write followed by another response: %d writes %v", broken.writes, broken.Header())
		}
	}))
	server.StartTLS()
	resp, err := server.Client().Do(apiRequest(t, server.URL+apiExports+"/"+id+"/file", token, "").WithContext(ctx))
	tickettest.Check(t, err)
	body, err := io.ReadAll(resp.Body)
	tickettest.Check(t, resp.Body.Close())
	if !errors.Is(err, io.ErrUnexpectedEOF) || string(body) != tickettest.ClosedCSV[:1] {
		t.Fatalf("expected a truncated download, got %q with %v", body, err)
	}
	service := svc.Service{Pool: pool}
	actor, err := service.Authorize(t.Context(), cfg.TenantID, site.Issuer, tickettest.Subject)
	tickettest.Check(t, err)
	_, err = site.Admin.Exec(t.Context(), `UPDATE app.ticket_members SET can_export=false
		WHERE tenant_id=$1 AND user_id=$2`, actor.TenantID, actor.UserID)
	tickettest.Check(t, err)
	if _, err := service.GetExport(t.Context(), actor, id); !errors.Is(err, svc.ErrForbidden) {
		t.Fatalf("previously authorized actor read revoked metadata: %v", err)
	}
	if _, err := service.File(t.Context(), actor, id); !errors.Is(err, svc.ErrForbidden) {
		t.Fatalf("previously authorized actor read revoked bytes: %v", err)
	}
	_, err = site.Admin.Exec(t.Context(), `UPDATE app.ticket_members SET can_export=true
		WHERE tenant_id=$1 AND user_id=$2`, actor.TenantID, actor.UserID)
	tickettest.Check(t, err)
}

func checkExport(t *testing.T, site *apiFixture, base, token, id, availability, path string) probe.HTTPResult {
	t.Helper()
	got := apiSend(t, site, apiRequest(t, base+apiExports+"/"+id, token, ""), 200, "")
	var status api.SucceededTicketExport
	tickettest.Check(t, json.Unmarshal(got.Body, &status, json.RejectUnknownMembers(true)))
	var snapshot, finalized, expires time.Time
	tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT snapshot_at, finalized_at, expires_at
		FROM app.export_runs WHERE export_id=$1`, id).Scan(&snapshot, &finalized, &expires))
	if status.Status != api.Succeeded || got.Header.Get("Retry-After") != "" ||
		!status.SnapshotAt.Equal(snapshot) || !status.FinalizedAt.Equal(finalized) || !status.Result.ExpiresAt.Equal(expires) ||
		string(status.Result.Availability) != availability || got.Media != "application/json" {
		t.Fatalf("unexpected %s status: %v %s", availability, got.Header, got.Body)
	}
	if path == "" && bytes.Contains(got.Body, []byte("download_path")) ||
		path != "" && (status.Result.DownloadPath == nil || *status.Result.DownloadPath != path) {
		t.Fatalf("expected download path %q, got %s", path, got.Body)
	}
	return got
}

func checkCSV(t *testing.T, got probe.HTTPResult) {
	t.Helper()
	if got.Header.Get("Content-Type") != "text/csv; charset=utf-8" ||
		got.Header.Get("Content-Disposition") != `attachment; filename="tickets.csv"` ||
		got.Header.Get("Content-Length") != strconv.Itoa(len(tickettest.ClosedCSV)) ||
		string(got.Body) != tickettest.ClosedCSV {
		t.Fatalf("unexpected CSV: %v %q", got.Header, got.Body)
	}
}

func testReadFailure(t *testing.T, site *apiFixture, base, token, id string, full probe.HTTPResult) {
	t.Helper()
	_, err := site.Admin.Exec(t.Context(), `REVOKE SELECT ON app.export_runs FROM tickets_app;
		GRANT SELECT (tenant_id,user_id,export_id,status,failure_code,snapshot_at,finalized_at,expires_at,cleaned_at)
		ON app.export_runs TO tickets_app`)
	tickettest.Check(t, err)
	path := apiExports + "/" + id
	if !bytes.Equal(full.Body, checkExport(t, site, base, token, id, "available", path+"/file").Body) {
		t.Fatal("metadata read depends on CSV bytes")
	}
	apiSend(t, site, apiRequest(t, base+path+"/file", token, ""), 503, "dependency_unavailable")
	ready := probe.SendWith(site.Client, apiRequest(t, base+"/readyz", "", ""), 4096)
	if ready.Err != nil || ready.Status != 503 {
		t.Fatal("readiness hid missing database privileges")
	}
	_, err = site.Admin.Exec(t.Context(), "GRANT SELECT ON app.export_runs TO tickets_app")
	tickettest.Check(t, err)
	checkCSV(t, apiSend(t, site, apiRequest(t, base+path+"/file", token, ""), 200, ""))
}

func testRevocation(t *testing.T, site *apiFixture, base, token, location string) {
	t.Helper()
	for _, active := range []bool{false, true} {
		_, err := site.Admin.Exec(t.Context(), `UPDATE app.ticket_members SET active=$3,can_export=NOT $3
			WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.UserID, active)
		tickettest.Check(t, err)
		for _, body := range []string{apiClosed, apiOpen, "{"} {
			apiSend(t, site, apiRequest(t, base+apiExports, token, body, apiKey), 403, "forbidden")
		}
		apiSend(t, site, apiRequest(t, base+location, token, ""), 403, "forbidden")
		apiSend(t, site, apiRequest(t, base+location+"/file", token, ""), 403, "forbidden")
	}
	_, err := site.Admin.Exec(t.Context(), `UPDATE app.ticket_members SET active=true,can_export=true
		WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.UserID)
	tickettest.Check(t, err)
}
