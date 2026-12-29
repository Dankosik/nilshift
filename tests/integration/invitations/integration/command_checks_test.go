//go:build integration

package integration_test

import (
	"net/http"
	"testing"

	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/internal/svc"
)

func TestInvitationCommandChecks(t *testing.T) {
	site := newSite(t)
	api := site.serveProfile(t, app.Mount(svc.NoDelivery))
	ready := func(want int) {
		t.Helper()
		if got := probe.Get(t.Context(), api.URL+"/readyz", 4096); got.Status != want || got.Err != nil {
			t.Fatalf("readiness = %d, %v, want %d", got.Status, got.Err, want)
		}
	}
	ready(http.StatusOK)
	before := site.App.Stat().AcquireCount()
	send(t, api, request(t, api, http.MethodGet, collection+"/missing", ""), 401, "unauthorized")
	if site.App.Stat().AcquireCount() != before {
		t.Fatal("unauthenticated request used the application pool")
	}
	id := create(t, api, site.signed(t, post(t, api, payload), "admin"))
	logs := captureLogs(t)
	site.exec(t, "REVOKE INSERT ON app.request_receipt FROM invitations_app")
	ready(http.StatusServiceUnavailable)
	assertPoolDiagnostic(t, logs.String(), "ready", "unavailable", "target", int(site.App.Config().MaxConns), 0)
	send(t, api, site.signed(t, request(t, api, http.MethodGet, collection+"/"+id, ""), "admin"), 200, "")
	site.exec(t, "GRANT INSERT ON app.request_receipt TO invitations_app")
	ready(http.StatusOK)
	site.exec(t, "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT")
	ready(http.StatusOK)
}
