//go:build integration

package integration_test

import (
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/tickettest"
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
		{site.Token(t, tickettest.Subject, "no-read", "exports.create"), 403, "forbidden"},
		{site.Token(t, "unknown", "unknown", apiScopes), 403, "forbidden"},
		{reader, 403, "forbidden"},
	} {
		apiSend(t, site, apiRequest(t, collection, tc.token, "{"), tc.status, tc.code)
		apiSend(t, site, apiRequest(t, collection+"/bad/file", tc.token, ""), tc.status, tc.code)
	}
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
	tickettest.Check(t, process.Stop())
	base, _ = site.Start(t, tickettest.TenantID, false)
	replay := apiSend(t, site, apiRequest(t, base+apiExports, token, apiClosed, apiKey), 202, "")
	if apiReceipt(t, replay) != id {
		t.Fatal("lost original receipt after restart")
	}
}
