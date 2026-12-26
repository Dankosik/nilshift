//go:build integration && typescript

package integration_test

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"

	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/web"
)

func TestTypeScriptClient(t *testing.T) {
	site := newMailSite(t)
	api := site.serveProfile(t, mailapi.Mount())
	var invitations int
	for _, scenario := range []string{"two-intents", "lost-then-429", "lost-then-503"} {
		t.Run(scenario, func(t *testing.T) {
			testResendClient(t, site, api.Config.Handler, scenario)
			invitations++
		})
	}
	var ok bool
	check(t, site.Admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.invitations)=$1
		AND (SELECT count(*) FROM app.request_receipt)=$2 AND (SELECT count(*) FROM app.river_job)=$2
		AND (SELECT count(*) FROM app.mail_deliveries)=$2`, invitations, 2*invitations).Scan(&ok))
	if !ok {
		t.Fatal("expected only the original invitation and one resend per scenario")
	}
}

func testResendClient(t *testing.T, site *invitationSite, api http.Handler, scenario string) {
	token := site.issuer.Access(t, "admin", "new-session", "team-api")
	var mu sync.Mutex
	var keys []string
	var target string
	var lost struct {
		RequestID    string `json:"request_id"`
		InvitationID string `json:"invitation_id"`
	}
	transport := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/resends") {
			api.ServeHTTP(w, r)
			return
		}
		key, err := idempotency.Key(r.Header)
		mu.Lock()
		if len(keys) == 0 {
			target = r.RequestURI
		}
		keys = append(keys, key)
		attempt := len(keys)
		mu.Unlock()
		if err != nil || r.Method != http.MethodPost || r.RequestURI != target || r.ContentLength != 0 ||
			r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("resend must preserve the authenticated request without a body")
		}
		if scenario != "two-intents" && attempt == 1 {
			reply := httptest.NewRecorder()
			api.ServeHTTP(reply, r)
			if reply.Code != http.StatusAccepted || json.Unmarshal(reply.Body.Bytes(), &lost) != nil ||
				reply.Header().Get("Location") != collection+"/"+lost.InvitationID {
				t.Error("expected an acceptance before dropping the reply")
			}
			panic(http.ErrAbortHandler)
		}
		if attempt == 2 {
			switch scenario {
			case "lost-then-429":
				web.RateLimited(w)
				return
			case "lost-then-503":
				web.Problem(w, http.StatusServiceUnavailable)
				return
			}
		}
		api.ServeHTTP(w, r)
	}))
	transport.Start()

	cmd := exec.CommandContext(t.Context(), "node", "invite.ts", transport.URL, site.team, site.account, scenario)
	cmd.Dir = os.Getenv("TYPESCRIPT_DIR")
	cmd.Stdin = strings.NewReader(token)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	transport.Close()
	if err != nil {
		t.Fatalf("Invitations client: %v\n%s", err, stderr.String())
	}
	if len(keys) != 3 || keys[0] != keys[2] || (keys[0] != keys[1]) != (scenario == "two-intents") {
		t.Fatal("expected the original key on every recovery and a distinct key only for a new intent")
	}
	requestID := string(out)
	if scenario != "two-intents" && (requestID != lost.RequestID || target != collection+"/"+lost.InvitationID+"/resends") {
		t.Fatal("recovered acceptance differs from the lost response")
	}
	var ok bool
	check(t, site.Admin.QueryRow(t.Context(), `WITH receipts AS (
			SELECT idempotency_key, http_status, response FROM app.request_receipt
			WHERE tenant_id=$1 AND principal_id=$2 AND operation='invitations.resend'
		)
		SELECT NOT EXISTS (SELECT FROM receipts WHERE idempotency_key=$4 AND idempotency_key<>$3)
			AND count(*)=2 AND count(DISTINCT d.delivery_key)=2
		FROM receipts r
		JOIN app.invitations i ON i.id::text=r.response->>'invitation_id'
		JOIN app.mail_deliveries d ON d.source_id=i.id
			AND d.delivery_key IN ('invitation:'||i.id, 'invitation:resend:'||$5)
		JOIN app.river_job j ON j.kind='mail_send_v1' AND j.args->>'delivery_id'=d.delivery_id::text
		WHERE r.idempotency_key=$3 AND r.http_status=202 AND r.response->>'request_id'=$5
			AND '/v1/invitations/'||i.id||'/resends'=$6`,
		site.team, site.account, keys[0], keys[1], requestID, target).Scan(&ok))
	if !ok {
		t.Fatal("expected only the original resend key to link the acceptance to both mail deliveries and jobs")
	}
}
