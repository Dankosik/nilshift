//go:build integration

package probe_test

import (
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestInvitationEnqueueFailure(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	db := invitationAdmin(t)
	permissions := []string{"INSERT (email) ON app.invitations", "INSERT ON app.request_receipt", "INSERT (args) ON app.river_job"}
	var hasMail bool
	if err := db.QueryRow(t.Context(), "SELECT to_regclass('app.mail_deliveries') IS NOT NULL").Scan(&hasMail); err != nil {
		t.Fatal("cannot inspect delivery schema")
	}
	if hasMail {
		permissions = append(permissions, "INSERT (send_by) ON app.mail_deliveries")
	}
	for _, permission := range permissions {
		execSQL(t, db, "REVOKE "+permission+" FROM invitations_app")
		t.Cleanup(func() { execCleanupSQL(t, db, "GRANT "+permission+" TO invitations_app") })
		c.request(t.Context(), "/livez", "", "").expect(t, 200, "")
		c.request(t.Context(), "/readyz", "", "").expect(t, 503, "unavailable")
		c.request(t.Context(), invitationsPath, invitationKey, invitationEmail).expect(t, 503, "dependency_unavailable")
		assertSQL(t, db, `SELECT (SELECT count(*) FROM app.invitations)=1
			AND (SELECT count(*)=1 AND bool_and(idempotency_key=$1) FROM app.request_receipt)
			AND (SELECT count(*) FROM app.river_job)=1`, lostKey)
		if hasMail {
			assertSQL(t, db, `SELECT count(*)=1 FROM app.mail_deliveries`)
		}
		execSQL(t, db, "GRANT "+permission+" TO invitations_app")
		c.request(t.Context(), "/readyz", "", "").expect(t, 200, "")
	}
}

func TestInvitationIntakePaused(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	ctx := t.Context()
	id := receiptID(t, invitationAdmin(t), lostKey)
	c.request(ctx, invitationsPath, invitationKey, invitationEmail).expect(t, 503, "dependency_unavailable")
	c.request(ctx, invitationsPath+"/"+id+"/resends", rolloutKeyA, "").expect(t, 503, "dependency_unavailable")
	c.request(ctx, "/readyz", "", "").expect(t, 200, "")
}

func TestInvitationResend(t *testing.T) {
	c := invitationClient(t)
	ctx := t.Context()
	db := invitationAdmin(t)
	id := mustCreatedID(t, c.request(ctx, invitationsPath, lostKey, invitationEmail))
	path := invitationsPath + "/" + id + "/resends"
	execSQL(t, db, "REVOKE INSERT (args) ON app.river_job FROM invitations_app")
	c.request(ctx, path, invitationKey, "").expect(t, 503, "dependency_unavailable")
	assertSQL(t, db, `SELECT NOT EXISTS(TABLE app.invitation_resends)
		AND (SELECT count(*) FROM app.request_receipt)=1
		AND (SELECT count(*) FROM app.river_job)=1
		AND (SELECT count(*) FROM app.mail_deliveries)=1`)
	execSQL(t, db, "GRANT INSERT (args) ON app.river_job TO invitations_app")
	accepted := c.request(ctx, path, invitationKey, "")
	requestID := acceptedResend(t, db, id)
	accepted.expect(t, 202, fmt.Sprintf(`{"invitation_id":%q,"request_id":%q}`, id, requestID))
	assertSQL(t, db, `SELECT (SELECT count(*) FROM app.invitations)=1
		AND (SELECT count(*) FROM app.request_receipt)=2
		AND (SELECT count(*) FROM app.river_job)=2
		AND count(*)=2 AND bool_and(source_id=$1 AND delivery_key IN ($2,$3))
		FROM app.mail_deliveries`, id, "invitation:"+id, "invitation:resend:"+requestID)
}

func acceptedResend(t *testing.T, db *pgx.Conn, id string) string {
	t.Helper()
	var requestID string
	if err := db.QueryRow(t.Context(), `SELECT response->>'request_id' FROM app.request_receipt
		WHERE operation='invitations.resend' AND idempotency_key=$1 AND tenant_id=$2 AND principal_id=$3
			AND comparison_version=1 AND intent=to_jsonb($4::text) AND response_version=1 AND http_status=202
			AND response=jsonb_build_object('invitation_id',$4::text,'request_id',response->>'request_id')`,
		invitationKey, team, author, id).Scan(&requestID); err != nil {
		t.Fatal("missing v1 resend acceptance")
	}
	return requestID
}

func TestInvitationResendReplay(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	ctx := t.Context()
	db := invitationAdmin(t)
	id := receiptID(t, db, lostKey)
	requestID := acceptedResend(t, db, id)
	path := invitationsPath + "/" + id + "/resends"
	execSQL(t, db, "UPDATE app.team_members SET can_invite=false")
	c.request(ctx, path, invitationKey, "").expect(t, 403, "forbidden")
	execSQL(t, db, "UPDATE app.team_members SET can_invite=true")
	c.request(ctx, path, invitationKey, "").expect(t, 202, fmt.Sprintf(`{"invitation_id":%q,"request_id":%q}`, id, requestID))
}

func TestInvitationMailProvider(t *testing.T) {
	keyBytes, err := os.ReadFile("/mail/api_key")
	if err != nil {
		t.Fatal(err)
	}
	expectedKey := strings.TrimSpace(string(keyBytes))
	invitationID, err := os.ReadFile("/mail/invitation")
	if err != nil || len(invitationID) != 36 {
		t.Fatal("missing expected invitation")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:9444")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/emails" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+expectedKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		var message struct {
			To   []string `json:"to"`
			Text string   `json:"text"`
			HTML string   `json:"html"`
		}
		if key == "" || json.UnmarshalRead(r.Body, &message) != nil || len(message.To) != 1 || message.To[0] != invitationEmail ||
			!strings.Contains(message.Text, string(invitationID)) || !strings.Contains(message.HTML, string(invitationID)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		t.Log("accepted invitation mail")
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%q}`, "adopt-"+key)
	})
	t.Log("mail ready")
	t.Fatal(http.ServeTLS(listener, handler, "/mail/server.crt", "/mail/server.key"))
}
