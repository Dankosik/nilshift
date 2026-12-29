//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"uuid"

	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/attachments/internal/api"
)

const file = `{"filename":"fixture.txt","size":3,"sha256":"ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0="}`

func TestUploadIntent(t *testing.T) {
	s := newSite(t)
	r := s.start(t)
	for _, tc := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"validation", r.invalidRequests},
		{"access", r.scopes},
		{"lost reply", r.lostReply},
		{"receipt format", r.receiptFormat},
		{"concurrent", r.concurrent},
		{"lock timeout", r.lockTimeout},
		{"revocation", r.revoke},
		{"author grants", r.authorGrants},
	} {
		t.Run(tc.name, tc.run)
		s.exec(t, "TRUNCATE app.attachment_upload,app.request_receipt")
	}
	key := uuid.New().String()
	large := strings.Replace(file, `"size":3`, `"size":1048576`, 1)
	res := r.send(t, r.post(t, "author", s.ticket, key, large), 201, "")
	var created api.Created
	check(t, json.Unmarshal(res.Body, &created, json.RejectUnknownMembers(true)))
	path := "/v1/uploads/" + created.UploadID
	if !strict.ValidUUID(created.UploadID) || created.ExpiresAt.IsZero() || created.UploadPath != path+"/content" || res.Header.Get("Location") != path {
		t.Fatalf("invalid creation: %s", res.Body)
	}
	check(t, r.Stop())
	s.config.AcceptUploads = new(false)
	s.config.NewUploadBytes = 512
	r = s.start(t)
	status := r.send(t, r.request(t, "author", http.MethodGet, path, ""), 200, "")
	var upload api.UploadStatus
	check(t, json.Unmarshal(status.Body, &upload, json.RejectUnknownMembers(true)))
	if upload.State != "open" || upload.UploadID != created.UploadID || !upload.ExpiresAt.Equal(created.ExpiresAt) {
		t.Fatalf("status: %s", status.Body)
	}
	replay := r.send(t, r.post(t, "author", s.ticket, key, large), 201, "")
	if string(replay.Body) != string(res.Body) {
		t.Fatal("replay changed response")
	}
	next := uuid.New().String()
	r.send(t, r.post(t, "author", s.ticket, next, file), 503, "unavailable")
	r.send(t, r.post(t, "author", s.ticket, key, file), 422, "idempotency_payload_mismatch")
	r.send(t, r.post(t, "author", s.second, key, large), 422, "idempotency_payload_mismatch")
	s.count(t, 1)
	s.exec(t, `UPDATE app.ticket_member SET active=false WHERE tenant_id=$1 AND ticket_id=$2 AND role='author'`, s.tenant, s.ticket)
	r.send(t, r.request(t, "author", http.MethodGet, path, ""), 404, "not_found")
	r.send(t, r.post(t, "author", s.ticket, key, large), 404, "not_found")
	r.send(t, r.post(t, "author", s.second, key, file), 404, "not_found")
	check(t, r.Stop())
	logs := r.Output()
	if strings.Count(logs, `"cause":"admission_closed"`) != 1 || !strings.Contains(logs, `"op_outcome":"denied"`) || strings.Contains(logs, `"op_outcome":"aborted"`) {
		t.Fatal("paused upload should produce one database admission refusal and no aborted command")
	}
	s.config.AcceptUploads = new(true)
	r = s.start(t)
	r.send(t, r.post(t, "author", s.second, next, large), 413, "too_large")
	r.send(t, r.post(t, "author", s.second, next, file), 201, "")
	s.count(t, 2)
}

func (r *replica) authorGrants(t *testing.T) {
	ready := func(want int) {
		t.Helper()
		got := probe.SendWith(r.client, r.request(t, "", http.MethodGet, "/readyz", ""), 4096)
		check(t, got.Err)
		if got.Status != want {
			t.Errorf("readiness returned %d, want %d", got.Status, want)
		}
	}
	key := uuid.New().String()
	r.exec(t, "REVOKE SELECT (issuer) ON app.account FROM attachments_app")
	ready(503)
	r.send(t, r.post(t, "author", r.ticket, key, file), 503, "dependency_unavailable")
	r.exec(t, "GRANT SELECT (issuer) ON app.account TO attachments_app")
	ready(200)
	r.exec(t, "ALTER TABLE app.account ADD COLUMN email text")
	defer r.exec(t, "ALTER TABLE app.account DROP COLUMN email")
	ready(200)
	r.send(t, r.post(t, "author", r.ticket, key, file), 201, "")
}

func (r *replica) receiptFormat(t *testing.T) {
	key := uuid.New().String()
	create := func(status int, code string) {
		r.send(t, r.post(t, "author", r.ticket, key, file), status, code)
	}
	create(201, "")
	var v1 bool
	check(t, r.admin.QueryRow(t.Context(), `SELECT comparison_version=1 AND response_version=1
 FROM app.request_receipt WHERE idempotency_key=$1`, key).Scan(&v1))
	if !v1 {
		t.Fatal("expected V1 intent and response")
	}
	r.exec(t, "UPDATE app.request_receipt SET comparison_version=2 WHERE idempotency_key=$1", key)
	create(500, "outcome_unknown")
	r.exec(t, "UPDATE app.request_receipt SET comparison_version=1,response_version=2 WHERE idempotency_key=$1", key)
	create(500, "outcome_unknown")
	r.exec(t, "UPDATE app.request_receipt SET response_version=1 WHERE idempotency_key=$1", key)
	create(201, "")
	r.exec(t, `UPDATE app.request_receipt SET intent=jsonb_set(intent,'{file,size}','42')
 WHERE idempotency_key=$1`, key)
	create(500, "outcome_unknown")
	r.exec(t, `UPDATE app.request_receipt SET intent=jsonb_set(intent,'{file,size}','3')
 WHERE idempotency_key=$1`, key)
	create(201, "")
	r.exec(t, `UPDATE app.request_receipt SET response=jsonb_set(response,'{uploadPath}','"/unexpected"')
 WHERE idempotency_key=$1`, key)
	create(500, "outcome_unknown")
	r.count(t, 1)
}

func (s *site) count(t *testing.T, want int) {
	t.Helper()
	var uploads, receipts int
	check(t, s.admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.attachment_upload),
	(SELECT count(*) FROM app.request_receipt)`).Scan(&uploads, &receipts))
	if uploads != want || receipts != want {
		t.Fatalf("uploads=%d receipts=%d want %d", uploads, receipts, want)
	}
}
