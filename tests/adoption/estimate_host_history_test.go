//go:build integration

package adoption_test

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

const originalApproval = "/approvals/original"

func TestEstimateHistoryBindings(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	const profile = "tests/adoption/testdata/estimates/estimatehttp/internal/history"
	const template = "dev/generate/bearer.tmpl"
	stage := t.TempDir()
	write(t, filepath.Join(stage, template), read(t, filepath.Join(root, template)))
	service := filepath.Join(stage, profile)
	check(t, os.CopyFS(service+"/api", os.DirFS(filepath.Join(root, profile, "api"))))
	regenerateOpenAPI(t, root, service)
	if !bytes.Equal(read(t, service+"/api.gen.go"), read(t, filepath.Join(root, profile, "api.gen.go"))) {
		t.Fatal("regenerate the estimate history bindings from OpenAPI")
	}
}

func TestEstimateHistoryRollout(t *testing.T) {
	previous := archivedManagedEstimates(t)
	current := copyEstimates(t, "v3")
	cluster, db := startEstimates(t, previous)
	seedEstimate(t, cluster, estimateID)
	control := db.MigratorConn(t)
	old := startEstimateHost(t, buildEstimateHost(t, previous, "api"), cluster)
	until := time.Now().Add(24 * time.Hour)
	lost := loseEstimateApproval(t, old.base)
	first := probe.HTTPResult{Status: lost.StatusCode, Body: lost.Body}
	pending := approvalSnapshot(t, control, estimateID, estimateKey, first, 1)
	_, err := control.Exec(t.Context(), "UPDATE app.estimate_access SET can_manage=true WHERE employee_id=$1", estimateManager)
	check(t, err)
	const revision = `{"estimate_id":"` + estimateID + `","revision":3,"amount_minor":61000}`
	reviseKey := uuid.NewV7().String()
	changed := estimateRequest(t, old.base, "manager", "/revisions", reviseKey, revision, 201, "false")
	t.Logf("V2 lost 201, approval=%d job=%d, revision advanced before upgrade", pending.number, pending.job)

	postgrestest.PSQL(t, cluster.Container, "estimates", string(read(t, current+"/deploy/history.sql")))
	for _, want := range []string{"applied=1", "applied=0"} {
		expectEstimateMigration(t, cluster.Migration(t, current, "estimates"), want)
	}
	estimateRequest(t, old.base, "employee", originalApproval, estimateKey, "", 404, "")
	old.stop(t)
	api := startEstimateHost(t, buildEstimateHost(t, current, "api"), cluster)
	host := startEstimateHost(t, buildEstimateHost(t, current, "host"), cluster)
	bases := []string{api.base, host.base}
	for _, base := range bases {
		checkHistoryInput(t, base)
		estimateRequest(t, base, "employee", originalApproval, estimateKey, "", 403, "")
		replayEstimate(t, base, estimateKey, estimateReview, first, until)
		revised := estimateRequest(t, base, "manager", "/revisions", reviseKey, revision, 201, "true")
		if revised.Body.String() != changed.Body.String() {
			t.Fatal("V3 replay changed the V2 revision receipt")
		}
	}

	postgrestest.PSQL(t, cluster.Container, "estimates", `
		BEGIN;
		SET LOCAL ROLE estimates_history_admin;
		INSERT INTO app.estimate_history_access (tenant_id, employee_id, estimate_id)
		VALUES (:'tenant', :'employee', :'estimate');
		COMMIT;`, "-v", "tenant="+estimateTenant, "-v", "employee="+estimateEmployee, "-v", "estimate="+estimateID)
	want := `{"review":` + estimateReview + `,"confirmation":` + first.Body.String() + `}`
	for _, base := range bases {
		checkOriginalApproval(t, base, "employee", want)
		estimateRequest(t, base, "history", "/estimates/"+estimateID, "", "", 403, "")
		estimateRequest(t, base, "history", "/approvals", estimateKey, estimateReview, 403, "")
		estimateRequest(t, base, "viewer", originalApproval, estimateKey, "", 403, "")
		estimateRequest(t, base, "employee", originalApproval, uuid.NewV7().String(), "", 403, "")
		card := estimateRequest(t, base, "employee", "/estimates/"+estimateID, "", "", 200, "")
		if card.Body.String() != `{"estimate_id":"`+estimateID+`","revision":4,"amount_minor":61000,"approved":false}` {
			t.Fatal("expected current revision 4 alongside the original approval of revision 3")
		}
	}

	const target = `{"estimate_id":"` + estimateID + `","employee_id":"` + estimateEmployee + `"}`
	estimateRequest(t, api.base, "manager", "/revocations", uuid.NewV7().String(), target, 200, "false")
	for _, base := range bases {
		checkOriginalApproval(t, base, "employee", want)
		checkOriginalApproval(t, base, "history", want)
		estimateRequest(t, base, "employee", "/estimates/"+estimateID, "", "", 403, "")
		estimateRequest(t, base, "employee", "/approvals", estimateKey, estimateReview, 403, "")
		estimateRequest(t, base, "employee", "/approvals", uuid.NewV7().String(),
			`{"estimate_id":"`+estimateID+`","revision":4}`, 403, "")
	}
	estimateConfig(t, cluster, filepath.Join(current, "cmd", "host"))
	adoptiontest.RunGoTest(t, current, []string{
		"-mod=readonly", "-race", "-tags=integration", "-count=1", "-run", "^TestDirectApprovalHistory$", "./cmd/host",
	}, adoptiontest.RequiredTest{Package: "example.com/backend/cmd/host", Test: "TestDirectApprovalHistory"})
	for _, base := range bases {
		estimateRequest(t, base, "history", originalApproval, estimateKey, "", 403, "")
		estimateRequest(t, base, "employee", originalApproval, estimateKey, "", 403, "")
	}
	api.stop(t)
	host.stop(t)
	if approvalSnapshot(t, control, estimateID, estimateKey, first, 1) != pending {
		t.Fatal("reading history replaced the V2 approval or pending notice")
	}
	t.Logf("V3 API, host and Go recovered the original decision, then denied it. Approval=%d job=%d unchanged", pending.number, pending.job)
}

func checkOriginalApproval(t *testing.T, base, actor, want string) {
	t.Helper()
	got := estimateRequest(t, base, actor, originalApproval, estimateKey, "", 200, "")
	if got.Body.String() != want || len(got.Header.Values("Idempotency-Replayed")) != 0 {
		t.Fatal("expected the original review and confirmation without a replay header")
	}
}

func checkHistoryInput(t *testing.T, base string) {
	t.Helper()
	estimateRequest(t, base, "", originalApproval, "", "", 401, "")
	estimateRequest(t, base, "viewer", originalApproval, "", "", 403, "")
	estimateRequest(t, base, "employee", originalApproval, "", "", 400, "")
	estimateRequest(t, base, "employee", originalApproval, "00000000-0000-0000-0000-000000000000", "", 400, "")
	estimateRequest(t, base, "employee", originalApproval, probe.Marker, "", 400, "")
	for _, suffix := range []string{"?", "?estimate_id=" + estimateID} {
		estimateRequest(t, base, "employee", originalApproval+suffix, estimateKey, "", 400, "")
	}
	req := newEstimateRequest(t, base, "employee", originalApproval, estimateKey, "")
	req.Header.Add("Idempotency-Key", req.Header.Get("Idempotency-Key"))
	checkEstimateReply(t, probe.Send(req, 4096), 400, "")
	req.Header.Set("Idempotency-Key", estimateKey)
	checkEstimateReply(t, probe.Send(req, 4096), 400, "")
	req = newEstimateRequest(t, base, "employee", originalApproval, estimateKey, estimateReview)
	req.Method = http.MethodGet
	checkEstimateReply(t, probe.Send(req, 4096), 400, "")
}
