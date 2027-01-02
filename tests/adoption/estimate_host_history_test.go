//go:build integration

package adoption_test

import (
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

var estimateHTTPProfiles = []string{"estimatehttp", "estimatehttp/internal/manage", "estimatehttp/internal/history"}

func TestEstimateHistoryBindings(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := copyEstimates(t, "v3")
	t.Setenv("PATH", filepath.Join(root, ".tools", "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, profile := range estimateHTTPProfiles {
		t.Run(filepath.Base(profile), func(t *testing.T) {
			run(t, dir, "go", "run", "./dev/generate", "check", "http", profile+"/api")
		})
	}
	regenerateOpenAPI(t, root, filepath.Join(dir, estimateHTTPProfiles[0]))
	write(t, dir+"/estimatehttp/api/oapi-codegen.yaml", read(t, dir+"/dev/generate/bearer.yaml"))
	run(t, dir, "go", "run", "./dev/generate", "check", "http", "estimatehttp/api")
}

func TestEstimateHistoryRollout(t *testing.T) {
	previous := archivedManagedEstimates(t)
	current := copyEstimates(t, "v3")
	cluster, db := startEstimates(t, previous)
	control := db.MigratorConn(t)
	checkEstimateLedger(t, control, estimateMigrations)
	seedEstimate(t, cluster, estimateID)
	oldBin := buildEstimateHost(t, previous, "api")
	old := startEstimateHost(t, oldBin, cluster)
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

	snapshot := func() string {
		t.Helper()
		var data string
		check(t, control.QueryRow(t.Context(), `SELECT jsonb_build_array(
			(SELECT jsonb_agg(c ORDER BY version) FROM migrations.applied_checksums c WHERE version <= 5),
			(SELECT jsonb_agg(a ORDER BY employee_id) FROM app.estimate_access a),
			(SELECT jsonb_agg(r ORDER BY idempotency_key) FROM app.request_receipt r))::text`).Scan(&data))
		return data + estimateHistory(t, control)
	}
	before := snapshot()
	postgrestest.PSQL(t, cluster.Container, "estimates", string(read(t, current+"/deploy/history.sql")))
	for _, want := range []string{"applied=1", "applied=0"} {
		expectEstimateMigration(t, cluster.Migration(t, current, "estimates"), want)
		checkEstimateLedger(t, control, estimateHistoryMigrations)
		var grants int
		check(t, control.QueryRow(t.Context(), "SELECT count(*) FROM app.estimate_history_access").Scan(&grants))
		if grants != 0 || snapshot() != before {
			t.Fatal("V3 granted history access or changed V2 data or checksums")
		}
		checkEstimateReady(t, old.base, 200)
		replayEstimate(t, old.base, estimateKey, estimateReview, first, until)
		estimateRequest(t, old.base, "manager", "/revisions", reviseKey, revision, 201, "true")
		if approvalSnapshot(t, control, estimateID, estimateKey, first, 1) != pending {
			t.Fatal("V2 recovery on the expanded schema replaced the approval or pending notice")
		}
	}
	estimateRequest(t, old.base, "employee", originalApproval, estimateKey, "", 404, "")
	old.stop(t)
	old = startEstimateHost(t, oldBin, cluster)
	extraID := uuid.NewV7().String()
	seedEstimate(t, cluster, extraID)
	extraKey := uuid.NewV7().String()
	extraIssued := estimateRequest(t, old.base, "employee", "/approvals", extraKey, `{"estimate_id":"`+extraID+`","revision":3}`, 201, "false")
	next := approvalSnapshot(t, control, extraID, extraKey, extraIssued, 2)
	t.Logf("V2 retained approval=%d job=%d and wrote approval=%d job=%d after V3", pending.number, pending.job, next.number, next.job)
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
	revokeKey := uuid.NewV7().String()
	revoked := estimateRequest(t, api.base, "manager", "/revocations", revokeKey, target, 200, "false")
	replayed := estimateRequest(t, host.base, "manager", "/revocations", revokeKey, target, 200, "true")
	if revoked.Body.String() != target || replayed.Body.String() != target {
		t.Fatal("membership revocation changed the original target")
	}
	for _, base := range bases {
		checkOriginalApproval(t, base, "employee", want)
		checkOriginalApproval(t, base, "history", want)
		estimateRequest(t, base, "employee", "/estimates/"+estimateID, "", "", 403, "")
		estimateRequest(t, base, "employee", "/approvals", estimateKey, estimateReview, 403, "")
		estimateRequest(t, base, "employee", "/approvals", uuid.NewV7().String(),
			`{"estimate_id":"`+estimateID+`","revision":4}`, 403, "")
	}
	if approvalSnapshot(t, control, estimateID, estimateKey, first, 2) != pending {
		t.Fatal("upgrade or membership revocation changed the V2 approval or pending notice")
	}
	var outsideReplayWindow bool
	check(t, control.QueryRow(t.Context(), `UPDATE app.estimate_approvals
		SET approved_at=clock_timestamp()-interval '25 hours' WHERE number=$1
		RETURNING approved_at < clock_timestamp()-interval '24 hours'`, pending.number).Scan(&outsideReplayWindow))
	if !outsideReplayWindow {
		t.Fatal("expected an approval older than the write replay window")
	}
	aged := approvalSnapshot(t, control, estimateID, estimateKey, first, 2)
	for _, base := range bases {
		checkOriginalApproval(t, base, "history", want)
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
	if approvalSnapshot(t, control, estimateID, estimateKey, first, 2) != aged {
		t.Fatal("reading history replaced the V2 approval or pending notice")
	}
	t.Logf("V3 API, host and Go recovered an approval older than 24 hours, then denied it. Approval=%d job=%d unchanged", aged.number, aged.job)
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
