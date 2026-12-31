//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestEstimateManagementHost(t *testing.T) {
	dir := copyEstimates(t, "v2")
	binary := buildEstimateHost(t, dir, "host")
	cluster, db := startEstimates(t, dir)
	seedEstimate(t, cluster, estimateID)
	host := startEstimateHost(t, binary, cluster)
	sql := func(q string) string { return postgrestest.PSQL(t, cluster.Container, "estimates", q) }
	sql("REVOKE INSERT ON app.request_receipt FROM estimates_app")
	checkEstimateReady(t, host.base, 503)
	sql("GRANT INSERT ON app.request_receipt TO estimates_app")
	checkEstimateReady(t, host.base, 200)
	checkEstimateRecovery(t, host, db)
	revise, revoke := uuid.New().String(), uuid.New().String()
	const zero = `{"estimate_id":"` + estimateID + `","revision":3,"amount_minor":0}`
	const target = `{"estimate_id":"` + estimateID + `","employee_id":"` + estimateEmployee + `"}`
	estimateRequest(t, host.base, "employee", "/revisions", "", "{", 403, "")
	estimateRequest(t, host.base, "manager", "/revisions", revise, zero, 403, "")
	sql("UPDATE app.estimate_access SET can_manage=true WHERE employee_id='" + estimateManager + "'")
	estimateRequest(t, host.base, "manager", "/revisions", revise, estimateReview, 400, "")
	result := estimateRequest(t, host.base, "manager", "/revisions", revise, zero, 201, "false")
	if string(result.Body) != `{"estimate_id":"`+estimateID+`","revision":4,"amount_minor":0}` {
		t.Fatal("missing explicit zero amount in revision")
	}
	estimateRequest(t, host.base, "manager", "/revocations", revoke, target, 200, "false")
	estimateRequest(t, host.base, "employee", "/estimates/"+estimateID, "", "", 403, "")
	estimateRequest(t, host.base, "employee", "/approvals", estimateKey, estimateReview, 403, "")
	estimateRequest(t, host.base, "employee", "/approvals", estimateKey, `{"estimate_id":"`+estimateID+`","revision":4}`, 403, "")
	host.stop(t)
	assertLogsRedacted(t, host.process.Output(), revise, revoke)
}

func checkEstimateRecovery(t *testing.T, host *estimateHost, db *postgrestest.Database) {
	t.Helper()
	admin := db.MigratorConn(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	_, err := admin.Exec(ctx, "REVOKE INSERT (args) ON app.river_job FROM estimates_app")
	check(t, err)
	checkEstimateReady(t, host.base, 503)
	failed := estimateRequest(t, host.base, "employee", "/approvals", estimateKey, estimateReview, 503, "")
	var empty bool
	check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.estimate_approvals) AND NOT EXISTS(SELECT FROM app.river_job)`).Scan(&empty))
	if !empty || !bytes.Contains(failed.Body, []byte(`"code":"dependency_unavailable"`)) {
		t.Fatal("enqueue failure should leave no approval or work")
	}
	_, err = admin.Exec(ctx, "GRANT INSERT (args) ON app.river_job TO estimates_app")
	check(t, err)
	checkEstimateReady(t, host.base, 200)
	approved := estimateRequest(t, host.base, "employee", "/approvals", estimateKey, estimateReview, 201, "false")
	var original struct {
		Number int64 `json:"number"`
		Amount int64 `json:"amount_minor"`
	}
	check(t, json.Unmarshal(approved.Body, &original, json.RejectUnknownMembers(true)))
	if original.Number <= 0 || original.Amount != 72500 {
		t.Fatal("failed to reuse rolled-back key")
	}
	tx, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE app.estimates IN ACCESS EXCLUSIVE MODE")
	check(t, err)
	read := estimateRequest(t, host.base, "employee", "/estimates/"+estimateID, "", "", 504, "")
	if !bytes.Contains(read.Body, []byte(`"code":"timeout"`)) {
		t.Fatal("expected read timeout")
	}
	check(t, tx.Rollback(ctx))
	card := estimateRequest(t, host.base, "employee", "/estimates/"+estimateID, "", "", 200, "")
	if string(card.Body) != `{"estimate_id":"`+estimateID+`","revision":3,"amount_minor":72500,"approved":true}` {
		t.Fatal("GET did not recover the approved revision")
	}
	var linked int
	check(t, admin.QueryRow(ctx, `SELECT count(*) FROM app.estimate_approvals a JOIN app.river_job j ON j.args=jsonb_build_object('number',a.number)
        WHERE a.number=$1 AND j.kind='estimate_approved_v1' AND j.queue='notices' AND j.attempt=0`, original.Number).Scan(&linked))
	if linked != 1 {
		t.Fatal("read recovery lost or repeated the approval obligation")
	}
	t.Log("enqueue refused (503), no rows committed, original key accepted (201), read timed out (504), GET recovered the approved card (200)")
}
