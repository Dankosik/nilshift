//go:build integration

package adoption_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

func TestEstimateRollout(t *testing.T) {
	var previous string
	if root := os.Getenv("NILSHIFT_ESTIMATES_PREVIOUS"); root != "" {
		previous = copyEstimatesFrom(t, root, "previous")
	} else {
		previous = copyEstimatesFrom(t, previousProductRoot(t, "estimates"), "v1")
	}
	oldBinary := buildEstimateHost(t, previous, "api")
	cluster, db := startEstimates(t, previous)
	seedEstimate(t, cluster, estimateID)
	control := db.MigratorConn(t)
	old := startEstimateHost(t, oldBinary, cluster)
	until := time.Now().Add(24 * time.Hour)
	first := estimateRequest(t, old.base, "employee", "/approvals", estimateKey, estimateReview, 201, "false")
	pending := approvalSnapshot(t, control, estimateID, estimateKey, first, 1)
	t.Logf("V1 api sha256=%x PID=%d recovery until %s approval=%d job=%d", sha256.Sum256(read(t, oldBinary)),
		old.process.PID(), until.UTC().Format(time.RFC3339), pending.number, pending.job)

	const change = `{"estimate_id":"` + estimateID + `","revision":3,"amount_minor":63500}`
	reviseKey := uuid.NewV7().String()
	estimateRequest(t, old.base, "employee", "/revisions", reviseKey, change, 404, "")
	current := copyEstimates(t, "v2")
	upgradeEstimates(t, cluster, db, current)
	newBinary := buildEstimateHost(t, current, "host")
	next := startEstimateHost(t, newBinary, cluster)
	t.Logf("V2 host sha256=%x PID=%d", sha256.Sum256(read(t, newBinary)), next.process.PID())

	const changed = `{"estimate_id":"` + estimateID + `","revision":4}`
	unchanged := func() {
		t.Helper()
		if approvalSnapshot(t, control, estimateID, estimateKey, first, 1) != pending {
			t.Fatal("the original approval or pending job changed")
		}
	}
	visible := func(revision, amount int64, approved bool) {
		t.Helper()
		for _, base := range []string{old.base, next.base} {
			reply := estimateRequest(t, base, "employee", "/estimates/"+estimateID, "", "", 200, "")
			var card struct {
				ID       string `json:"estimate_id"`
				Revision int64  `json:"revision"`
				Amount   int64  `json:"amount_minor"`
				Approved *bool  `json:"approved"`
			}
			check(t, json.Unmarshal(reply.Body, &card))
			if card.ID != estimateID || card.Revision != revision || card.Amount != amount || card.Approved == nil || *card.Approved != approved {
				t.Fatalf("expected current revision %d with approval=%t", revision, approved)
			}
			replayEstimate(t, base, estimateKey, estimateReview, first, until)
			estimateRequest(t, base, "employee", "/approvals", estimateKey, changed, 422, "")
			estimateRequest(t, base, "employee", "/approvals", uuid.NewV7().String(), estimateReview, 409, "")
		}
		unchanged()
		t.Logf("both hosts returned revision %d approved=%t and replayed the original confirmation", revision, approved)
	}
	denied := func() {
		t.Helper()
		for _, base := range []string{old.base, next.base} {
			estimateRequest(t, base, "employee", "/estimates/"+estimateID, "", "", 403, "")
			estimateRequest(t, base, "employee", "/approvals", uuid.NewV7().String(), changed, 403, "")
			estimateRequest(t, base, "employee", "/approvals", estimateKey, estimateReview, 403, "")
			estimateRequest(t, base, "employee", "/approvals", estimateKey, changed, 403, "")
		}
		unchanged()
		t.Log("both hosts denied the read, new approval and matching and conflicting retries")
	}
	visible(3, 72500, true)
	_, err := control.Exec(t.Context(), `UPDATE app.estimate_access SET can_manage=true
		WHERE tenant_id=$1 AND estimate_id=$2 AND employee_id=$3`, estimateTenant, estimateID, estimateManager)
	check(t, err)
	estimateRequest(t, next.base, "manager", "/revisions", reviseKey, change, 201, "false")
	visible(4, 63500, false)

	const revoke = `{"estimate_id":"` + estimateID + `","employee_id":"` + estimateEmployee + `"}`
	revokeKey := uuid.NewV7().String()
	revoked := estimateRequest(t, next.base, "manager", "/revocations", revokeKey, revoke, 200, "false")
	denied()
	old.stop(t)
	old = startEstimateHost(t, oldBinary, cluster)
	t.Logf("restarted V1 PID=%d", old.process.PID())
	estimateRequest(t, old.base, "employee", "/revisions", reviseKey, change, 404, "")
	denied()

	_, err = control.Exec(t.Context(), `INSERT INTO app.estimate_access(tenant_id, estimate_id, employee_id, can_approve)
		VALUES ($1,$2,$3,true)`, estimateTenant, estimateID, estimateEmployee)
	check(t, err)
	recovered := estimateRequest(t, next.base, "manager", "/revocations", revokeKey, revoke, 200, "true")
	if !bytes.Equal(recovered.Body, revoked.Body) {
		t.Fatal("replaying the revocation returned a different decision")
	}
	visible(4, 63500, false)

	for i, pair := range []struct{ writer, reader string }{{old.base, next.base}, {next.base, old.base}} {
		id, key := uuid.NewV7().String(), uuid.NewV7().String()
		seedEstimate(t, cluster, id)
		review := `{"estimate_id":"` + id + `","revision":3}`
		deadline := time.Now().Add(24 * time.Hour)
		decision := estimateRequest(t, pair.writer, "employee", "/approvals", key, review, 201, "false")
		issued := approvalSnapshot(t, control, id, key, decision, i+2)
		replayEstimate(t, pair.reader, key, review, decision, deadline)
		if approvalSnapshot(t, control, id, key, decision, i+2) != issued {
			t.Fatal("cross-release replay replaced the new approval or notice")
		}
		t.Logf("V%d wrote approval=%d job=%d, V%d recovered it", i+1, issued.number, issued.job, 2-i)
	}
	next.stop(t)
	old.stop(t)
	if approvalSnapshot(t, control, estimateID, estimateKey, first, 3) != pending {
		t.Fatal("the original obligation did not survive the release")
	}
	check(t, os.CopyFS(current+"/rollout", os.DirFS("testdata/estimate-rollout")))
	write(t, current+"/rollout/pending.json", []byte(pending.rows))
	adoptiontest.RunGoTest(t, current, []string{"-mod=readonly", "-race", "-count=1", "./rollout"},
		adoptiontest.RequiredTest{Package: "example.com/backend/rollout", Test: "TestRetainedNotice"})
}

func replayEstimate(t *testing.T, base, key, review string, first probe.HTTPResult, until time.Time) {
	t.Helper()
	if !time.Now().Before(until) {
		t.Fatal("the original approval recovery window elapsed")
	}
	replayed := estimateRequest(t, base, "employee", "/approvals", key, review, first.Status, "true")
	if !bytes.Equal(replayed.Body, first.Body) {
		t.Fatal("replay changed the original confirmation")
	}
}

type pendingApproval struct {
	number int64
	job    int64
	rows   string
}

func approvalSnapshot(t *testing.T, control *pgx.Conn, id, key string, reply probe.HTTPResult, total int) pendingApproval {
	t.Helper()
	var confirmed struct {
		Number int64 `json:"number"`
		Amount int64 `json:"amount_minor"`
	}
	check(t, json.Unmarshal(reply.Body, &confirmed))
	if confirmed.Number <= 0 || confirmed.Amount != 72500 {
		t.Fatal("expected a confirmation for the reviewed amount")
	}
	result := pendingApproval{number: confirmed.Number}
	check(t, control.QueryRow(t.Context(), `SELECT j.id, jsonb_build_object('approval',a,'job',j)::text
		FROM app.estimate_approvals a JOIN app.river_job j ON j.args=jsonb_build_object('number',a.number)
		WHERE a.tenant_id=$1 AND a.employee_id=$2 AND a.estimate_id=$3 AND a.request_key=$4
		AND a.number=$5 AND a.revision=3 AND a.amount_minor=72500
		AND j.kind='estimate_approved_v1' AND j.queue='notices' AND j.state='available' AND j.attempt=0
		AND (SELECT count(*) FROM app.estimate_approvals)=$6 AND (SELECT count(*) FROM app.river_job)=$6`,
		estimateTenant, estimateEmployee, id, key, confirmed.Number, total).Scan(&result.job, &result.rows))
	return result
}
