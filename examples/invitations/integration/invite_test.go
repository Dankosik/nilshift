//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/invitations"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web/webtest"
)

func TestLostReply(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	db := postgrestest.Start(t, "../cmd/migrate")
	control := db.MigratorConn(t)
	issuer := bearertest.NewIssuer(t)
	team := uuid.New().String()
	_, err := control.Exec(ctx, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", issuer.URL, uuid.New().String())
	check(err)
	_, err = control.Exec(ctx, "INSERT INTO app.team_members(team_id,account_id,active,can_invite,can_read_invitations) SELECT $1,account_id,true,true,true FROM app.invitation_accounts", team)
	check(err)
	pool, err := postgres.NewPool(ctx, "invitations", db.App)
	check(err)
	defer pool.Close()
	cfg := invitations.Config{
		TeamID:   team,
		MaxBytes: 512,
	}
	var app bearerapi.API
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var buildErr error
		app, buildErr = invitations.Mount(pool, cfg, life)
		return buildErr
	})
	check(err)
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		check(resources.Close(closeCtx))
	}()
	check(resources.CheckAccess(ctx))
	check(app.Startup(ctx))

	reader := oteltest.RecordMetrics(t)
	profile := identity.Profile{ClientID: "team-web", Audience: "team-api"}
	handler := issuer.Handler(t, profile, app.Routes...)
	token := issuer.AccessToken(t, profile, "admin", "invitations.get", "invitations.create")
	invite := bearertest.Write{Method: http.MethodPost, Target: "https://team.test/v1/invitations", Key: uuid.New().String(), JSON: `{"email":"alex@example.test"}`}
	send := func(req bearertest.Write, status int) string {
		t.Helper()
		r := req.Send(ctx, handler, token)
		if r.Code != status {
			t.Fatalf("got %d %s, want %d", r.Code, r.Body, status)
		}
		return r.Body.String()
	}
	type snapshot struct {
		id, delivery string
		job          int64
	}
	state := func(n int) snapshot {
		t.Helper()
		var ok bool
		var saved snapshot
		check(control.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM app.invitations)=$1 AND (SELECT count(*) FROM app.request_receipt)=$1
 AND (SELECT count(*) FROM app.mail_deliveries)=$1 AND (SELECT count(*) FROM app.river_job)=$1
 AND count(*)=$1, coalesce(min(i.id::text),''), coalesce(min(d.delivery_id::text),''), coalesce(min(j.id),0)
 FROM app.invitations i JOIN app.request_receipt r ON r.response->>'id'=i.id::text
 JOIN app.mail_deliveries d ON d.source_id=i.id AND d.status='pending'
 JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
 WHERE j.kind='mail_send_v1' AND j.queue='mail' AND j.state='available'`, n).Scan(&ok, &saved.id, &saved.delivery, &saved.job))
		if !ok {
			t.Fatalf("expected %d linked records", n)
		}
		return saved
	}

	outside := invite
	outside.JSON = `{"email":"alex@example.teſt"}`
	send(outside, http.StatusForbidden)
	state(0)
	lost, err := webtest.LoseReply(handler, invite.Request(ctx, token))
	check(err)
	saved := state(1)
	var original struct {
		ID string `json:"id"`
	}
	check(json.Unmarshal(lost.Body, &original))
	if lost.StatusCode != http.StatusCreated || original.ID != saved.id {
		t.Fatal("first reply did not identify the committed invitation")
	}
	if send(invite, 201) != string(lost.Body) || state(1) != saved {
		t.Fatal("retry changed the reply, delivery or queued job")
	}
	changed := invite
	changed.JSON = `{"email":"bob@example.test"}`
	t.Logf("Lost reply recovered with the same ID %s and one queued email", saved.id)
	send(changed, 422)
	exec := func(sql string) { t.Helper(); _, err := control.Exec(ctx, sql); check(err) }
	exec("UPDATE app.invitations SET access_revoked=true")
	if strings.Contains(send(changed, 403), saved.id) {
		t.Fatal("revoked target disclosed")
	}
	exec("UPDATE app.request_receipt SET comparison_version=2")
	if strings.Contains(send(invite, 403), saved.id) {
		t.Fatal("unknown comparison version disclosed a revoked invitation")
	}
	exec("UPDATE app.invitations SET access_revoked=false")
	if !strings.Contains(send(invite, 500), `"outcome_unknown"`) {
		t.Fatal("unknown comparison version was not reported to the authorized caller")
	}
	exec(`UPDATE app.request_receipt SET comparison_version=1, intent='"bob@example.test"'`)
	if !strings.Contains(send(changed, 500), `"outcome_unknown"`) || state(1) != saved {
		t.Fatal("a receipt inconsistent with the invitation was trusted")
	}
	exec(`UPDATE app.request_receipt SET intent='"alex@example.test"'`)
	exec("UPDATE app.team_members SET active=false")
	if strings.Contains(send(invite, 403), saved.id) {
		t.Fatal("revoked caller received invitation")
	}
	exec("UPDATE app.team_members SET active=true")
	exec("REVOKE INSERT (args) ON app.river_job FROM invitations_app")
	changed.Key = uuid.New().String()
	send(changed, 503)
	if state(1) != saved {
		t.Fatal("failed enqueue changed the existing invitation or mail")
	}
	t.Log("A failed enqueue left no new invitation, receipt or job")
	exec("GRANT INSERT (args) ON app.river_job TO invitations_app")
	send(changed, 201)
	state(2)

	outcomes := make(map[string]int64)
	for _, point := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "db_operations_total") {
		phase, _ := point.Attributes.Value("db.phase")
		outcome, _ := point.Attributes.Value("db.outcome")
		outcomes[phase.AsString()+"/"+outcome.AsString()] += point.Value
	}
	for phase, want := range map[string]int64{
		"authorize/denied": 1, "replay/denied": 2, "replay/outcome_unknown": 2,
		"replay/mismatch": 1, "write/unavailable": 1,
	} {
		if outcomes[phase] != want {
			t.Errorf("expected %d %s, got %v", want, phase, outcomes)
		}
	}
}
