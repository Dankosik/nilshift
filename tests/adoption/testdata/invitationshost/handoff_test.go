package host_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"net/http"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web/webtest"
	"example.com/backend/tests/integration/invitations/internal/api"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/jobs/producer"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestHostChange(t *testing.T) {
	cluster := postgrestest.StartCluster(t, "../../../..", nil)
	for i, profile := range []struct {
		name, service string
	}{
		{"compact", ".."},
		{"full", "../../jobs"},
	} {
		if i > 0 {
			postgrestest.PSQL(t, cluster.Container, "postgres", "DROP DATABASE invitations WITH (FORCE);")
			postgrestest.PSQL(t, cluster.Container, "postgres", "DROP ROLE invitations_migrator, invitations_app, invitations_worker;")
		}
		t.Run(profile.name, func(t *testing.T) {
			db := cluster.Provision(t, profile.service)
			control := db.MigratorConn(t)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			issuer := bearertest.NewIssuer(t)
			team, account := uuid.New().String(), uuid.New().String()
			_, err := control.Exec(ctx, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", issuer.URL, account)
			check(t, err)
			_, err = control.Exec(ctx, "INSERT INTO app.team_members(team_id,account_id,active,can_invite,can_read_invitations) VALUES ($1,$2,true,true,true)", team, account)
			check(t, err)
			checkCounts(t, ctx, control, 0, 0)

			full := profile.name == "full"
			host, entries := startHosts(t, ctx, db.App, issuer, team, full)
			standard, kratos := entries[0], entries[1]
			token := issuer.AccessToken(t, tokenProfile, "admin", "invitations.get", "invitations.create")
			readOnly := issuer.AccessToken(t, tokenProfile, "admin", "invitations.get")
			writeOnly := issuer.AccessToken(t, tokenProfile, "admin", "invitations.create")
			invite := bearertest.Write{Method: "POST", Target: path, Key: uuid.New().String(), JSON: `{"email":"alex@example.test"}`}
			first := invite
			first.Target = standard.url + first.Target
			lost, err := webtest.LoseReply(standard.handler, first.Request(ctx, token))
			check(t, err)
			id := createdID(t, lost, full, false)
			checkCounts(t, ctx, control, 1, 0)
			original := pending(t, ctx, control, invite.Key, id, "")

			recovery := entries
			if !full {
				other := compactEndpoints(t, ctx, db.App, issuer, team)
				outsider := issuer.AccessToken(t, tokenProfile, "outsider", "invitations.get", "invitations.create")
				for _, e := range other {
					bad := invite
					bad.JSON = "{"
					e.refuse(t, ctx, bad, "", 401, "unauthorized")
					e.refuse(t, ctx, bad, readOnly, 403, "forbidden")
					e.refuse(t, ctx, bad, outsider, 403, "forbidden")
					e.refuse(t, ctx, bad, token, 400, "invalid_request")
					for _, target := range []string{"/absent", path, "/v1//invitations"} {
						e.refuse(t, ctx, bearertest.Write{Method: "GET", Target: target}, "", 401, "unauthorized")
					}
				}
				recovery = append(recovery, other...)
			}
			for _, e := range recovery[1:] {
				r := e.call(t, ctx, invite, token, http.StatusCreated)
				if got := createdID(t, r, full, true); got != id {
					t.Fatalf("%s recovered ID %q, want %q", e.name, got, id)
				}
			}
			for _, e := range entries {
				e.checkAccess(t, ctx, invite, token, readOnly)
				e.refuse(t, ctx, invite, writeOnly, 403, "forbidden")
				if full {
					e.refuse(t, ctx, bearertest.Write{Method: "GET", Target: "/absent"}, writeOnly, 403, "forbidden")
				}
				changed := invite
				changed.JSON = `{"email":"bob@example.test"}`
				e.refuse(t, ctx, changed, token, 422, "idempotency_payload_mismatch")
			}

			if full {
				subject := svc.Subject{Issuer: issuer.URL, Name: "admin"}
				actor, err := host.full.Authorize(ctx, team, subject, svc.CreateInvitation)
				check(t, err)
				created, outcome, err := host.full.Create(ctx, actor, invite.Key, svc.Invite{Email: "alex@example.test"})
				check(t, err)
				if !outcome.IsReplay() || created.ID != id {
					t.Fatal("direct full operation did not recover the invitation")
				}
			} else {
				member, err := host.compact.Member(ctx, invitations.Subject{Issuer: issuer.URL, Name: "admin"})
				check(t, err)
				created, err := host.compact.Create(ctx, member, invite.Key, invitations.Invite{Email: "alex@example.test"})
				check(t, err)
				if !created.Replayed() || created.Body().ID != id {
					t.Fatal("direct compact operation did not recover the invitation")
				}
			}
			checkCounts(t, ctx, control, 1, 0)

			next := invite
			next.Key = uuid.New().String()
			checkSaturation(t, ctx, host, kratos, next, token)
			checkCounts(t, ctx, control, 1, 0)
			ready := bearertest.Write{Method: "GET", Target: "/readyz"}
			_, err = control.Exec(ctx, "REVOKE INSERT (args) ON app.river_job FROM invitations_app")
			check(t, err)
			if host.resources.CheckAccess(ctx) == nil {
				t.Fatal("native host stayed ready without permission to enqueue")
			}
			standard.call(t, ctx, ready, "", 503)
			kratos.refuse(t, ctx, next, token, 503, "dependency_unavailable")
			if full {
				inv, resources, err := svc.WithMail(producer.Attach).Open(ctx, host.pool)
				if err == nil || resources != nil || inv.DB != nil {
					t.Fatal("opened a mail service without permission to enqueue")
				}
			}
			for _, e := range entries[1:] {
				e.call(t, ctx, bearertest.Write{Method: "GET", Target: "/host"}, token, http.StatusNoContent)
			}
			checkCounts(t, ctx, control, 1, 0)
			_, err = control.Exec(ctx, "GRANT INSERT (args) ON app.river_job TO invitations_app")
			check(t, err)
			check(t, host.resources.CheckAccess(ctx))
			standard.call(t, ctx, ready, "", 200)

			second := raceCreate(t, ctx, control, entries, next, token, full)
			if second == id {
				t.Fatal("different keys returned the same invitation")
			}
			checkCounts(t, ctx, control, 2, 0)
			another := pending(t, ctx, control, next.Key, second, "")

			commands := []bearertest.Write{invite}
			if full {
				subject := svc.Subject{Issuer: issuer.URL, Name: "admin"}
				actor, err := host.full.Authorize(ctx, team, subject, svc.GetInvitation)
				check(t, err)
				_, err = control.Exec(ctx, "REVOKE SELECT (email) ON app.invitations FROM invitations_app")
				check(t, err)
				if card, err := host.full.Get(ctx, actor, id); !errors.Is(err, svc.ErrSourceUnavailable) || card != (svc.Invitation{}) {
					t.Fatalf("read without access returned %+v, %v", card, err)
				}
				_, err = control.Exec(ctx, "GRANT SELECT (email) ON app.invitations TO invitations_app")
				check(t, err)
				card, err := host.full.Get(ctx, actor, id)
				check(t, err)
				if card.ID != id || card.Email != "alex@example.test" {
					t.Fatal("unexpected invitation after recovery")
				}
				read := bearertest.Write{Method: "GET", Target: path + "/" + id}
				resend := bearertest.Write{Method: "POST", Target: read.Target + "/resends", Key: uuid.New().String()}
				actor, err = host.full.Authorize(ctx, team, subject, svc.ResendInvitation)
				check(t, err)
				accepted, err := host.full.Resend(ctx, actor, resend.Key, svc.ResendRequest{InvitationID: id})
				check(t, err)
				sent := accepted.Body()
				if accepted.Replayed() || sent.InvitationID != id || !strict.ValidUUID(sent.RequestID) {
					t.Fatal("resend did not accept a new request for the original invitation")
				}
				mail := pending(t, ctx, control, resend.Key, id, sent.RequestID)
				later := resend
				later.Key = uuid.New().String()
				var slot time.Time
				check(t, control.QueryRow(ctx, "SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1", id).Scan(&slot))
				for _, e := range entries {
					r := e.call(t, ctx, read, readOnly, 200)
					var got api.Invitation
					check(t, json.Unmarshal(r.Body, &got, json.RejectUnknownMembers(true)))
					if got.ID != id || got.Email != card.Email || r.Header.Get("Location") != "" || r.Header.Get("Idempotency-Replayed") != "" {
						t.Fatalf("%s read: %s %v", e.name, r.Body, r.Header)
					}
					e.refuse(t, ctx, resend, readOnly, 403, "forbidden")
					r = e.call(t, ctx, resend, token, 202)
					var confirmation svc.ResendAccepted
					check(t, json.Unmarshal(r.Body, &confirmation, json.RejectUnknownMembers(true)))
					if confirmation != sent || r.Header.Get("Location") != read.Target || r.Header.Get("Idempotency-Replayed") != "" {
						t.Fatalf("%s resend: %s %v", e.name, r.Body, r.Header)
					}
					bad := resend
					bad.JSON = "{}"
					e.refuse(t, ctx, bad, token, 400, "invalid_request")
					bad = resend
					bad.Target = path + "/" + second + "/resends"
					e.refuse(t, ctx, bad, token, 422, "idempotency_payload_mismatch")
					e.refuse(t, ctx, later, token, 429, "rate_limited")
				}
				var unchanged bool
				check(t, control.QueryRow(ctx, "SELECT count(*)=1 AND bool_and(invitation_id=$1 AND requested_at=$2) FROM app.invitation_resends", id, slot).Scan(&unchanged))
				if !unchanged || pending(t, ctx, control, resend.Key, id, sent.RequestID) != mail {
					t.Fatal("replay changed the resend slot or obligation")
				}
				checkCounts(t, ctx, control, 2, 1)
				_, err = control.Exec(ctx, "UPDATE app.invitation_resends SET requested_at=requested_at-interval '1 minute' WHERE invitation_id=$1", id)
				check(t, err)
				dropped := later
				dropped.Target = kratos.url + later.Target
				reply, err := webtest.LoseReply(kratos.handler, dropped.Request(ctx, token))
				check(t, err)
				var lost svc.ResendAccepted
				check(t, json.Unmarshal(reply.Body, &lost, json.RejectUnknownMembers(true)))
				if reply.StatusCode != 202 || reply.Header.Get("Location") != read.Target || reply.Header.Get("Idempotency-Replayed") != "" ||
					lost.InvitationID != id || !strict.ValidUUID(lost.RequestID) || lost.RequestID == sent.RequestID {
					t.Fatalf("unexpected second acceptance: %d %v %+v", reply.StatusCode, reply.Header, lost)
				}
				before := pending(t, ctx, control, later.Key, id, lost.RequestID)
				var nextSlot time.Time
				check(t, control.QueryRow(ctx, "SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1", id).Scan(&nextSlot))
				recovered, err := host.full.Resend(ctx, actor, later.Key, svc.ResendRequest{InvitationID: id})
				check(t, err)
				check(t, control.QueryRow(ctx, "SELECT requested_at=$2 FROM app.invitation_resends WHERE invitation_id=$1", id, nextSlot).Scan(&unchanged))
				if !nextSlot.After(slot) || !recovered.Replayed() || recovered.Body() != lost || !unchanged || pending(t, ctx, control, later.Key, id, lost.RequestID) != before {
					t.Fatal("recovery after disconnect changed the acceptance, slot or job")
				}
				commands = append(commands, resend, later)
			}

			checkRevocation(t, ctx, control, recovery, commands, token, id, second)
			checkCounts(t, ctx, control, 2, len(commands)-1)
			if pending(t, ctx, control, next.Key, second, "") != another {
				t.Fatal("a later request changed the winner's delivery")
			}
			if pending(t, ctx, control, invite.Key, id, "") != original {
				t.Fatal("recovery replaced the original obligation")
			}
		})
	}
}

func checkSaturation(t *testing.T, ctx context.Context, host native, e endpoint, q bearertest.Write, token string) {
	t.Helper()
	var held []*pgxpool.Conn
	defer func() {
		for _, c := range held {
			c.Release()
		}
	}()
	for range host.pool.Stat().MaxConns() {
		c, err := host.pool.Acquire(ctx)
		check(t, err)
		held = append(held, c)
	}
	wait, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	e.refuse(t, wait, q, token, 503, "dependency_unavailable")
}

func raceCreate(t *testing.T, ctx context.Context, control *pgx.Conn, entries []endpoint, q bearertest.Write, token string, full bool) string {
	t.Helper()
	reader := oteltest.RecordMetrics(t)
	results := make([]webtest.LostReply, len(entries))
	check(t, postgrestest.ConcurrentWrites(ctx, control, pgx.Identifier{"app", "request_receipt"}, len(entries),
		func(ctx context.Context, i int) error {
			r, err := entries[i].send(ctx, q, token)
			results[i] = r
			return err
		}))
	counts := make(map[string]int64)
	for _, p := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
		outcome, _ := p.Attributes.Value("op_outcome")
		counts[outcome.AsString()] += p.Value
	}
	if !maps.Equal(counts, map[string]int64{"created": 1, "replayed_race": 2}) {
		t.Fatalf("three blocked writers returned %v", counts)
	}
	var id string
	first := 0
	for _, r := range results {
		replayed := r.Header.Get("Idempotency-Replayed") == "true"
		got := createdID(t, r, full, replayed)
		if !replayed {
			first++
		}
		if id != "" && got != id {
			t.Fatalf("same key yielded %s and %s", id, got)
		}
		id = got
	}
	if !full && first != 1 {
		t.Fatalf("Idempotency-Replayed: false returned %d times, want one", first)
	}
	return id
}

func checkRevocation(t *testing.T, ctx context.Context, control *pgx.Conn, entries []endpoint, commands []bearertest.Write, token, id, second string) {
	t.Helper()
	_, err := control.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
	check(t, err)
	_, err = control.Exec(ctx, "UPDATE app.request_receipt SET comparison_version=99")
	check(t, err)
	for _, e := range entries {
		for _, q := range commands {
			e.refuse(t, ctx, q, token, 403, "forbidden")
		}
		changed := commands[0]
		changed.JSON = `{"email":"bob@example.test"}`
		e.refuse(t, ctx, changed, token, 403, "forbidden")
		if len(commands) > 1 {
			changed = commands[1]
			changed.Target = path + "/" + second + "/resends"
			e.refuse(t, ctx, changed, token, 403, "forbidden")
			e.refuse(t, ctx, bearertest.Write{Method: "GET", Target: path + "/" + id}, token, 404, "not_found")
		}
	}
	_, err = control.Exec(ctx, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", id)
	check(t, err)
	for _, e := range entries {
		for _, q := range commands {
			e.refuse(t, ctx, q, token, 500, "outcome_unknown")
		}
	}
	_, err = control.Exec(ctx, "UPDATE app.request_receipt SET comparison_version=1")
	check(t, err)
	for _, e := range entries {
		if createdID(t, e.call(t, ctx, commands[0], token, 201), len(commands) > 1, true) != id {
			t.Fatal("repaired receipt lost the original decision")
		}
	}
}

func createdID(t *testing.T, r webtest.LostReply, full, replay bool) string {
	t.Helper()
	var body api.Created
	check(t, json.Unmarshal(r.Body, &body, json.RejectUnknownMembers(true)))
	var location, replayed string
	if full {
		location = path + "/" + body.ID
	} else {
		replayed = strconv.FormatBool(replay)
	}
	if r.StatusCode != http.StatusCreated || !strict.ValidUUID(body.ID) || r.Header.Get("Cache-Control") != "no-store" ||
		r.Header.Get("Location") != location || r.Header.Get("Idempotency-Replayed") != replayed {
		t.Fatalf("unexpected creation status, headers or ID: %d %v %q", r.StatusCode, r.Header, body.ID)
	}
	return body.ID
}

func checkCounts(t *testing.T, ctx context.Context, db *pgx.Conn, invitations, resends int) {
	t.Helper()
	var got [4]int
	check(t, db.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.invitations), (SELECT count(*) FROM app.request_receipt),
		(SELECT count(*) FROM app.mail_deliveries), (SELECT count(*) FROM app.river_job)`).Scan(&got[0], &got[1], &got[2], &got[3]))
	total := invitations + resends
	if got != [4]int{invitations, total, total, total} {
		t.Fatalf("invitations, receipts, deliveries, jobs = %v, want %d invitations and %d resends", got, invitations, resends)
	}
}

type obligation struct {
	delivery string
	job      int64
	args     string
}

func pending(t *testing.T, ctx context.Context, db *pgx.Conn, key, id, requestID string) obligation {
	t.Helper()
	var got obligation
	check(t, db.QueryRow(ctx, `SELECT d.delivery_id::text, j.id, j.args::text
		FROM app.request_receipt r
		JOIN app.invitations i ON i.team_id=r.tenant_id AND i.created_by=r.principal_id
		JOIN app.mail_deliveries d ON d.source_id=i.id AND d.source_kind='invitation'
		JOIN app.river_job j ON j.args=jsonb_build_object('delivery_id', d.delivery_id)
		WHERE r.idempotency_key=$1 AND i.id=$2 AND i.email='alex@example.test'
		AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail' AND j.state='available'
		AND ( ($3::text='' AND r.operation='invitations.create' AND r.http_status=201
			AND r.response=jsonb_build_object('id', i.id) AND d.delivery_key='invitation:'||i.id::text)
			OR ($3<>'' AND r.operation='invitations.resend' AND r.http_status=202
			AND r.response=jsonb_build_object('invitation_id', i.id, 'request_id', $3)
			AND d.delivery_key='invitation:resend:'||$3) )`, key, id, requestID).Scan(&got.delivery, &got.job, &got.args))
	return got
}
