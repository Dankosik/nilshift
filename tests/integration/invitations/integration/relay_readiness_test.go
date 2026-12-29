//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/events/contract"
	"example.com/backend/tests/integration/invitations/events/producer"
	relayworker "example.com/backend/tests/integration/invitations/events/worker"
)

func TestInvitationRelayReadiness(t *testing.T) {
	c := pgtest.Start(t)
	provisionDelivery(t, c, "../events")
	db := connectConn(t, c.AdminDSN("invitations"))
	server := broker.StartInvitations(t)
	cfg := relay.Config{Postgres: c.Config("invitations_worker"), JetStream: server.Config(broker.Publisher)}
	proxy := probe.StartCountingProxy(t, strings.TrimPrefix(cfg.JetStream.URL, "tls://"))
	cfg.JetStream.URL = "tls://" + proxy.Addr()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	r := relayworker.Relay().Command("")
	prepared := make(chan func(context.Context) bool, 1)
	r.BeforeIntake = func(startup context.Context, ready func(context.Context) bool) error {
		if ready(startup) {
			return errors.New("relay ready before River start")
		}
		prepared <- ready
		return nil
	}
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error { return r.Run(ctx, cfg) })
	var ready func(context.Context) bool
	select {
	case ready = <-prepared:
	case <-done:
		t.Fatal(runErr())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	connected := func() bool { return ready(ctx) }
	awaitCondOrDone(t, ctx, "relay startup", done, runErr, connected)
	for range 3 {
		if !ready(ctx) {
			t.Fatal("idle relay is not ready")
		}
	}
	expect(t, db, "SELECT NOT EXISTS(TABLE app.river_job)")
	stream, err := connect(t, server, broker.Recovery).JS.Stream(ctx, contract.Stream)
	check(t, err)
	if stream.CachedInfo().State.Msgs != 0 {
		t.Fatal("readiness published an invitation")
	}
	_, err = db.Exec(ctx, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM invitations_worker")
	check(t, err)
	if !ready(ctx) {
		t.Fatal("nonperiodic relay required enqueue access")
	}
	_, err = db.Exec(ctx, "REVOKE SELECT ON app.river_queue FROM invitations_worker")
	check(t, err)
	if ready(ctx) {
		t.Fatal("relay ready without queue access")
	}
	_, err = db.Exec(ctx, "GRANT SELECT ON app.river_queue TO invitations_worker")
	check(t, err)
	awaitCondOrDone(t, ctx, "queue grant restored", done, runErr, connected)

	server.Stop(t)
	awaitCondOrDone(t, ctx, "broker disconnect", done, runErr, func() bool { return !ready(ctx) })
	server.Restart(t)
	awaitCondOrDone(t, ctx, "publisher reconnect", done, runErr, connected)
	if active, total := proxy.Stats(); active != 1 || total < 2 {
		t.Fatalf("publisher connections active=%d total=%d, want one live after reconnect", active, total)
	}

	writer := openPool(t, "invitations", c.Config("invitations_app"))
	record := openProducer(t, writer, producer.Attach)
	id := uuid.NewV7().String()
	check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error { return record(ctx, tx, id) }))
	_, eventID := invitationJob(t, db, id)
	awaitSQLOrDone(t, ctx, db, done, runErr, 15*time.Second, 25*time.Millisecond,
		`SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
			FROM app.river_job WHERE queue='publish' AND args->>'event_id'=$1`, eventID)
	check(t, stop())
	if ready(ctx) {
		t.Fatal("relay ready after stop")
	}
	awaitCondOrDone(t, ctx, "publisher closed", nil, nil, func() bool {
		active, _ := proxy.Stats()
		return active == 0
	})
	stream, err = connect(t, server, broker.Recovery).JS.Stream(ctx, contract.Stream)
	check(t, err)
	if stream.CachedInfo().State.Msgs != 1 {
		t.Fatal("expected one invitation after reconnect")
	}

	cfg.JetStream = server.Config(broker.Recovery)
	done, runErr, stop = startBackground(t, ctx, func(ctx context.Context) error { return r.Run(ctx, cfg) })
	select {
	case ready = <-prepared:
	case <-done:
		t.Fatal(runErr())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	awaitCondOrDone(t, ctx, "relay startup with read-only broker role", done, runErr, connected)
	id = uuid.NewV7().String()
	check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error { return record(ctx, tx, id) }))
	awaitCondOrDone(t, ctx, "withdrawal after denied publish", done, runErr, func() bool { return !ready(ctx) })
	check(t, stop())
}
