//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/tests/fixtures/broker"
)

func (s *eventMailSuite) publishInvitation(t *testing.T, key, email string) (string, string, uint64) {
	t.Helper()
	id := s.postInvitation(t, key, email)
	eventID := s.eventIDFor(t, id)
	s.runRelayUntil(t, `SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID)
	var seq uint64
	check(t, s.invAdmin.QueryRow(t.Context(), `SELECT (metadata->'publication'->>'sequence')::bigint
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID).Scan(&seq))
	return id, eventID, seq
}

func (s *eventMailSuite) consumeThrough(t *testing.T, seq uint64) {
	t.Helper()
	ctx := t.Context()
	sub, err := connect(t, s.brokerSrv, broker.Provisioner).JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	done, result, stop := startBackground(t, ctx, func(run context.Context) error {
		return s.mailRunner.Run(run, s.mailRunnerConfig())
	})
	awaitCondOrDone(t, ctx, "durable Mail acknowledgement", done, result, func() bool {
		info, err := sub.Info(ctx)
		check(t, err)
		return info.AckFloor.Stream == seq && info.NumAckPending == 0 && info.NumPending == 0
	})
	check(t, stop())
}

func (s *eventMailSuite) fenceRuntime(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	s.stopProc(t, s.rpcServer)
	s.publisher.Conn.Close()
	_, err := s.invAdmin.Exec(ctx, `ALTER ROLE invitations_app NOLOGIN;
		ALTER ROLE invitations_worker NOLOGIN; ALTER ROLE mail_worker NOLOGIN`)
	check(t, err)
	_, err = s.invAdmin.Exec(ctx, `SELECT pg_terminate_backend(pid,2000) FROM pg_stat_activity
		WHERE usename IN ('invitations_app','invitations_worker','mail_worker')`)
	check(t, err)
	expect(t, s.invAdmin, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity
		WHERE usename IN ('invitations_app','invitations_worker','mail_worker'))`)
	for _, pool := range []*pgxpool.Pool{s.invAppPool, s.invWorkerPool, s.mailWorkerPool} {
		pool.Reset()
		requireLoginBlocked(t, pool)
	}
}

func requireLoginBlocked(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if e, ok := errors.AsType[*pgconn.PgError](pool.Ping(t.Context())); !ok || e.Code != "28000" {
		t.Fatal("expected operator NOLOGIN fence")
	}
}

func (s *eventMailSuite) reopenRuntime(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	_, err := s.invAdmin.Exec(ctx, `ALTER ROLE invitations_app LOGIN;
		ALTER ROLE invitations_worker LOGIN; ALTER ROLE mail_worker LOGIN`)
	check(t, err)
	check(t, s.invAppPool.Ping(ctx))
	check(t, s.invWorkerPool.Ping(ctx))
	check(t, s.mailWorkerPool.Ping(ctx))
	s.publisher = connect(t, s.brokerSrv, broker.Publisher)
	s.rpcServer = s.startMailRPC(t)
	awaitCondOrDone(t, ctx, "new mail source", s.rpcServer.Done(), s.rpcServer.Wait, func() bool {
		return rpcclient.Ready(ctx, s.workerConn)
	})
}

func TestInvitationsRestoreAfterMailApplied(t *testing.T) {
	s := newEventMailSuite(t)
	ctx := t.Context()
	key := uuid.New().String()
	id, eventID, seq := s.publishInvitation(t, key, email)
	s.consumeThrough(t, seq)
	delivery := s.deliveryIDFor(t, id)
	s.fenceRuntime(t)

	_, err := s.invAdmin.Exec(ctx, `CREATE TEMP TABLE saved_invitation AS TABLE app.invitations;
		CREATE TEMP TABLE saved_receipt AS TABLE app.request_receipt;
		CREATE TEMP TABLE saved_publication AS TABLE app.river_job;
		TRUNCATE app.invitations, app.request_receipt, app.river_job`)
	check(t, err)
	expect(t, s.invAdmin, `SELECT NOT EXISTS(TABLE app.request_receipt)
		AND NOT EXISTS(TABLE app.invitations) AND NOT EXISTS(TABLE app.river_job)`)
	expect(t, s.mailAdmin, `SELECT event_id=$1 AND stream_generation=$2 AND stream_sequence=$3
		AND ce_subject=$4 FROM app.inbox`, eventID, s.generation, seq, id)
	blocked := post(t, s.apiServer, payload)
	blocked.Header.Set("Authorization", "Bearer "+s.adminToken)
	blocked.Header.Set("Idempotency-Key", `"`+key+`"`)
	send(t, s.apiServer, blocked, 503, "dependency_unavailable").hides(t, id)

	expect(t, s.invAdmin, `SELECT r.idempotency_key=$1 AND r.response->>'id'=i.id::text
		AND r.http_status=201 AND j.args->>'event_id'=$2 AND j.state='completed'
		AND (j.metadata->'publication'->>'sequence')::bigint=$3
		FROM saved_receipt r JOIN saved_invitation i ON i.id=$4 AND i.team_id=r.tenant_id AND i.created_by=r.principal_id
		JOIN saved_publication j ON j.args#>>'{immutable_attributes,ce-subject,0}'=i.id::text`, key, eventID, seq, id)
	_, err = s.invAdmin.Exec(ctx, `INSERT INTO app.invitations TABLE saved_invitation;
		INSERT INTO app.request_receipt TABLE saved_receipt;
		INSERT INTO app.river_job TABLE saved_publication`)
	check(t, err)
	s.reopenRuntime(t)
	if s.postInvitation(t, key, email) != id {
		t.Fatal("old key returned a new decision")
	}
	expect(t, s.invAdmin, `SELECT (SELECT count(*)=1 FROM app.invitations)
		AND (SELECT count(*)=1 FROM app.request_receipt)
		AND (SELECT count(*)=1 AND bool_and(state='completed' AND args->>'event_id'=$1) FROM app.river_job)`, eventID)
	_, _, next := s.publishInvitation(t, uuid.New().String(), "new-command@example.test")
	s.consumeThrough(t, next)
	expect(t, s.mailAdmin, `SELECT (SELECT count(*)=2 FROM app.inbox)
		AND (SELECT count(*)=2 FROM app.river_job)
		AND count(*)=2 AND count(*) FILTER (WHERE source_id=$1 AND delivery_id=$2)=1
		FROM app.mail_deliveries`, id, delivery)
}
