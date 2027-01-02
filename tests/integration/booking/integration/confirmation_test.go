//go:build integration

package booking_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"net/mail"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
	"example.com/backend/internal/platform/mail/smtpworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web/webtest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/booking"
	"example.com/backend/tests/integration/booking/internal/api"
	"example.com/backend/tests/integration/booking/internal/svc"
	"example.com/backend/tests/integration/booking/jobs/prepare"
	"example.com/backend/tests/integration/booking/jobs/producer"
)

func testBookingConfirmation(t *testing.T, cluster *pgtest.Cluster) {
	db := cluster.Provision(t, "../jobs")
	owner := db.MigratorConn(t)
	provider, trust := issuer(t)
	_, err := owner.Exec(t.Context(), `WITH people AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee'), ($1, 'peer')
		RETURNING account_id, subject
	), staff AS (
		INSERT INTO app.office_staff (customer_id, office, rooms)
		SELECT account_id, 'west', '{R1}' FROM people
	) INSERT INTO app.booking_contacts (customer_id, email)
		SELECT account_id, subject || '@example.test' FROM people`, provider.Issuer)
	check(t, err)
	startup, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "booking", db.App)
	check(t, err)
	t.Cleanup(pool.Close)
	handler, err := newBookingAPI(t, pool, trust, &booking.Delivery{Attach: producer.Attach})
	check(t, err)
	o := office{provider: provider, serve: handler.ServeHTTP}
	reset := func(t *testing.T) {
		t.Helper()
		_, err := owner.Exec(t.Context(), "TRUNCATE app.reservations, app.mail_deliveries, app.river_job")
		check(t, err)
	}

	t.Run("SameKey", func(t *testing.T) {
		reset(t)
		var replies [2]*httptest.ResponseRecorder
		var requests [2]*http.Request
		for i := range requests {
			requests[i], _ = o.post(t, "employee", "R1", requestKey)
		}
		check(t, postgrestest.PrepareWriters(t.Context(), pool, len(requests)))
		check(t, postgrestest.ConcurrentLockingReads(t.Context(), owner, pgx.Identifier{"app", "office_staff"}, len(requests),
			func(ctx context.Context, i int) error {
				replies[i] = serveRec(o.serve, requests[i].WithContext(ctx))
				return nil
			}))
		saved := pendingConfirmation(t, owner, "employee", requestKey)
		for _, reply := range replies {
			if reply.Code != http.StatusCreated || createdLocation(t, reply) != reservations+"/"+saved.reservation {
				t.Fatalf("same key returned %d, want 201 for the original reservation", reply.Code)
			}
		}
	})

	t.Run("LastRoom", func(t *testing.T) {
		reset(t)
		otherKey := uuid.New().String()
		employee, _ := o.post(t, "employee", "R1", requestKey)
		peer, _ := o.post(t, "peer", "R1", otherKey)
		replies, err := postgrestest.ConcurrentHTTPWrites(t.Context(), pool, owner, pgx.Identifier{"app", "reservations"},
			handler, employee, peer)
		check(t, err)
		winner, loser := replies[0], replies[1]
		subject, key := "employee", requestKey
		if loser.Code == http.StatusCreated {
			winner, loser = loser, winner
			subject, key = "peer", otherKey
		}
		saved := pendingConfirmation(t, owner, subject, key)
		if winner.Code != http.StatusCreated || createdLocation(t, winner) != reservations+"/"+saved.reservation {
			t.Fatalf("winner returned %d, want 201 for the saved reservation", winner.Code)
		}
		assertProblem(t, loser, http.StatusConflict, "conflict", "")
		deliverConfirmation(t, db.Worker, owner, saved, subject)
	})

	t.Run("EnqueueDenied", func(t *testing.T) {
		reset(t)
		reader := oteltest.RecordMetrics(t)
		req, _ := o.post(t, "employee", "R1", requestKey)
		_, err := owner.Exec(t.Context(), "REVOKE INSERT (args) ON app.river_job FROM booking_app")
		check(t, err)
		rejected := serveRec(o.serve, req)
		_, err = owner.Exec(t.Context(), "GRANT INSERT (args) ON app.river_job TO booking_app")
		check(t, err)
		assertProblem(t, rejected, http.StatusServiceUnavailable, "dependency_unavailable", "")
		var empty bool
		check(t, owner.QueryRow(t.Context(), `SELECT NOT EXISTS (SELECT FROM app.reservations)
			AND NOT EXISTS (SELECT FROM app.mail_deliveries) AND NOT EXISTS (SELECT FROM app.river_job)`).Scan(&empty))
		if !empty {
			t.Fatal("failed enqueue retained a reservation, delivery or job")
		}
		points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
		if len(points) != 1 || points[0].Value != 1 {
			t.Fatalf("reservation outcomes = %v, want one mandatory action failure", points)
		}
		if outcome, _ := points[0].Attributes.Value("op_outcome"); outcome.AsString() != "aborted" {
			t.Fatalf("reservation outcome = %v, want aborted", outcome)
		}
		location := o.reserve(t)
		if saved := pendingConfirmation(t, owner, "employee", requestKey); reservations+"/"+saved.reservation != location {
			t.Fatal("retry after grant did not create the expected reservation")
		}
	})

	t.Run("LostCommitReply", func(t *testing.T) {
		reset(t)
		cfg := db.App
		cfg.MaxConns = 1
		gate := postgrestest.NewGate(t, cfg)
		startup, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		proxied, err := postgres.NewPool(startup, "booking", gate.Config)
		check(t, err)
		t.Cleanup(proxied.Close)
		first, err := newBookingAPI(t, proxied, trust, holdCommitReply(gate))
		check(t, err)
		server := httptest.NewTLSServer(first)
		defer server.Close()
		req, _ := o.post(t, "employee", "R1", requestKey)
		req.URL.Scheme, req.URL.Host = "https", server.Listener.Addr().String()
		req.RequestURI = ""
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		var reply probe.HTTPResult
		done := make(chan struct{})
		go func() {
			defer close(done)
			reply = probe.SendWith(server.Client(), req.WithContext(ctx), 4096)
		}()
		defer func() {
			gate.Drop()
			stop()
			<-done
		}()
		gate.Wait(t)
		saved := pendingConfirmation(t, owner, "employee", requestKey)
		select {
		case <-done:
			t.Fatal("client finished while COMMIT reply was withheld")
		default:
		}
		gate.Drop()
		<-done
		check(t, reply.Err)
		var problem api.Problem
		check(t, json.Unmarshal(reply.Body, &problem, json.RejectUnknownMembers(true)))
		if reply.Status != http.StatusInternalServerError || problem.Status != 500 || problem.Code != "outcome_unknown" ||
			reply.Header.Get("Location") != "" || reply.Media != "application/problem+json" || bytes.Contains(reply.Body, []byte(saved.reservation)) {
			t.Fatalf("lost COMMIT gave HTTP %d %q, want 500 outcome_unknown without a reservation", reply.Status, problem.Code)
		}
		if o.reserve(t) != reservations+"/"+saved.reservation || pendingConfirmation(t, owner, "employee", requestKey) != saved {
			t.Fatal("lost COMMIT replay changed the reservation, delivery or job")
		}
		deliverConfirmation(t, db.Worker, owner, saved, "employee")
	})

	t.Run("LostHTTPSReply", func(t *testing.T) {
		reset(t)
		req, _ := o.post(t, "employee", "R1", requestKey)
		req.URL.Scheme = "https"
		lost, err := webtest.LoseReply(handler, req)
		check(t, err)
		saved := pendingConfirmation(t, owner, "employee", requestKey)
		replay := o.book(t, "employee", "R1", requestKey, http.StatusCreated)
		if lost.StatusCode != http.StatusCreated || lost.Header.Get("Location") != reservations+"/"+saved.reservation ||
			createdLocation(t, replay) != lost.Header.Get("Location") || !bytes.Equal(replay.Body.Bytes(), lost.Body) ||
			pendingConfirmation(t, owner, "employee", requestKey) != saved {
			t.Fatal("retry changed the lost HTTPS reply, reservation, delivery or job")
		}
	})
}

func holdCommitReply(gate *postgrestest.Gate) *booking.Delivery {
	return &booking.Delivery{Attach: func(scope *proc.Scope, pool *pgxpool.Pool) (svc.EnqueueTx, error) {
		enqueue, err := producer.Attach(scope, pool)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, tx pgx.Tx, id string) error {
			if err := enqueue(ctx, tx, id); err != nil {
				return err
			}
			gate.Hold()
			return nil
		}, nil
	}}
}

type confirmation struct {
	reservation, delivery string
	job                   int64
}

func pendingConfirmation(t *testing.T, owner *pgx.Conn, subject, key string) confirmation {
	t.Helper()
	var saved confirmation
	var customer, ref string
	check(t, owner.QueryRow(t.Context(), `SELECT r.reservation_id, d.delivery_id, j.id, r.customer_id, j.metadata->>'op_ref'
		FROM app.reservations r
		JOIN app.customers c ON c.account_id = r.customer_id
		JOIN app.mail_deliveries d ON d.source_id = r.reservation_id
		JOIN app.river_job j ON j.args = jsonb_build_object('delivery_id', d.delivery_id)
		WHERE c.subject = $1 AND r.request_key = $2 AND r.office = 'west' AND r.room = 'R1'
			AND d.delivery_key = 'booking_confirmation:' || r.reservation_id AND d.source_kind = 'booking_confirmation'
			AND d.template_name = 'booking_confirmation' AND d.template_version = 1
			AND d.status = 'pending' AND d.attempt_count = 0
			AND j.kind = 'mail_send_v1' AND j.queue = 'mail' AND j.state = 'available'
			AND (SELECT count(*) FROM app.reservations) = 1
			AND (SELECT count(*) FROM app.mail_deliveries) = 1
			AND (SELECT count(*) FROM app.river_job) = 1`, subject, key).
		Scan(&saved.reservation, &saved.delivery, &saved.job, &customer, &ref))
	scope := idempotency.Scope{TenantID: "west", PrincipalID: customer, Operation: "booking.reserve", Key: key}
	if ref != scope.Ref() {
		t.Fatal("confirmation job lost the original reservation reference")
	}
	return saved
}

func deliverConfirmation(t *testing.T, worker postgres.Config, owner *pgx.Conn, saved confirmation, subject string) {
	t.Helper()
	relay := smtptest.Start(t, smtptest.ImplicitTLS, "")
	cfg := smtpworker.Config{
		Postgres: worker, MaxWorkers: 1,
		SMTP: smtp.Config{
			Host: "127.0.0.1", Port: relay.Port, ImplicitTLS: true,
			CAFile: relay.CAFile, From: "booking@example.test", RequestTimeoutMillis: 2000,
		},
	}
	cmd := smtpworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Command("booking", "mail.yaml")
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cmd.Run(ctx, cfg) }()
	defer func() {
		stop()
		check(t, <-done)
	}()
	pgtest.AwaitSQL(t, owner, 15*time.Second, 20*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id = d.river_job_id
		WHERE d.source_id = $1 AND d.delivery_id = $2 AND j.id = $3 AND j.state = 'completed'
			AND d.status = 'sent' AND d.attempt_count = 1 AND d.provider_name = 'smtp'
			AND d.provider_message_id = d.delivery_id::text || '@example.test')`, saved.reservation, saved.delivery, saved.job)
	messages := relay.Messages()
	if len(messages) != 1 {
		t.Fatalf("SMTP accepted %d messages, want one", len(messages))
	}
	msg, err := mail.ReadMessage(strings.NewReader(messages[0]))
	check(t, err)
	to, err := msg.Header.AddressList("To")
	check(t, err)
	if len(to) != 1 || to[0].Address != subject+"@example.test" ||
		msg.Header.Get("Message-ID") != "<"+saved.delivery+"@example.test>" ||
		msg.Header.Get("Subject") != "Booking confirmed: west / R1" {
		t.Fatal("expected a confirmation for the winning customer, room and delivery")
	}
}
