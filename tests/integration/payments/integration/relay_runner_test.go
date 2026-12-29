//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentrelay"
	payments "example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/striperelay"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/inventory"
	inventoryevents "example.com/backend/tests/integration/inventory/events"
	"example.com/backend/tests/integration/inventory/events/subscriber"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func TestPaymentsRelayLifecycleAndRecovery(t *testing.T) {
	ctx := t.Context()

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")
	cluster.Prepare(t, "inventory", "app,worker")

	migrationOpts := payments.EventsMigrations()
	migrationOpts.Config = cluster.Config("payments_migrator")
	_, err := migrate.Run(ctx, migrationOpts)
	check(t, err)
	_, err = migrate.Run(ctx, migrate.Options{
		Owner:  "inventory",
		Roles:  []string{"app", "worker"},
		Base:   inventory.Migrations(),
		Extra:  []migrate.Input{{FS: inventoryevents.MigrationsFS, VerifySQL: inventoryevents.VerifySQL}},
		Config: cluster.Config("inventory_migrator"),
	})
	check(t, err)

	payAdmin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	invAdmin := connectAdmin(t, ctx, cluster.AdminDSN("inventory"))

	payAppPool := openPool(t, "payments", cluster.Config("payments_app"))
	payWorkerPool := openWorkerPool(t, "payments", cluster.Config("payments_worker"))

	brk := broker.StartPayments(t)

	relayBin := filepath.Join(t.TempDir(), "payments-relay")
	build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", relayBin, "../events/cmd/relay")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build payments relay: %v\n%s", err, out)
	}

	writeCfg := func(t *testing.T, jsCfg jetstream.Config) string {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"Postgres":  cluster.Config("payments_worker"),
			"JetStream": jsCfg,
		})
		check(t, err)
		p := filepath.Join(t.TempDir(), "relay.yaml")
		check(t, os.WriteFile(p, raw, 0o600))
		return p
	}

	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	onSettled, err := outcome.NewSettlementRecorder()
	check(t, err)

	tenant := uuid.NewV7()
	buyerPrincipal := uuid.NewV7()

	startPayment := func(t *testing.T, paymentID string, resID, orderID uuid.UUID) int64 {
		t.Helper()
		subCtx := t.Context()
		check(t, pgx.BeginFunc(subCtx, payAppPool, func(tx pgx.Tx) error {
			_, err := payenqueue.StartTx(subCtx, tx, inserter, payenqueue.Spec{
				PaymentID: paymentID, TenantID: tenant.String(), PrincipalID: buyerPrincipal.String(),
				ReservationID: resID.String(), OrderID: orderID.String(),
				AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_never_run",
				PayBy: time.Now().UTC().Add(5 * time.Minute),
			})
			return err
		}))
		var jobID int64
		check(t, payAdmin.QueryRow(subCtx, `SELECT id FROM app.river_job WHERE queue='payments' AND args->>'payment_id'=$1`, paymentID).Scan(&jobID))
		return jobID
	}

	recordSettledOutcome := func(t *testing.T, resID, orderID uuid.UUID, status payworker.ChargeStatus, declineCode string) (string, int64) {
		t.Helper()
		subCtx := t.Context()
		paymentID := uuid.NewV7().String()
		jobID := startPayment(t, paymentID, resID, orderID)
		if status == payworker.StatusSucceeded {
			_, err := payAdmin.Exec(subCtx, `UPDATE app.payments SET status='uncertain', dispatch_count=1,
				uncertain_since=now(), river_job_id=$2 WHERE payment_id=$1`, paymentID, jobID)
			check(t, err)
		}
		check(t, pgx.BeginFunc(subCtx, payWorkerPool, func(tx pgx.Tx) error {
			if status == payworker.StatusDeclined {
				return payworker.RejectBeforeDispatchTx(subCtx, tx, paymentID, jobID, declineCode, onSettled)
			}
			result := payworker.ChargeResult{Status: status, ProviderName: "simpay", ProviderChargeID: "chg_" + paymentID}
			_, err := payworker.ApplyProviderResultForJobTx(subCtx, tx, paymentID, result, onSettled, jobID, payworker.DirectAttempt)
			return err
		}))
		var eventID string
		var decidedAt time.Time
		var pubJobID int64
		var pub outbox.PublishEvent
		check(t, payAdmin.QueryRow(subCtx, `SELECT f.event_id::text, f.decided_at, j.id, j.args
			FROM app.payment_facts f JOIN app.payments p USING(payment_id)
			JOIN app.river_job j ON j.queue='publish' AND j.args->>'event_id'=f.event_id::text
			WHERE f.payment_id=$1 AND f.event_id=p.outcome_event_id AND f.decided_at=p.finalized_at`,
			paymentID).Scan(&eventID, &decidedAt, &pubJobID, &pub))
		message, err := pub.Open(pubJobID)
		check(t, err)
		if message.ID != eventID || !message.OccurredAt.Equal(decidedAt) || decidedAt.Nanosecond()%1000 != 0 {
			t.Fatal("publication differs from the recorded payment decision")
		}
		return eventID, pubJobID
	}

	invSub := runner.Subscriber{
		Owner:       "inventory",
		ServiceName: "inventory-subscriber",
		Stream:      subscriber.Stream,
		Subject:     string(subscriber.PaymentOutcome),
		CheckAccess: subscriber.CheckStockAccess,
		Apply:       subscriber.NewConsumerApply,
	}
	invSubCfg := func() runner.Config {
		return runner.Config{
			Postgres:        cluster.Config("inventory_worker"),
			JetStream:       brk.Config(broker.Subscriber),
			LogicalConsumer: subscriber.LogicalConsumer,
			Durable:         subscriber.DefaultDurable,
			Generation:      "g1",
		}
	}

	const sku = "RELAY-PAY-RECOVERY-1"
	_, err = invAdmin.Exec(ctx, "INSERT INTO app.stock_item (tenant_id, sku, available) VALUES ($1, $2, 0)", tenant, sku)
	check(t, err)
	seedReservation := func(t *testing.T) (uuid.UUID, uuid.UUID) {
		t.Helper()
		resID := uuid.NewV7()
		orderID := uuid.NewV7()
		_, err := invAdmin.Exec(t.Context(), `INSERT INTO app.stock_reservation
			(tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity)
			VALUES ($1,$2,$3,$4,$5,$6,1)`,
			tenant, resID, orderID, buyerPrincipal, uuid.NewV7(), sku)
		check(t, err)
		return resID, orderID
	}

	t.Run("maintains_retained_payment_jobs_without_executing_charges", func(t *testing.T) {
		subCtx := t.Context()
		stuckPayID := uuid.NewV7().String()
		pendingPayID := uuid.NewV7().String()
		stuckJobID := startPayment(t, stuckPayID, uuid.NewV7(), uuid.NewV7())
		pendingJobID := startPayment(t, pendingPayID, uuid.NewV7(), uuid.NewV7())
		_, err := payAdmin.Exec(subCtx, `UPDATE app.river_job
			SET state='running', attempt=1, attempted_at=now()-interval '2 minutes', attempted_by=ARRAY['dead-payment-worker']
			WHERE id=$1`, stuckJobID)
		check(t, err)

		r0, o0 := seedReservation(t)
		_, pubJobID := recordSettledOutcome(t, r0, o0, payworker.StatusSucceeded, "")

		relayProc := probe.StartProcess(t, probe.ProcessConfig{
			Env:       []string{},
			WaitDelay: 10 * time.Second,
		}, relayBin, "-f", writeCfg(t, brk.Config(broker.Publisher)))

		awaitSQLOrDone(t, subCtx, payAdmin, relayProc.Done(), relayProc.Wait, 20*time.Second, 25*time.Millisecond,
			`SELECT state='completed' AND metadata->'publication'->>'stream'='PAYMENTS'
				FROM app.river_job WHERE id=$1`, pubJobID)
		awaitSQLOrDone(t, subCtx, payAdmin, relayProc.Done(), relayProc.Wait, 20*time.Second, 25*time.Millisecond,
			`SELECT state='available' AND attempt=1 FROM app.river_job WHERE id=$1`, stuckJobID)

		var pendingState string
		var pendingAttempt int
		var stuckStatus, pendingStatus string
		check(t, payAdmin.QueryRow(subCtx, `SELECT
			(SELECT state::text FROM app.river_job WHERE id=$1),
			(SELECT attempt FROM app.river_job WHERE id=$1),
			(SELECT status FROM app.payments WHERE payment_id=$2),
			(SELECT status FROM app.payments WHERE payment_id=$3)`,
			pendingJobID, stuckPayID, pendingPayID).Scan(&pendingState, &pendingAttempt, &stuckStatus, &pendingStatus))
		if pendingState != "available" || pendingAttempt != 0 || stuckStatus != "pending" || pendingStatus != "pending" {
			t.Fatalf("relay unexpectedly executed payment job: pending=(%s,%d) statuses=(%s,%s)",
				pendingState, pendingAttempt, stuckStatus, pendingStatus)
		}

		if relayErr := relayProc.Stop(); relayErr != nil || relayProc.Stderr() != "" {
			t.Fatalf("payments-relay clean shutdown failed: err=%v stderr=%q", relayErr, relayProc.Stderr())
		}
	})

	t.Run("outage_lost_puback_and_stop_after_puback_deliver_one_inventory_effect", func(t *testing.T) {
		r1, o1 := seedReservation(t)
		r2, o2 := seedReservation(t)
		r3, o3 := seedReservation(t)

		t.Run("broker_outage_then_recovery", func(t *testing.T) {
			subCtx := t.Context()
			brk.Stop(t)
			restarted := false
			defer func() {
				if !restarted {
					brk.Restart(t)
				}
			}()
			eventID, jobID := recordSettledOutcome(t, r1, o1, payworker.StatusSucceeded, "")
			downCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			if err := paymentrelay.Runner(outcome.Publication()).Command("").Run(subCtx, downCfg); !errors.Is(err, jetstream.ErrUnavailable) {
				t.Fatalf("Run during broker outage = %v, want jetstream.ErrUnavailable", err)
			}
			var untouched bool
			check(t, payAdmin.QueryRow(subCtx, `SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
			if !untouched {
				t.Fatal("job modified during broker outage")
			}

			brk.Restart(t)
			restarted = true
			runCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			relayDone, relayErr, stopRelay := startBackground(t, subCtx, func(runCtx context.Context) error {
				return paymentrelay.Runner(outcome.Publication()).Command("").Run(runCtx, runCfg)
			})
			awaitSQLOrDone(t, subCtx, payAdmin, relayDone, relayErr, 20*time.Second, 25*time.Millisecond,
				`SELECT state='completed' AND metadata->'publication'->>'stream'='PAYMENTS' FROM app.river_job WHERE id=$1`, jobID)
			check(t, stopRelay())

			subDone, subErr, stopSub := startBackground(t, subCtx, func(runCtx context.Context) error {
				return invSub.Run(runCtx, invSubCfg())
			})
			awaitSQLOrDone(t, subCtx, invAdmin, subDone, subErr, 20*time.Second, 25*time.Millisecond,
				`SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
					AND (SELECT count(*)=1 AND bool_and(outcome='confirmed') FROM app.stock_reservation_decision WHERE tenant_id=$2 AND reservation_id=$3)`,
				eventID, tenant, r1)
			check(t, stopSub())
		})

		t.Run("lost_publish_confirmation_retried_with_same_event_and_one_effect", func(t *testing.T) {
			subCtx := t.Context()
			eventID, jobID := recordSettledOutcome(t, r2, o2, payworker.StatusSucceeded, "")
			var original outbox.PublishEvent
			check(t, payAdmin.QueryRow(subCtx, `SELECT args FROM app.river_job WHERE id=$1`, jobID).Scan(&original))
			wantMsg, err := broker.Message(original)
			check(t, err)

			pubClient, err := jetstream.Open(subCtx, brk.Config(broker.Publisher))
			check(t, err)
			t.Cleanup(pubClient.Conn.Close)

			var sends atomic.Int32
			var payloadMismatch atomic.Bool
			relayDone, relayErr, stopRelay := startBackground(t, subCtx, func(runCtx context.Context) error {
				return broker.RunRelay(runCtx, payWorkerPool, paymentrelay.Runner(outcome.Publication()), nil, func(workCtx context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
					if dst != original.Stream || m.Subject != wantMsg.Subject || m.Header.Get(js.MsgIDHeader) != eventID || !bytes.Equal(m.Data, wantMsg.Data) {
						payloadMismatch.Store(true)
						return nil, outbox.ErrInvalid
					}
					if sends.Add(1) == 1 {
						m.Reply = pubClient.Conn.NewInbox()
						m.Header.Set(js.ExpectedStreamHeader, dst)
						if err := pubClient.Conn.PublishMsg(m); err != nil {
							return nil, err
						}
						if err := pubClient.Conn.FlushWithContext(workCtx); err != nil {
							return nil, err
						}
						return nil, context.DeadlineExceeded
					}
					return pubClient.Publish(workCtx, dst, m)
				})
			})
			awaitSQLOrDone(t, subCtx, payAdmin, relayDone, relayErr, 20*time.Second, 25*time.Millisecond,
				`SELECT state='completed' AND attempt=2 AND errors[1]->>'error'='publication_unconfirmed'
					AND metadata->'publication'->>'stream'='PAYMENTS' AND (metadata->'publication'->>'sequence')::bigint > 0
					FROM app.river_job WHERE id=$1`, jobID)
			check(t, stopRelay())
			if payloadMismatch.Load() {
				t.Fatal("attempt altered payment event payload or headers")
			}

			var seq uint64
			check(t, payAdmin.QueryRow(subCtx, `SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE id=$1`, jobID).Scan(&seq))
			recClient, err := jetstream.Open(subCtx, brk.Config(broker.Recovery))
			check(t, err)
			t.Cleanup(recClient.Conn.Close)
			stream, err := recClient.JS.Stream(subCtx, subscriber.Stream)
			check(t, err)
			raw, err := stream.GetMsg(subCtx, seq)
			check(t, err)
			if raw.Header.Get("Nats-Msg-Id") != eventID || !bytes.Equal(raw.Data, wantMsg.Data) {
				t.Fatal("broker record differed from original payment outcome")
			}

			subDone, subErr, stopSub := startBackground(t, subCtx, func(runCtx context.Context) error {
				return invSub.Run(runCtx, invSubCfg())
			})
			awaitSQLOrDone(t, subCtx, invAdmin, subDone, subErr, 20*time.Second, 25*time.Millisecond,
				`SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
					AND (SELECT count(*)=1 AND bool_and(outcome='confirmed') FROM app.stock_reservation_decision WHERE tenant_id=$2 AND reservation_id=$3)
					AND NOT EXISTS (TABLE app.inbox_quarantine)`, eventID, tenant, r2)
			check(t, stopSub())
		})

		t.Run("stop_after_puback_before_completion_redelivers_with_single_release_effect", func(t *testing.T) {
			subCtx := t.Context()
			provClient, err := jetstream.Open(subCtx, brk.Config(broker.Provisioner))
			check(t, err)
			t.Cleanup(provClient.Conn.Close)
			provStream, err := provClient.JS.Stream(subCtx, subscriber.Stream)
			check(t, err)
			streamCfg := provStream.CachedInfo().Config
			origDuplicates := streamCfg.Duplicates
			streamCfg.Duplicates = 200 * time.Millisecond
			_, err = provClient.JS.UpdateStream(subCtx, streamCfg)
			check(t, err)
			t.Cleanup(func() {
				restoreCtx, cancelRestore := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
				defer cancelRestore()
				streamCfg.Duplicates = origDuplicates
				_, _ = provClient.JS.UpdateStream(restoreCtx, streamCfg)
			})

			eventID, jobID := recordSettledOutcome(t, r3, o3, payworker.StatusDeclined, "expired_before_dispatch")
			var original outbox.PublishEvent
			check(t, payAdmin.QueryRow(subCtx, `SELECT args FROM app.river_job WHERE id=$1`, jobID).Scan(&original))
			wantMsg, err := broker.Message(original)
			check(t, err)

			pubClient, err := jetstream.Open(subCtx, brk.Config(broker.Publisher))
			check(t, err)
			t.Cleanup(pubClient.Conn.Close)

			var firstSeq uint64
			firstCtx, interruptFirst := context.WithCancel(subCtx)
			defer interruptFirst()
			check(t, broker.RunRelay(firstCtx, payWorkerPool, paymentrelay.Runner(outcome.Publication()), nil, func(workCtx context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
				ack, err := pubClient.Publish(workCtx, dst, m)
				if err != nil {
					return nil, err
				}
				firstSeq = ack.Sequence
				interruptFirst()
				<-workCtx.Done()
				return nil, workCtx.Err()
			}))
			if firstSeq == 0 {
				t.Fatal("first publish did not obtain PubAck")
			}
			var uncompleted bool
			check(t, payAdmin.QueryRow(subCtx, `SELECT state IN ('available','retryable','scheduled') AND finalized_at IS NULL
				AND NOT metadata ? 'publication' FROM app.river_job WHERE id=$1`, jobID).Scan(&uncompleted))
			if !uncompleted {
				t.Fatal("job unexpectedly marked completed after stop before completion")
			}

			recClient, err := jetstream.Open(subCtx, brk.Config(broker.Recovery))
			check(t, err)
			t.Cleanup(recClient.Conn.Close)
			stream, err := recClient.JS.Stream(subCtx, subscriber.Stream)
			check(t, err)
			firstMsg, err := stream.GetMsg(subCtx, firstSeq)
			check(t, err)
			if wait := time.Until(firstMsg.Time.Add(streamCfg.Duplicates + 100*time.Millisecond)); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-subCtx.Done():
					timer.Stop()
					t.Fatal(subCtx.Err())
				}
			}

			tag, err := payAdmin.Exec(subCtx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE id=$1`, jobID)
			check(t, err)
			if tag.RowsAffected() != 1 {
				t.Fatalf("expected 1 updated relay job, got %d", tag.RowsAffected())
			}

			runCfg := relay.Config{
				Postgres:  cluster.Config("payments_worker"),
				JetStream: brk.Config(broker.Publisher),
			}
			relayDone, relayErr, stopRelay := startBackground(t, subCtx, func(runCtx context.Context) error {
				return paymentrelay.Runner(outcome.Publication()).Command("").Run(runCtx, runCfg)
			})
			awaitSQLOrDone(t, subCtx, payAdmin, relayDone, relayErr, 20*time.Second, 25*time.Millisecond,
				`SELECT state='completed' AND (metadata->'publication'->>'sequence')::bigint > $2
					FROM app.river_job WHERE id=$1`, jobID, firstSeq)
			check(t, stopRelay())

			var secondSeq uint64
			check(t, payAdmin.QueryRow(subCtx, `SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE id=$1`, jobID).Scan(&secondSeq))
			for _, seq := range []uint64{firstSeq, secondSeq} {
				raw, err := stream.GetMsg(subCtx, seq)
				check(t, err)
				if raw.Subject != wantMsg.Subject || raw.Header.Get("Nats-Msg-Id") != eventID || !bytes.Equal(raw.Data, wantMsg.Data) {
					t.Fatalf("sequence %d altered message content", seq)
				}
			}

			obsCons, err := recClient.JS.Consumer(subCtx, subscriber.Stream, subscriber.DefaultDurable)
			check(t, err)
			subDone, subErr, stopSub := startBackground(t, subCtx, func(runCtx context.Context) error {
				return invSub.Run(runCtx, invSubCfg())
			})
			ackCtx, cancelAck := context.WithTimeout(subCtx, 15*time.Second)
			defer cancelAck()
			pending := errors.New("redelivered sequence not acknowledged")
			var lastInfo *js.ConsumerInfo
			if _, err := backoff.Retry(ackCtx, func() (struct{}, error) {
				select {
				case <-subDone:
					if runErr := subErr(); runErr != nil {
						return struct{}{}, backoff.Permanent(fmt.Errorf("subscriber exited early: %w", runErr))
					}
					return struct{}{}, backoff.Permanent(errors.New("subscriber exited early"))
				default:
				}
				info, infoErr := obsCons.Info(ackCtx)
				if infoErr != nil {
					return struct{}{}, backoff.Permanent(infoErr)
				}
				lastInfo = info
				if info.AckFloor.Stream >= secondSeq && info.NumPending == 0 && info.NumAckPending == 0 {
					return struct{}{}, nil
				}
				return struct{}{}, pending
			}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
				t.Fatalf("subscriber did not acknowledge redelivered sequence %d: err=%v info=%+v", secondSeq, err, lastInfo)
			}
			check(t, stopSub())

			var (
				avail         int64
				inboxCount    int
				decisionCount int
				quarantineCnt int
			)
			check(t, invAdmin.QueryRow(subCtx, `SELECT
				(SELECT available FROM app.stock_item WHERE tenant_id=$1 AND sku=$2),
				(SELECT count(*) FROM app.inbox WHERE event_id=$3),
				(SELECT count(*) FROM app.stock_reservation_decision WHERE tenant_id=$1 AND reservation_id=$4 AND outcome='released'),
				(SELECT count(*) FROM app.inbox_quarantine)`,
				tenant, sku, eventID, r3).Scan(&avail, &inboxCount, &decisionCount, &quarantineCnt))
			if avail != 1 || inboxCount != 1 || decisionCount != 1 || quarantineCnt != 0 {
				t.Fatalf("expected single release effect after duplicate publish: avail=%d inbox=%d decision=%d quarantine=%d",
					avail, inboxCount, decisionCount, quarantineCnt)
			}
		})
	})
}

func TestPublishOnlyBoundPaymentFacts(t *testing.T) {
	for owner, runner := range map[string]relay.Setup{"payments": paymentrelay.Runner(outcome.Publication()), "paystripe": striperelay.Runner(outcome.Publication())} {
		t.Run(owner, func(t *testing.T) {
			ctx := t.Context()
			cluster := pgtest.Start(t)
			opts := payments.EventsMigrations()
			if owner == "paystripe" {
				opts = payments.StripeEventsMigrations()
			}
			cluster.Prepare(t, owner, strings.Join(opts.Roles, ","))
			opts.Config = cluster.Config(owner + "_migrator")
			_, err := migrate.Run(ctx, opts)
			check(t, err)
			admin := connectAdmin(t, ctx, cluster.AdminDSN(owner))
			pool := openWorkerPool(t, owner, cluster.Config(owner+"_worker"))
			id := uuid.NewV7().String()
			if owner == "paystripe" {
				_, err = admin.Exec(ctx, "INSERT INTO app.stripe_profile(account_id) VALUES ('acct_test')")
				check(t, err)
				_, err = admin.Exec(ctx, `INSERT INTO app.payments(payment_id,tenant_id,principal_id,reservation_id,order_id,amount_minor,currency,pay_by,stripe_account)
 VALUES ($1,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1500,'USD',now(),'acct_test')`, id)
				check(t, err)
			} else {
				id, _ = seedDispatched(t, admin)
			}
			publish, err := outcome.NewSettlementRecorder()
			check(t, err)
			apply := func(sink *payworker.SettlementRecorder) error {
				return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
					_, err := payworker.ApplyInquiryTx(ctx, tx, id, payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "shop", ProviderChargeID: "paid"}, sink)
					return err
				})
			}
			if apply(&payworker.SettlementRecorder{}) == nil {
				t.Fatal("fact committed without an obligation")
			}
			_, err = admin.Exec(ctx, "REVOKE INSERT ON app.payment_publications FROM "+owner+"_worker")
			check(t, err)
			if n, err := migrate.Run(ctx, opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
				t.Fatalf("unwritable binding accepted on migration rerun: applied=%d err=%v", n, err)
			}
			if apply(publish) == nil {
				t.Fatal("missing publication grant did not abort settlement")
			}
			var clean bool
			check(t, admin.QueryRow(ctx, `SELECT outcome_event_id IS NULL AND NOT EXISTS(TABLE app.payment_facts) AND NOT EXISTS (SELECT FROM app.river_job WHERE queue='publish') FROM app.payments WHERE payment_id=$1`, id).Scan(&clean))
			if !clean {
				t.Fatal("partial settlement survived a failed binding")
			}
			_, err = admin.Exec(ctx, "GRANT INSERT ON app.payment_publications TO "+owner+"_worker")
			check(t, err)
			if n, err := migrate.Run(ctx, opts); n != 0 || err != nil {
				t.Fatalf("repaired grant not recognized: applied=%d err=%v", n, err)
			}
			check(t, apply(publish))
			var raw []byte
			var jobID int64
			check(t, admin.QueryRow(ctx, `SELECT id,args FROM app.river_job WHERE queue='publish'`).Scan(&jobID, &raw))
			var pub outbox.PublishEvent
			check(t, json.Unmarshal(raw, &pub))
			check(t, runner.CheckAccess(ctx, pool))
			calls := 0
			worker := relay.Worker{Pool: pool, Verify: runner.Verify, Publish: func(_ context.Context, stream string, m *nats.Msg) (*js.PubAck, error) {
				calls++
				original, err := broker.Message(pub)
				check(t, err)
				if stream != "PAYMENTS" || m.Subject != original.Subject || !bytes.Equal(m.Data, original.Data) {
					t.Fatal("relay changed the publication")
				}
				return nil, js.ErrNoStreamResponse
			}}
			attempt := func(job int64, args outbox.PublishEvent, want error) {
				t.Helper()
				err := worker.Work(ctx, &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: job, Queue: outbox.Queue}, Args: args})
				if !errors.Is(err, want) {
					t.Fatalf("relay returned %v, want %v", err, want)
				}
			}
			attempt(jobID, pub, relay.ErrUnavailable)
			bound, err := pub.Open(jobID)
			check(t, err)
			productChecks := 0
			publication := outcome.Publication()
			publication.Verify = func(payworker.Outcome, outbox.Publication) error {
				productChecks++
				return nil
			}
			verify := publication.Verifier()
			check(t, verify(ctx, pool, bound))
			_, err = admin.Exec(ctx, `UPDATE app.payment_facts SET evidence_source='operator_asserted'`)
			check(t, err)
			fact, err := payworker.PublicationFact(ctx, pool, bound)
			check(t, err)
			if fact.EvidenceSource != payworker.EvidenceOperatorAsserted {
				t.Fatal("inconsistent evidence lost from diagnostics")
			}
			if err := verify(ctx, pool, bound); !errors.Is(err, outbox.ErrInvalid) || productChecks != 1 {
				t.Fatalf("invalid evidence reached product verification: checks=%d err=%v", productChecks, err)
			}
			attempt(jobID, pub, relay.ErrMismatch)
			_, err = admin.Exec(ctx, `UPDATE app.payment_facts SET evidence_source='provider_inquiry'`)
			check(t, err)
			attempt(jobID+1, pub, relay.ErrMismatch)
			changed := pub
			changed.Stream = "ELSEWHERE"
			attempt(jobID, changed, relay.ErrMismatch)
			_, err = admin.Exec(ctx, `UPDATE app.payment_publications SET binding_digest=decode(repeat('00',32),'hex')`)
			check(t, err)
			attempt(jobID, pub, relay.ErrMismatch)
			digest := sha256.Sum256(pub.Data)
			_, err = admin.Exec(ctx, `UPDATE app.payment_publications SET binding_digest=$1`, digest[:])
			check(t, err)
			_, err = admin.Exec(ctx, `UPDATE app.payment_facts SET decided_at=decided_at + interval '1 microsecond'`)
			check(t, err)
			attempt(jobID, pub, relay.ErrMismatch)
			_, err = admin.Exec(ctx, `UPDATE app.payment_facts SET decided_at=decided_at - interval '1 microsecond', provider_charge_id='another'`)
			check(t, err)
			attempt(jobID, pub, relay.ErrMismatch)
			_, err = admin.Exec(ctx, `DELETE FROM app.payment_publications`)
			check(t, err)
			attempt(jobID, pub, relay.ErrMissing)
			if calls != 1 || runner.CheckAccess(ctx, pool) == nil {
				t.Fatal("unbound publication admitted")
			}
		})
	}
}
