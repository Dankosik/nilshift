//go:build integration

package integration_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPaymentRecoveryDiagnostics(t *testing.T) {
	ctx := t.Context()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := paymentschema.LocalMigrations()
	opts.Config = c.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	reader := pgtest.DiagnosticReader(t, db, "payments_saga.sql")
	worker := openWorkerPool(t, "payments", c.Config("payments_worker"))
	id := uuid.NewV7().String()
	_, err = db.Exec(ctx, `INSERT INTO app.payments
 (payment_id,tenant_id,principal_id,reservation_id,order_id,amount_minor,currency,payment_token,pay_by,created_at)
 VALUES ($1,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1200,'USD','tok_pending',now(),now()-interval '5 minutes')`, id)
	check(t, err)
	assertMissing := func(missing bool) {
		t.Helper()
		var matches bool
		check(t, reader.QueryRow(ctx, `SELECT pending_without_job=$2 AND (pending_without_job_for IS NOT NULL)=$2
 AND (pending_without_job_for IS NULL OR pending_without_job_for>=interval '5 minutes') AND overdue_for IS NULL
 FROM diagnostics.payments_saga WHERE payment_id=$1`, id, missing).Scan(&matches))
		if !matches {
			t.Fatalf("expected pending_without_job=%t", missing)
		}
	}
	assertMissing(true)
	_, err = db.Exec(ctx, `INSERT INTO app.river_job(kind,queue,args,state,max_attempts,finalized_at)
 SELECT 'payment_settle_v1','payments',jsonb_build_object('payment_id',$1::uuid),state,1,
 CASE WHEN state='cancelled' THEN now() END FROM unnest(ARRAY['available','cancelled']::app.river_job_state[]) AS state`, id)
	check(t, err)
	assertMissing(false)
	_, err = db.Exec(ctx, `UPDATE app.river_job SET state='pending' WHERE state='available'`)
	check(t, err)
	assertMissing(true)
	_, err = db.Exec(ctx, `UPDATE app.river_job SET state='scheduled' WHERE state='pending'`)
	check(t, err)
	assertMissing(false)
	_, err = db.Exec(ctx, `UPDATE app.river_job SET state='discarded',finalized_at=now() WHERE state='scheduled'`)
	check(t, err)
	assertMissing(true)
	uncertain, _ := seedDispatched(t, db)
	for range 2 {
		charged, _ := seedDispatched(t, db)
		_, err = db.Exec(ctx, `UPDATE app.payments SET status='processing',provider_name='demo',provider_charge_id=payment_id::text,poll_until=now() WHERE payment_id=$1`, charged)
		check(t, err)
	}
	for _, want := range []int64{1, 1, 0} {
		cleanup, cancel := context.WithTimeout(ctx, time.Second)
		n, err := payworker.ClearProcessingTokens(cleanup, worker, 1)
		cancel()
		if err != nil || n != want {
			t.Fatalf("cleanup: %d rows, %v, want %d", n, err, want)
		}
	}
	var preserved bool
	check(t, db.QueryRow(ctx, `SELECT count(*)=4 AND bool_and((payment_token IS NOT NULL)=(payment_id IN ($1,$2)))
 AND bool_and(status<>'processing' OR (provider_charge_id=payment_id::text AND poll_until IS NOT NULL)) FROM app.payments`, id, uncertain).Scan(&preserved))
	if !preserved {
		t.Fatal("cleanup changed dispatchable credentials or settlement evidence")
	}
}
