//go:build integration

package integration_test

import (
	"testing"
	"uuid"

	"example.com/backend/internal/platform/paymentschema"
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
}
