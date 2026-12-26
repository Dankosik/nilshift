//go:build integration

package database_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	orders "example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestOutboxCoverage(t *testing.T) {
	c := pgtest.Start(t)
	t.Run("orders", func(t *testing.T) {
		c.Provision(t, fixture+"/orders", "orders", "app,worker")
		db := connect(t, c.AdminDSN("orders"))
		reader := pgtest.DiagnosticReader(t, db, "outbox_orders.sql")
		pool := openPool(t, c, "orders_app")
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		check(t, orders.Save(ctx, pool, uuid.NewV7().String()))
		const matched = "SELECT coverage='job_event' AND expected_count=1 AND missing_count=0 FROM diagnostics.outbox_orders_coverage"
		const missing = "SELECT expected_count=1 AND missing_count=1 FROM diagnostics.outbox_orders_coverage"
		assert(t, reader, matched)
		sql(t, db, `CREATE TEMP TABLE saved AS SELECT * FROM app.river_job WHERE queue='publish';
			DELETE FROM app.river_job WHERE queue='publish'`)
		assert(t, reader, missing)
		sql(t, db, "INSERT INTO app.river_job(queue,kind,max_attempts,args) SELECT queue,kind,max_attempts,args FROM saved")
		assert(t, reader, missing)
		sql(t, db, "INSERT INTO app.river_job SELECT * FROM saved")
		assert(t, reader, matched)
		sql(t, db, `UPDATE app.river_job SET args=args || jsonb_build_object('event_id',gen_random_uuid()) WHERE queue='publish'`)
		assert(t, reader, missing)
		deny(t, reader, "SELECT args FROM app.river_job")
		deny(t, reader, "SELECT intent FROM app.draft_request")
	})
	t.Run("projection", func(t *testing.T) {
		c.Provision(t, fixture+"/projection", "projection", "worker")
		db := connect(t, c.AdminDSN("projection"))
		reader := pgtest.DiagnosticReader(t, db, "outbox_projection.sql")
		sql(t, db, `INSERT INTO app.projection_changes(logical_consumer, event_id, entity, revision, delivery, status)
			SELECT 'projection', gen_random_uuid(), gen_random_uuid(), 2, '{"payload":"private_delivery_canary"}', s
			FROM unnest(ARRAY['conflict','pending']) s`)
		assert(t, reader, "SELECT expected_count=0 AND missing_count=0 FROM diagnostics.outbox_projection_coverage")
		sql(t, db, `UPDATE app.projection_changes SET status='applied', continuation_id=gen_random_uuid(),
			publication_job_id=42, publication_binding=sha256('test') WHERE status='pending'`)
		const missing = "SELECT expected_count=1 AND missing_count=1 FROM diagnostics.outbox_projection_coverage"
		assert(t, reader, missing)
		sql(t, db, `INSERT INTO app.river_job(id,queue,kind,max_attempts,args)
			SELECT 42,'publish','publish_event_v1',1,jsonb_build_object('event_id',event_id,'destination','PROJECTIONS')
			FROM app.projection_changes WHERE status='applied'`)
		assert(t, reader, missing)
		sql(t, db, `UPDATE app.river_job SET args=args || jsonb_build_object('event_id',c.continuation_id)
			FROM app.projection_changes c WHERE c.status='applied'`)
		assert(t, reader, "SELECT coverage='job_event' AND expected_count=1 AND missing_count=0 FROM diagnostics.outbox_projection_coverage")
		sql(t, db, "UPDATE app.river_job SET id=43")
		assert(t, reader, missing)
		deny(t, reader, "SELECT delivery FROM app.projection_changes")
	})
	t.Run("payments", func(t *testing.T) {
		c.Provision(t, "../../../examples/payments/events", "payments", "app,worker")
		db := connect(t, c.AdminDSN("payments"))
		reader := pgtest.DiagnosticReader(t, db, "outbox_payments.sql")
		sql(t, db, `INSERT INTO app.payments(payment_id,tenant_id,principal_id,reservation_id,order_id,amount_minor,
			currency,pay_by,status,decline_code,evidence_source,outcome_event_id,finalized_at)
			VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1,
				'USD',now(),'declined','declined','provider_direct',gen_random_uuid(),now());
			INSERT INTO app.payment_facts(payment_id,tenant_id,reservation_id,order_id,event_id,outcome,decline_code,evidence_source)
			SELECT payment_id,tenant_id,reservation_id,order_id,outcome_event_id,status,decline_code,evidence_source FROM app.payments`)
		const unknown = `SELECT settlement_mode IS NOT DISTINCT FROM $1 AND coverage='unknown' AND historical_coverage='unknown'
			AND expected_count IS NULL AND missing_count IS NULL FROM diagnostics.outbox_payments_coverage`
		assertSQL(t, t.Context(), reader, unknown, "events")
		sql(t, reader, "BEGIN READ ONLY; SET LOCAL app.payments_fact_history_mode = 'mixed'")
		assertSQL(t, t.Context(), reader, unknown, "events")
		sql(t, reader, "SET LOCAL app.payments_fact_history_mode = 'events'")
		sql(t, db, "UPDATE app.settlement_mode SET mode='local'")
		assertSQL(t, t.Context(), reader, unknown, "local")
		sql(t, reader, "SET LOCAL app.payments_fact_history_mode = 'local'")
		assert(t, reader, "SELECT coverage='not_required' AND expected_count=0 AND missing_count=0 FROM diagnostics.outbox_payments_coverage")
		sql(t, db, "UPDATE app.settlement_mode SET mode='events'")
		assertSQL(t, t.Context(), reader, unknown, "events")
		sql(t, reader, "SET LOCAL app.payments_fact_history_mode = 'events'")
		const missing = `SELECT coverage='event_only' AND historical_coverage='events'
			AND expected_count=1 AND missing_count=1 FROM diagnostics.outbox_payments_coverage`
		assert(t, reader, missing)
		sql(t, db, `INSERT INTO app.river_job(queue,kind,max_attempts,args)
			SELECT 'publish','publish_event_v1',1,jsonb_build_object('event_id',event_id,'destination','OTHER') FROM app.payment_facts`)
		assert(t, reader, missing)
		sql(t, db, `UPDATE app.river_job SET args=args || '{"destination":"PAYMENTS"}'`)
		assert(t, reader, "SELECT expected_count=1 AND missing_count=0 FROM diagnostics.outbox_payments_coverage")
		assert(t, reader, "SELECT event_id IS NOT NULL FROM diagnostics.outbox_payments")
		sql(t, db, `UPDATE app.river_job SET args=args || jsonb_build_object('event_id',repeat('-',36))`)
		assert(t, reader, "SELECT event_id IS NULL FROM diagnostics.outbox_payments")
		assert(t, reader, missing)
		sql(t, reader, "COMMIT")
		assertSQL(t, t.Context(), reader, unknown, "events")
		sql(t, db, "DELETE FROM app.settlement_mode")
		assertSQL(t, t.Context(), reader, unknown, nil)
	})
	t.Run("invitations", func(t *testing.T) {
		c.Provision(t, "../../../examples/invitations/events", "invitations", "app,worker")
		db := connect(t, c.AdminDSN("invitations"))
		reader := pgtest.DiagnosticReader(t, db, "outbox_invitations.sql")
		sql(t, db, `INSERT INTO app.river_job(queue,kind,max_attempts,args,metadata)
			VALUES ('publish','publish_event_v1',1,'{"destination":"INVITATIONS","payload_base64":"private_canary"}',
				'{"publication":{"stream":"private_canary","sequence":"private_canary","duplicate":"private_canary"}}')`)
		assert(t, reader, `SELECT to_jsonb(d)::text NOT LIKE '%private_canary%' FROM diagnostics.outbox_invitations d`)
		sql(t, db, `UPDATE app.river_job SET args=args || jsonb_build_object('event_id', repeat('-',36))`)
		assert(t, reader, "SELECT event_id IS NULL FROM diagnostics.outbox_invitations")
		sql(t, db, `UPDATE app.river_job SET args=args || jsonb_build_object('event_id', gen_random_uuid()),
			metadata='{"publication":{"stream":"INVITATIONS","sequence":5,"duplicate":false}}'`)
		assert(t, reader, `SELECT event_id IS NOT NULL AND published_stream='INVITATIONS' AND published_sequence='5' AND published_duplicate='false'
			FROM diagnostics.outbox_invitations`)
		assert(t, reader, "SELECT coverage='unknown' AND missing_count IS NULL AND expected_count IS NULL FROM diagnostics.outbox_invitations_coverage")
	})
}
