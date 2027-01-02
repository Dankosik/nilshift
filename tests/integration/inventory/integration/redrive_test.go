//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/inventory/events/subscriber"
	v1 "example.com/backend/tests/integration/payments/events/gen/events/payments/v1"
)

func TestRedriveVerifiesExistingEffect(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../events")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("inventory"))
	check(err)
	defer admin.Close(ctx)
	pool, err := postgres.NewWorkerPool(ctx, "inventory", cluster.Config("inventory_worker"))
	check(err)
	defer pool.Close()
	reader := pgtest.DiagnosticReader(t, admin, "tests/diagnostics/sql/inventory_saga.sql", "inbox_diagnostics.sql")
	var allowed bool
	check(pool.QueryRow(ctx, `SELECT has_column_privilege('app.stock_reservation','principal_id','SELECT')
		OR has_column_privilege('app.stock_reservation','request_key','SELECT')`).Scan(&allowed))
	if allowed {
		t.Fatal("subscriber can read the original caller or key")
	}
	exec := func(sql string, args ...any) { t.Helper(); _, err := admin.Exec(ctx, sql, args...); check(err) }
	tenant, reservation, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	exec("INSERT INTO app.stock_item VALUES ($1,'last',0)", tenant)
	exec(`INSERT INTO app.stock_reservation (tenant_id,reservation_id,order_id,principal_id,request_key,sku,quantity)
 VALUES ($1,$2,$3,gen_random_uuid(),gen_random_uuid(),'last',1)`, tenant, reservation, order)
	o := event.Occurrence{Entity: reservation.String(), Revision: 1, OccurredAt: time.Now()}
	msg, err := subscriber.PaymentOutcome.EncodeProto(uuid.NewV7().String(), o, &v1.PaymentOutcome{
		TenantId: tenant.String(), ReservationId: reservation.String(), OrderId: order.String(), PaymentId: uuid.NewV7().String(),
		Status: v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED, EvidenceSource: "pre_send_rejected", DeclineCode: "expired",
	})
	check(err)
	d := inbox.Delivery{Message: msg, LogicalConsumer: subscriber.LogicalConsumer, Stream: subscriber.Stream, Generation: "one", Sequence: 1}
	handler, err := subscriber.NewConsumerApply(d.LogicalConsumer)
	check(err)
	q, err := handler.CaptureMissing(ctx, pool, d)
	check(err)
	id, fact, err := subscriber.Decode(msg)
	check(err)
	var visible bool
	check(reader.QueryRow(ctx, `SELECT failure_code='missing' AND resolution_state='investigating'
		AND NOT to_jsonb(q) ? 'original_payload' FROM diagnostics.inbox_quarantine q
		WHERE quarantine_id=$1 AND event_id=$2 AND logical_consumer=$3`, q, fact.EventID, d.LogicalConsumer).Scan(&visible))
	if !visible {
		t.Fatal("unexpected quarantine state or exposed payload")
	}
	exec("REVOKE UPDATE (available) ON app.stock_item FROM inventory_worker")
	if subscriber.CheckStockAccess(ctx, pool) == nil || inbox.Redrive(ctx, pool, q, handler) == nil {
		t.Fatal("accepted a delivery without access")
	}
	state := func(want int, quarantine string) {
		t.Helper()
		var ok bool
		check(admin.QueryRow(ctx, `SELECT available=$1 AND (SELECT count(*) FROM app.inbox)=$1 AND
  (SELECT count(*) FROM app.stock_reservation_decision)=$1 AND
  (SELECT count(*)=1 AND bool_and(resolution_state=$2) FROM app.inbox_quarantine) FROM app.stock_item`, want, quarantine).Scan(&ok))
		if !ok {
			t.Fatalf("expected %d committed effects and receipts, quarantine %s", want, quarantine)
		}
	}
	state(0, "investigating")
	exec("GRANT UPDATE (available) ON app.stock_item TO inventory_worker")
	check(subscriber.CheckStockAccess(ctx, pool))
	verify := func() error {
		return pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
			return handler.VerifyTx(ctx, tx, d)
		})
	}
	exec("REVOKE SELECT (evidence_ref) ON app.stock_reservation_decision FROM inventory_worker")
	if err := verify(); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("verification without a receipt: %v", err)
	}
	state(0, "investigating")
	check(inbox.Process(ctx, pool, d, handler))
	check(inbox.Process(ctx, pool, d, handler))
	exec("UPDATE app.inbox SET payload_sha256=repeat('0',64)")
	if err := verify(); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("verification with a different receipt: %v", err)
	}
	exec("UPDATE app.inbox SET payload_sha256=$1", id.DigestHex())
	err = verify()
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "42501" {
		t.Fatalf("verification without decision access: %v", err)
	}
	exec("GRANT SELECT (evidence_ref) ON app.stock_reservation_decision TO inventory_worker")
	exec("UPDATE app.stock_reservation_decision SET evidence_ref='conflicting'")
	if err := verify(); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("verification with contradictory evidence: %v", err)
	}
	if err := inbox.Redrive(ctx, pool, q, handler); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("wrong surviving effect: %v", err)
	}
	exec("UPDATE app.stock_reservation_decision SET evidence_ref=$1", fact.EvidenceRef)
	check(verify())
	state(1, "investigating")
	check(inbox.Redrive(ctx, pool, q, handler))
	state(1, "resolved_redriven")
	d.Generation = "two"
	check(inbox.Process(ctx, pool, d, handler))
	state(1, "resolved_redriven")
	check(reader.QueryRow(ctx, `SELECT r.decision_outcome='released' AND r.sku_available=1 AND r.held_for IS NULL
		AND NOT (to_jsonb(r) ?| ARRAY['principal_id','request_key','evidence_ref'])
		AND i.stream='PAYMENTS' AND i.stream_generation='one' AND i.stream_sequence=1
		AND NOT EXISTS (SELECT FROM diagnostics.inbox_quarantine)
		FROM diagnostics.inventory_saga r JOIN diagnostics.inbox_receipts i ON i.event_id=r.decision_event_id
		WHERE r.reservation_id=$1 AND i.event_id=$2 AND i.logical_consumer=$3`, reservation, fact.EventID, d.LogicalConsumer).Scan(&visible))
	if !visible {
		t.Fatal("unexpected receipt, decision or resolved quarantine in diagnostics")
	}
}
