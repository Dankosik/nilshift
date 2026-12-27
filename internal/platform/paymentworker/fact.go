package payworker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
)

type Outcome struct {
	EventID          string
	TenantID         string
	PaymentID        string
	ReservationID    string
	OrderID          string
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
	EvidenceSource   string
	DecidedAt        time.Time
}

type SettlementRecorder struct {
	publish func(context.Context, pgx.Tx, Outcome) error
	after   func(context.Context, pgx.Tx, Outcome) error
}

func (r *SettlementRecorder) RecordTx(ctx context.Context, tx pgx.Tx, o Outcome) error {
	o.DecidedAt = o.DecidedAt.UTC().Truncate(time.Microsecond)
	mode := paymentstate.SettlementLocal
	if r.publish != nil {
		mode = paymentstate.SettlementEvents
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.payment_facts
		(event_id, payment_id, tenant_id, reservation_id, order_id, outcome,
		 provider_name, provider_charge_id, decline_code, evidence_source, decided_at)
		SELECT @event_id, @payment_id, @tenant_id, @reservation_id, @order_id, @outcome,
			@provider_name, @provider_charge_id, @decline_code, @evidence_source, @decided_at WHERE (SELECT mode FROM app.settlement_mode) = @mode`, pgx.StrictNamedArgs{
		"mode":               mode,
		"event_id":           o.EventID,
		"payment_id":         o.PaymentID,
		"tenant_id":          o.TenantID,
		"reservation_id":     o.ReservationID,
		"order_id":           o.OrderID,
		"outcome":            string(o.Status),
		"provider_name":      nullableText(o.ProviderName),
		"provider_charge_id": nullableText(o.ProviderChargeID),
		"decline_code":       nullableText(o.DeclineCode),
		"evidence_source":    o.EvidenceSource,
		"decided_at":         o.DecidedAt,
	})
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return jobs.ErrRegistry
	}
	if r.publish != nil {
		if err := r.publish(ctx, tx, o); err != nil {
			return err
		}
	}
	if r.after != nil {
		if err := r.after(ctx, tx, o); err != nil {
			return err
		}
	}
	if r.publish != nil {
		return verifyPublicationTx(ctx, tx, o.EventID)
	}
	return nil
}

func CheckFactAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "payments_fact", `SELECT has_column_privilege('app.payment_facts', 'event_id', 'SELECT')
		AND has_column_privilege('app.payment_facts', 'payment_id', 'SELECT')
		AND bool_and(has_column_privilege('app.payment_facts', col, 'INSERT'))
		FROM unnest(ARRAY['event_id','payment_id','tenant_id','reservation_id','order_id','outcome',
			'provider_name','provider_charge_id','decline_code','evidence_source','decided_at']) AS col`)
}

func nullableText(s string) *string {
	if s == "" {
		return nil
	}
	return new(s)
}
