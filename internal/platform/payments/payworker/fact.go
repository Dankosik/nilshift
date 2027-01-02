package payworker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/service/strict"
)

// Outcome is an immutable finalized payment fact recorded in app.payment_facts
// and optionally published to the outbox.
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

// Valid reports whether o has valid UUIDs, terminal status, consistent decline
// code, and provider proof matching its EvidenceSource.
func (o Outcome) Valid() bool {
	if !strict.ValidUUID(o.EventID) || !strict.ValidUUID(o.TenantID) || !strict.ValidUUID(o.PaymentID) ||
		!strict.ValidUUID(o.ReservationID) || !strict.ValidUUID(o.OrderID) || o.DecidedAt.IsZero() {
		return false
	}
	switch o.Status {
	case StatusSucceeded:
		if o.DeclineCode != "" {
			return false
		}
	case StatusDeclined:
		if !strict.CleanBounded(o.DeclineCode, MaxDeclineCodeBytes) {
			return false
		}
	default:
		return false
	}
	switch o.EvidenceSource {
	case EvidenceProviderDirect, EvidenceProviderInquiry, EvidenceOperatorVerified:
		return ValidProviderProof(o.ProviderName, o.ProviderChargeID)
	case EvidencePreSendRejected, EvidenceOperatorAsserted:
		return o.Status == StatusDeclined && o.ProviderName == "" && o.ProviderChargeID == ""
	default:
		return false
	}
}

// SettlementRecorder inserts immutable Outcome rows into app.payment_facts and,
// when configured by SettlementPlan, records outbox publications and runs
// post-settlement hooks in the same transaction.
type SettlementRecorder struct {
	publish func(context.Context, pgx.Tx, Outcome) error
	after   func(context.Context, pgx.Tx, Outcome) error
}

const (
	insertFactSQL = `INSERT INTO app.payment_facts (
		event_id, payment_id, tenant_id, reservation_id, order_id, outcome,
		provider_name, provider_charge_id, decline_code, evidence_source, decided_at
	)
	SELECT
		@event_id, @payment_id, @tenant_id, @reservation_id, @order_id, @outcome,
		@provider_name, @provider_charge_id, @decline_code, @evidence_source, @decided_at
	WHERE (SELECT mode FROM app.settlement_mode) = @mode`

	factAccessSQL = `SELECT
		has_column_privilege('app.payment_facts', 'event_id', 'SELECT')
		AND has_column_privilege('app.payment_facts', 'payment_id', 'SELECT')
		AND bool_and(has_column_privilege('app.payment_facts', col, 'INSERT'))
	FROM unnest(ARRAY[
		'event_id', 'payment_id', 'tenant_id', 'reservation_id', 'order_id', 'outcome',
		'provider_name', 'provider_charge_id', 'decline_code', 'evidence_source', 'decided_at'
	]) AS col`
)

func (r *SettlementRecorder) recordTx(ctx context.Context, tx pgx.Tx, o Outcome) error {
	o.DecidedAt = o.DecidedAt.UTC().Truncate(time.Microsecond)
	if !o.Valid() {
		return ErrInvalidReply
	}
	mode := paymentstate.SettlementLocal
	if r.publish != nil {
		mode = paymentstate.SettlementEvents
	}
	tag, err := tx.Exec(ctx, insertFactSQL, pgx.StrictNamedArgs{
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

// CheckFactAccess verifies worker SELECT/INSERT privileges on app.payment_facts.
func CheckFactAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "payments_fact", factAccessSQL)
}

func nullableText(s string) *string {
	if s == "" {
		return nil
	}
	return new(s)
}
