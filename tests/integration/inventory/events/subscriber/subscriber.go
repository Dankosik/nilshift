package subscriber

import (
	"context"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	v1 "example.com/backend/tests/integration/payments/events/gen/events/payments/v1"
)

const (
	Stream                      = "PAYMENTS"
	LogicalConsumer             = "inventory.payment_outcome"
	DefaultDurable              = "INVENTORY_PAYMENT_OUTCOME"
	subscriberID                = "5398f6be-e70f-8df7-b275-fa47a31f9364"
	maxProviderNameOutcomeBytes = 64
	maxDeclineCodeBytes         = 128
	maxProviderChargeIDBytes    = 256

	accessSQL = `SELECT ` + postgres.WritableSQL + `
		AND has_column_privilege('app.stock_item','available','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.stock_item',col,'SELECT'))
		     FROM unnest(ARRAY['tenant_id','sku','available']) col)
		AND (SELECT bool_and(has_column_privilege('app.stock_reservation',col,'SELECT'))
		     FROM unnest(ARRAY['tenant_id','reservation_id','order_id','sku','quantity']) col)
		AND (SELECT bool_and(has_column_privilege('app.stock_reservation_decision',col,'SELECT')
		     AND has_column_privilege('app.stock_reservation_decision',col,'INSERT'))
		     FROM unnest(ARRAY['tenant_id','reservation_id','principal_id','request_key','outcome','reason','evidence_ref']) col)`
)

var PaymentOutcome = event.Subject("payments.outcome.v1")

type Outcome struct {
	EventID       uuid.UUID
	TenantID      uuid.UUID
	ReservationID uuid.UUID
	OrderID       uuid.UUID
	Outcome       string
	Reason        string
	EvidenceRef   string
}

func Decode(msg event.Message) (event.Identity, Outcome, error) {
	id, pb, err := PaymentOutcome.DecodeProto[v1.PaymentOutcome](msg)
	if err != nil {
		return event.Identity{}, Outcome{}, err
	}
	if id.Revision != 1 {
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	eventID, ok := strict.ParseUUID(id.ID)
	if !ok {
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	tenantID, okTenant := strict.ParseUUID(pb.GetTenantId())
	paymentID, okPay := strict.ParseUUID(pb.GetPaymentId())
	reservationID, okRes := strict.ParseUUID(pb.GetReservationId())
	orderID, okOrder := strict.ParseUUID(pb.GetOrderId())
	if !okTenant || !okPay || !okRes || !okOrder || id.Entity != pb.GetReservationId() {
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	outcome, reason, err := stockDecision(pb)
	if err != nil {
		return event.Identity{}, Outcome{}, err
	}
	return id, Outcome{
		EventID:       eventID,
		TenantID:      tenantID,
		ReservationID: reservationID,
		OrderID:       orderID,
		Outcome:       outcome,
		Reason:        reason,
		EvidenceRef:   "payment:" + paymentID.String() + ":" + eventID.String(),
	}, nil
}

func stockDecision(pb *v1.PaymentOutcome) (string, string, error) {
	evidence := pb.GetEvidenceSource()
	switch pb.GetStatus() {
	case v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED:
		if !isProviderEvidence(evidence) || !validProviderProof(pb) || pb.GetDeclineCode() != "" {
			return "", "", inbox.ErrInvalid
		}
		return "confirmed", "payment_settled", nil
	case v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED:
		if !strict.CleanBounded(pb.GetDeclineCode(), maxDeclineCodeBytes) {
			return "", "", inbox.ErrInvalid
		}
		switch {
		case isProviderEvidence(evidence):
			if !validProviderProof(pb) {
				return "", "", inbox.ErrInvalid
			}
			return "released", "payment_declined", nil
		case evidence == "pre_send_rejected" || evidence == "operator_asserted":
			if pb.GetProviderName() != "" || pb.GetProviderChargeId() != "" {
				return "", "", inbox.ErrInvalid
			}
			return "released", "cancelled_before_payment", nil
		default:
			return "", "", inbox.ErrInvalid
		}
	default:
		return "", "", inbox.ErrInvalid
	}
}

func NewConsumerApply(logicalConsumer string) (inbox.Handler, error) {
	if logicalConsumer != LogicalConsumer {
		return inbox.Handler{}, inbox.ErrConfig.Field("LogicalConsumer", configerr.Conflict)
	}
	return inbox.HandleVerified(logicalConsumer, Decode, func(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, _ event.Identity, fact Outcome) error {
		tag, err := tx.Exec(ctx, `INSERT INTO app.stock_reservation_decision
			(tenant_id,reservation_id,principal_id,request_key,outcome,reason,evidence_ref)
			SELECT tenant_id,reservation_id,$4,$5,$6,$7,$8 FROM app.stock_reservation
			WHERE tenant_id=$1 AND reservation_id=$2 AND order_id=$3 ON CONFLICT DO NOTHING`,
			fact.TenantID, fact.ReservationID, fact.OrderID, subscriberID, fact.EventID, fact.Outcome, fact.Reason, fact.EvidenceRef)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			ok, err := matchDecision(ctx, tx, fact)
			if err == nil && !ok {
				return inbox.ErrConflict
			}
			return err
		}
		if fact.Outcome == "released" {
			tag, err = tx.Exec(ctx, `UPDATE app.stock_item i SET available=i.available+r.quantity
				FROM app.stock_reservation r WHERE r.tenant_id=$1 AND r.reservation_id=$2
				AND i.tenant_id=r.tenant_id AND i.sku=r.sku`, fact.TenantID, fact.ReservationID)
			if err == nil && tag.RowsAffected() != 1 {
				return inbox.ErrConflict
			}
		}
		return err
	}, matchDecision), nil
}

func Verify(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
	id, fact, err := Decode(d.Message)
	if err != nil {
		return err
	}
	found, err := d.Match(ctx, tx, id)
	if err != nil {
		return err
	}
	if !found || d.LogicalConsumer != LogicalConsumer {
		return inbox.ErrConflict
	}
	matched, err := matchDecision(ctx, tx, fact)
	if err == nil && !matched {
		return inbox.ErrConflict
	}
	return err
}

func matchDecision(ctx context.Context, tx pgx.Tx, fact Outcome) (bool, error) {
	var matched bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.stock_reservation r JOIN app.stock_reservation_decision d USING (tenant_id,reservation_id)
		WHERE r.tenant_id=$1 AND r.reservation_id=$2 AND r.order_id=$3 AND d.principal_id=$4
		AND d.request_key=$5 AND d.outcome=$6 AND d.reason=$7 AND d.evidence_ref=$8)`,
		fact.TenantID, fact.ReservationID, fact.OrderID, subscriberID, fact.EventID, fact.Outcome, fact.Reason, fact.EvidenceRef).Scan(&matched)
	return matched, err
}

func CheckStockAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, accessSQL)
}

func isProviderEvidence(s string) bool {
	return s == "provider_direct" || s == "provider_inquiry" || s == "operator_verified"
}

func validProviderProof(pb *v1.PaymentOutcome) bool {
	return strict.CleanBounded(pb.GetProviderName(), maxProviderNameOutcomeBytes) &&
		strict.CleanBounded(pb.GetProviderChargeId(), maxProviderChargeIDBytes)
}
