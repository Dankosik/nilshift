package outcome

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/record"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/tests/integration/payments/events/contract"
	v1 "example.com/backend/tests/integration/payments/events/gen/events/payments/v1"
)

var ErrInvalid = errors.New("payment_outcome_invalid")

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return payworker.CheckPublicationAccess(ctx, pool)
}

func payload(o payworker.Outcome) (*v1.PaymentOutcome, error) {
	if !o.Valid() {
		return nil, ErrInvalid
	}
	var status v1.PaymentOutcomeStatus
	switch o.Status {
	case payworker.StatusSucceeded:
		status = v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED
	case payworker.StatusDeclined:
		status = v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED
	default:
		return nil, ErrInvalid
	}
	return &v1.PaymentOutcome{
		TenantId:         o.TenantID,
		PaymentId:        o.PaymentID,
		ReservationId:    o.ReservationID,
		OrderId:          o.OrderID,
		Status:           status,
		EvidenceSource:   o.EvidenceSource,
		ProviderName:     o.ProviderName,
		ProviderChargeId: o.ProviderChargeID,
		DeclineCode:      o.DeclineCode,
	}, nil
}

func Encode(o payworker.Outcome) (event.Message, error) {
	body, err := payload(o)
	if err != nil {
		return event.Message{}, err
	}
	msg, err := contract.Outcome.Encode(o.EventID, event.Occurrence{Entity: o.ReservationID, Revision: 1, OccurredAt: o.DecidedAt}, body)
	if errors.Is(err, event.ErrInvalid) {
		return event.Message{}, ErrInvalid
	}
	return msg, err
}

func NewSettlementRecorder() (*payworker.SettlementRecorder, error) {
	return Settlement().Recorder()
}

func Settlement() payworker.SettlementPlan {
	return payworker.EventsSettlement(Publication())
}

func Publication() payworker.Publication {
	return payworker.Publication{Stream: contract.Stream, Encode: Encode, Verify: verify}
}

func verify(fact payworker.Outcome, pub outbox.Publication) error {
	observed, err := contract.Outcome.DecodePayload(pub.Identity, pub.Payload)
	if err != nil || !pub.OccurredAt.Equal(fact.DecidedAt) {
		return outbox.ErrInvalid
	}
	expected, err := payload(fact)
	if err != nil || !proto.Equal(expected, observed) {
		return outbox.ErrInvalid
	}
	return nil
}
