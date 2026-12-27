package outcome

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/payments/events/contract"
	v1 "example.com/backend/examples/payments/events/gen/events/payments/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/service/strict"
)

var ErrInvalid = errors.New("payment_outcome_invalid")

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return payworker.CheckPublicationAccess(ctx, pool)
}

func payload(o payworker.Outcome) (*v1.PaymentOutcome, error) {
	if !strict.ValidUUID(o.EventID) || !strict.ValidUUID(o.TenantID) || !strict.ValidUUID(o.PaymentID) ||
		!strict.ValidUUID(o.ReservationID) || !strict.ValidUUID(o.OrderID) || o.DecidedAt.IsZero() {
		return nil, ErrInvalid
	}
	var status v1.PaymentOutcomeStatus
	switch o.Status {
	case payworker.StatusSucceeded:
		if o.DeclineCode != "" {
			return nil, ErrInvalid
		}
		status = v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED
	case payworker.StatusDeclined:
		if !strict.CleanBounded(o.DeclineCode, payworker.MaxDeclineCodeBytes) {
			return nil, ErrInvalid
		}
		status = v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED
	default:
		return nil, ErrInvalid
	}
	switch o.EvidenceSource {
	case payworker.EvidenceProviderDirect, payworker.EvidenceProviderInquiry, payworker.EvidenceOperatorVerified:
		if !payworker.ValidProviderProof(o.ProviderName, o.ProviderChargeID) {
			return nil, ErrInvalid
		}
	case payworker.EvidencePreSendRejected, payworker.EvidenceOperatorAsserted:
		if o.Status != payworker.StatusDeclined || o.ProviderName != "" || o.ProviderChargeID != "" {
			return nil, ErrInvalid
		}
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
	msg, err := contract.Outcome.EncodeProto(o.EventID, o.ReservationID, 1, o.DecidedAt, body)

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
	return payworker.Publication{Stream: contract.Stream, Encode: Encode}
}

func Authorize(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) error {
	if pub.Destination != contract.Stream {
		return outbox.ErrInvalid
	}
	fact, err := payworker.PublicationFact(ctx, pool, jobID, pub)
	if err != nil {
		return err
	}
	msg, err := pub.Message()
	if err != nil {
		return err
	}
	id, observed, err := contract.Outcome.DecodeProto[v1.PaymentOutcome](msg)
	if err != nil || id.Entity != fact.ReservationID || id.Revision != 1 {
		return outbox.ErrInvalid
	}
	at, err := id.OccurredAt()
	if err != nil || !at.Equal(fact.DecidedAt) {
		return outbox.ErrInvalid
	}
	expected, err := payload(fact)
	if err != nil || !proto.Equal(expected, observed) {
		return outbox.ErrInvalid
	}
	return nil
}
