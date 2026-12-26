package stripenotice

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/examples/payments/internal/stripepay"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

func Redrive(ctx context.Context, pool *pgxpool.Pool, source stripe.Source, reader *stripepay.Reader, review ingest.Review) (string, error) {
	if reader == nil || source.Scope != paymentstate.StripeWebhookScope || source.LiveMode || !stripe.ValidAccountID(source.AccountID) {
		return "", ingest.ErrReview
	}
	if err := paymentstate.CheckStripe(ctx, pool, source.AccountID); err != nil {
		if errors.Is(err, postgres.ErrTarget) || postgres.IsInsufficientPrivilege(err) {
			return "", ingest.ErrReview
		}
		return "", err
	}
	return ingest.Redrive(ctx, pool, source.ID(), review, func(r ingest.Receipt) (ingest.AssessTx, error) {
		n, err := Decode(source, r)
		if errors.Is(err, payworker.ErrRejected) {
			return func(context.Context, pgx.Tx) (ingest.Assessment, error) {
				return ingest.Assessment{Effect: ingest.Insufficient}, nil
			}, nil
		}
		if err != nil {
			return nil, err
		}
		binding, err := stripepay.Lookup(ctx, pool, source, n.PaymentIntentID)
		var result payworker.ChargeResult
		if err == nil {
			result, err = reader.Retrieve(ctx, binding)
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) && !errors.Is(err, stripepay.ErrUnavailable) {
			return nil, err
		}
		return func(ctx context.Context, tx pgx.Tx) (ingest.Assessment, error) {
			return assess(ctx, tx, n, binding, result)
		}, nil
	})
}

func assess(ctx context.Context, tx pgx.Tx, n stripe.Notice, binding stripepay.Binding, result payworker.ChargeResult) (ingest.Assessment, error) {
	current, err := stripepay.Lookup(ctx, tx, n.Source, n.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ingest.Assessment{Effect: ingest.Unbound}, nil
	}
	if err != nil {
		return ingest.Assessment{}, err
	}
	a := ingest.Assessment{Effect: ingest.Insufficient, Reference: current.PaymentID}
	if current != binding {
		return a, nil
	}
	d, err := payworker.AssessInquiryAndRecordDisputeTx(ctx, tx, current.PaymentID, result)
	if err != nil {
		return ingest.Assessment{}, err
	}
	switch d.Kind {
	case payworker.DecisionAlreadyApplied:
		a.Effect, a.Reference = ingest.Matched, d.EventID
	case payworker.DecisionConflict, payworker.DecisionBlocked:
		a.Effect = ingest.Disputed
	case payworker.DecisionReady:
		if n.Type != succeeded || result.Status != payworker.StatusProcessing {
			a.Effect = ingest.Absent
		}
	default:
	}
	return a, nil
}
