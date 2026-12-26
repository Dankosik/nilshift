package stripenotice

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments/internal/stripepay"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

const (
	processing = "v1.payment_intent.processing"
	succeeded  = "v1.payment_intent.succeeded"
)

type worker struct {
	pool   *pgxpool.Pool
	source stripe.Source
	reader *stripepay.Reader
	settle payworker.OnSettledTx
}

func Decode(source stripe.Source, receipt ingest.Receipt) (stripe.Notice, error) {
	var n stripe.Notice
	if receipt.Version != stripe.ProjectionVersion || receipt.SourceID != source.ID() ||
		json.Unmarshal(receipt.Projection, &n) != nil || n.Version != receipt.Version || n.Source != source ||
		n.EventID != receipt.EventID || n.Type != receipt.Type || (n.Type != succeeded && n.Type != processing) ||
		!stripe.ValidPaymentIntentID(n.PaymentIntentID) {
		return stripe.Notice{}, payworker.ErrRejected
	}
	return n, nil
}

func (w worker) work(ctx context.Context, job *river.Job[ingest.Args]) error {
	receipt, err := ingest.Load(ctx, w.pool, job)
	if err != nil {
		return err
	}
	notice, err := Decode(w.source, receipt)
	if err != nil {
		return w.block(ctx, job, "unsupported_projection", "")
	}
	binding, err := stripepay.Lookup(ctx, w.pool, w.source, notice.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) {
		if job.Attempt < job.MaxAttempts {
			return payworker.ErrUnconfirmed
		}
		return w.block(ctx, job, "binding_missing", "")
	}
	if err != nil {
		return err
	}
	result, err := w.reader.Retrieve(ctx, binding)
	if errors.Is(err, stripepay.ErrUnavailable) || result.Status == payworker.StatusInsufficient {
		if job.Attempt < job.MaxAttempts {
			return payworker.ErrUnconfirmed
		}
		if errors.Is(err, stripepay.ErrUnavailable) {
			return w.block(ctx, job, "status_unavailable", binding.PaymentID)
		}
		return w.block(ctx, job, "status_unconfirmed", binding.PaymentID)
	}
	if err != nil {
		return err
	}
	var retry bool
	err = postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		apply := func() (ingest.Decision, error) {
			return w.apply(ctx, tx, notice, binding, result)
		}
		if notice.Type != succeeded || result.Status != payworker.StatusProcessing {
			return ingest.CompleteTx(ctx, tx, job, apply)
		}
		if err := ingest.CheckAttemptTx(ctx, tx, job); err != nil {
			return err
		}
		d, err := apply()
		if err != nil {
			return err
		}
		if d.Outcome == string(payworker.DecisionApplied) {
			if job.Attempt < job.MaxAttempts {
				retry = true
				return nil
			}
			d = ingest.Decision{BlockedReason: "status_unconfirmed", Reference: binding.PaymentID}
		}
		return ingest.CompleteTx(ctx, tx, job, func() (ingest.Decision, error) { return d, nil })
	})
	if err == nil && retry {
		return payworker.ErrUnconfirmed
	}
	return err
}

func (w worker) block(ctx context.Context, job *river.Job[ingest.Args], reason, reference string) error {
	return postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		return ingest.CompleteTx(ctx, tx, job, func() (ingest.Decision, error) {
			return ingest.Decision{BlockedReason: reason, Reference: reference}, nil
		})
	})
}

func (w worker) apply(ctx context.Context, tx pgx.Tx, n stripe.Notice, b stripepay.Binding, result payworker.ChargeResult) (ingest.Decision, error) {
	current, err := stripepay.Lookup(ctx, tx, w.source, n.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && current != b) {
		return ingest.Decision{BlockedReason: "binding_changed", Reference: b.PaymentID}, nil
	}
	if err != nil {
		return ingest.Decision{}, err
	}
	d, err := payworker.ApplyInquiryTx(ctx, tx, b.PaymentID, result, w.settle)
	if err != nil {
		return ingest.Decision{}, err
	}
	switch d.Kind {
	case payworker.DecisionConflict, payworker.DecisionBlocked:
		return ingest.Decision{BlockedReason: "payment_dispute", Reference: b.PaymentID}, nil
	case payworker.DecisionAlreadyApplied:
		if n.Type == processing {
			d.Kind = payworker.DecisionStale
		}
	case payworker.DecisionApplied, payworker.DecisionStale:
	default:
		return ingest.Decision{}, payworker.ErrUnconfirmed
	}
	return ingest.Decision{Outcome: string(d.Kind), Reference: cmp.Or(d.EventID, b.PaymentID)}, nil
}
