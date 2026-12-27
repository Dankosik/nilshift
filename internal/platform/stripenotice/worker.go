package stripenotice

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/stripepay"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

type worker struct {
	pool   *pgxpool.Pool
	source stripe.Source
	reader *stripepay.Reader
	settle *payworker.SettlementRecorder
}

func Decode(source stripe.Source, receipt ingest.Receipt) (stripe.Notice, error) {
	var n stripe.Notice
	if receipt.Version != stripe.ProjectionVersion || receipt.SourceID != source.ID() ||
		json.Unmarshal(receipt.Projection, &n) != nil || n.Version != receipt.Version || n.Source != source ||
		n.EventID != receipt.EventID || n.Type != receipt.Type || !stripe.SupportsEventType(n.Type) ||
		!stripe.ValidPaymentIntentID(n.PaymentIntentID) {
		return stripe.Notice{}, payworker.ErrRejected
	}
	return n, nil
}

func awaitingSuccess(n stripe.Notice, result payworker.ChargeResult) bool {
	return n.Type == stripe.EventSucceeded && result.Status == payworker.StatusProcessing
}

func (w worker) work(ctx context.Context, job *river.Job[ingest.Args]) error {
	receipt, err := ingest.LoadForAttempt(ctx, w.pool, job)
	if err != nil {
		return err
	}
	notice, err := Decode(w.source, receipt)
	if err != nil {
		return w.block(ctx, job, "unsupported_projection", "")
	}
	binding, err := stripepay.Lookup(ctx, w.pool, w.source, notice.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return w.retryOrBlock(ctx, job, "binding_missing", "")
	}
	if err != nil {
		return err
	}
	result, err := w.reader.Retrieve(ctx, binding)
	if errors.Is(err, stripeclient.ErrUnavailable) {
		return w.retryOrBlock(ctx, job, "status_unavailable", binding.PaymentID)
	}
	if err != nil {
		return err
	}
	if result.Status == payworker.StatusInsufficient {
		return w.retryOrBlock(ctx, job, "status_unconfirmed", binding.PaymentID)
	}
	return ingest.RunAttempt(ctx, w.pool, job, func(tx pgx.Tx) (ingest.Decision, error) {
		return w.apply(ctx, tx, job, notice, binding, result)
	})
}

func (w worker) retryOrBlock(ctx context.Context, job *river.Job[ingest.Args], reason, reference string) error {
	if job.Attempt < job.MaxAttempts {
		return payworker.ErrUnconfirmed
	}
	return w.block(ctx, job, reason, reference)
}

func (w worker) block(ctx context.Context, job *river.Job[ingest.Args], reason, reference string) error {
	return ingest.RunAttempt(ctx, w.pool, job, func(pgx.Tx) (ingest.Decision, error) {
		return ingest.Blocked(reason, reference), nil
	})
}

func (w worker) apply(ctx context.Context, tx pgx.Tx, job *river.Job[ingest.Args], n stripe.Notice, b stripepay.Binding, result payworker.ChargeResult) (ingest.Decision, error) {
	current, err := stripepay.Lookup(ctx, tx, w.source, n.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && current != b) {
		return ingest.Blocked("binding_changed", b.PaymentID), nil
	}
	if err != nil {
		return ingest.Decision{}, err
	}
	d, err := payworker.ApplyInquiryTx(ctx, tx, b.PaymentID, result, w.settle)
	if err != nil {
		return ingest.Decision{}, err
	}
	receiptOutcome := d.Kind
	switch d.Kind {
	case payworker.DecisionConflict, payworker.DecisionBlocked:
		return ingest.Blocked("payment_dispute", b.PaymentID), nil
	case payworker.DecisionAlreadyApplied, payworker.DecisionStale:
		var disputed, confirmed bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$1),
            EXISTS (SELECT FROM app.payment_facts f JOIN app.payments p USING(payment_id)
                WHERE f.payment_id=$1 AND f.event_id=$2 AND f.outcome=p.status
                AND f.provider_name=$3 AND f.provider_charge_id=$4)`,
			b.PaymentID, d.EventID, result.ProviderName, result.ProviderChargeID).Scan(&disputed, &confirmed)
		if err != nil {
			return ingest.Decision{}, err
		}
		if disputed {
			return ingest.Blocked("payment_dispute", b.PaymentID), nil
		}
		if !confirmed {
			return ingest.Blocked("status_unconfirmed", b.PaymentID), nil
		}
		if n.Type == stripe.EventProcessing {
			receiptOutcome = payworker.DecisionStale
		}
	case payworker.DecisionApplied:
		if awaitingSuccess(n, result) {
			if job.Attempt < job.MaxAttempts {
				return ingest.RetryAfterCommit(payworker.ErrUnconfirmed), nil
			}
			return ingest.Blocked("status_unconfirmed", b.PaymentID), nil
		}
	default:
		return ingest.Decision{}, payworker.ErrUnconfirmed
	}
	return ingest.Completed(string(receiptOutcome), cmp.Or(d.EventID, b.PaymentID)), nil
}
