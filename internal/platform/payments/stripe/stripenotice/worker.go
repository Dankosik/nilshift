package stripenotice

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripeclient"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

type worker struct {
	pool   *pgxpool.Pool
	source stripe.Source
	reader *stripepay.Reader
	settle *payworker.SettlementRecorder
}

// Decode validates receipt's projection version, source, event ID, type, and
// payment intent ID against source and unmarshals the stored stripe.Notice.
func Decode(source stripe.Source, receipt ingest.Receipt) (stripe.Notice, error) {
	if receipt.Version != stripe.ProjectionVersion || receipt.SourceID != source.ID() {
		return stripe.Notice{}, payworker.ErrRejected
	}
	var n stripe.Notice
	if err := json.Unmarshal(receipt.Projection, &n); err != nil {
		return stripe.Notice{}, payworker.ErrRejected
	}
	if n.Version != receipt.Version || n.Source != source || n.EventID != receipt.EventID || n.Type != receipt.Type {
		return stripe.Notice{}, payworker.ErrRejected
	}
	if !stripe.SupportsEventType(n.Type) || !stripe.ValidPaymentIntentID(n.PaymentIntentID) {
		return stripe.Notice{}, payworker.ErrRejected
	}
	return n, nil
}

func (w worker) work(ctx context.Context, job *river.Job[ingest.Args]) error {
	attempt, err := ingest.LoadForAttempt(ctx, w.pool, job)
	if err != nil {
		return err
	}
	notice, err := Decode(w.source, attempt.Receipt)
	if err != nil {
		return block(attempt, "unsupported_projection")
	}
	canRetry := job.Attempt < job.MaxAttempts
	binding, err := stripepay.Lookup(ctx, w.pool, w.source, notice.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) {
		if canRetry {
			return payworker.ErrUnconfirmed
		}
		return block(attempt, "binding_missing")
	}
	if err != nil {
		return err
	}
	result, err := w.reader.Retrieve(ctx, binding)
	blockReason := "status_unconfirmed"
	if errors.Is(err, stripeclient.ErrUnavailable) {
		blockReason = "status_unavailable"
		result = payworker.ChargeResult{Status: payworker.StatusInsufficient}
	} else if err != nil {
		return err
	}
	q := inquiry{binding: binding, eventType: notice.Type, result: result}
	if canRetry {
		q.unconfirmed = ingest.RetryAfterCommit(payworker.ErrUnconfirmed)
	} else {
		q.unconfirmed = ingest.Blocked(blockReason, binding.PaymentID)
	}
	return attempt.Run(func(tx pgx.Tx) (ingest.Decision, error) {
		return q.applyTx(ctx, tx, w.settle)
	})
}

func block(attempt ingest.Attempt, reason string) error {
	return attempt.Run(func(pgx.Tx) (ingest.Decision, error) {
		return ingest.Blocked(reason, ""), nil
	})
}

type inquiry struct {
	binding     stripepay.Binding
	eventType   string
	result      payworker.ChargeResult
	unconfirmed ingest.Decision
}

func (q inquiry) applyTx(ctx context.Context, tx pgx.Tx, settle *payworker.SettlementRecorder) (ingest.Decision, error) {
	paymentID := q.binding.PaymentID
	err := q.binding.LockAndCheckTx(ctx, tx)
	if errors.Is(err, stripepay.ErrBindingConflict) {
		return ingest.Blocked("binding_changed", paymentID), nil
	}
	if err != nil {
		return ingest.Decision{}, err
	}
	decision, err := payworker.ApplyInquiryTx(ctx, tx, paymentID, q.result, settle)
	if err != nil {
		return ingest.Decision{}, err
	}
	switch decision.Kind {
	case payworker.DecisionConflict, payworker.DecisionBlocked:
		return ingest.Blocked("payment_dispute", paymentID), nil
	case payworker.DecisionAlreadyApplied, payworker.DecisionStale:
		return q.verifySettlementTx(ctx, tx, decision)
	case payworker.DecisionInsufficient:
		return q.unconfirmed, nil
	case payworker.DecisionApplied:
		if q.eventType == stripe.EventSucceeded && q.result.Status == payworker.StatusProcessing {
			return q.unconfirmed, nil
		}
		return ingest.Completed(string(decision.Kind), cmp.Or(decision.EventID, paymentID)), nil
	default:
		return ingest.Decision{}, payworker.ErrUnconfirmed
	}
}

func (q inquiry) verifySettlementTx(ctx context.Context, tx pgx.Tx, decision payworker.Decision) (ingest.Decision, error) {
	paymentID := q.binding.PaymentID
	var disputed, confirmed bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$1),
		EXISTS (SELECT FROM app.payment_facts f JOIN app.payments p USING(payment_id)
			WHERE f.payment_id=$1 AND f.event_id=$2 AND f.outcome=p.status
			AND f.provider_name=$3 AND f.provider_charge_id=$4)`,
		paymentID, decision.EventID, q.result.ProviderName, q.result.ProviderChargeID).Scan(&disputed, &confirmed)
	if err != nil {
		return ingest.Decision{}, err
	}
	if disputed {
		return ingest.Blocked("payment_dispute", paymentID), nil
	}
	if !confirmed {
		return ingest.Blocked("status_unconfirmed", paymentID), nil
	}
	outcome := decision.Kind
	if q.eventType == stripe.EventProcessing {
		outcome = payworker.DecisionStale
	}
	return ingest.Completed(string(outcome), decision.EventID), nil
}
