package stripenotice

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripeclient"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

const (
	blockedUnsupportedProjection = "unsupported_projection"
	blockedBindingMissing        = "binding_missing"
	blockedBindingChanged        = "binding_changed"
	blockedStatusUnavailable     = "status_unavailable"
	blockedStatusUnconfirmed     = "status_unconfirmed"
	blockedPaymentDispute        = "payment_dispute"

	verifySettlementSQL = `SELECT
		EXISTS (SELECT FROM app.payment_disputes WHERE payment_id = $1),
		EXISTS (
			SELECT FROM app.payment_facts f
			JOIN app.payments p USING (payment_id)
			WHERE f.payment_id = $1
				AND f.event_id = $2
				AND f.outcome = p.status
				AND f.provider_name = $3
				AND f.provider_charge_id = $4
		)`
)

type worker struct {
	pool   *pgxpool.Pool
	source stripe.Source
	reader *stripepay.Reader
	settle *payworker.SettlementRecorder
}

// Decode validates that source is a test-mode Stripe payments source and that
// receipt's projection version, source, event ID, type, and payment intent ID
// match source, then unmarshals and verifies the stored stripe.Notice.
func Decode(source stripe.Source, receipt ingest.Receipt) (stripe.Notice, error) {
	if source.LiveMode ||
		!stripe.ValidAccountID(source.AccountID) ||
		source.Scope != paymentstate.StripeWebhookScope ||
		!strict.CleanToken(receipt.EventID) ||
		receipt.Version != stripe.ProjectionVersion ||
		receipt.SourceID != source.ID() {
		return stripe.Notice{}, payworker.ErrRejected
	}
	var notice stripe.Notice
	if err := json.Unmarshal(receipt.Projection, &notice); err != nil {
		return stripe.Notice{}, payworker.ErrRejected
	}
	if notice.Version != receipt.Version ||
		notice.Source != source ||
		notice.EventID != receipt.EventID ||
		notice.Type != receipt.Type {
		return stripe.Notice{}, payworker.ErrRejected
	}
	if !stripe.SupportsEventType(notice.Type) || !stripe.ValidPaymentIntentID(notice.PaymentIntentID) {
		return stripe.Notice{}, payworker.ErrRejected
	}
	return notice, nil
}

func (w worker) work(ctx context.Context, job *river.Job[ingest.Args]) error {
	attempt, err := ingest.LoadForAttempt(ctx, w.pool, job)
	if err != nil {
		return err
	}
	notice, err := Decode(w.source, attempt.Receipt)
	if err != nil {
		return blockAttempt(attempt, blockedUnsupportedProjection)
	}
	canRetry := job.Attempt < job.MaxAttempts
	binding, err := stripepay.Lookup(ctx, w.pool, w.source, notice.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) {
		if canRetry {
			return payworker.ErrUnconfirmed
		}
		return blockAttempt(attempt, blockedBindingMissing)
	}
	if err != nil {
		return err
	}
	result, blockReason, err := w.retrieveStatus(ctx, binding)
	if err != nil {
		return err
	}
	q := inquiry{
		binding:     binding,
		eventType:   notice.Type,
		result:      result,
		unconfirmed: unconfirmedDecision(canRetry, blockReason, binding.PaymentID),
	}
	return attempt.Run(func(tx pgx.Tx) (ingest.Decision, error) {
		return q.applyTx(ctx, tx, w.settle)
	})
}

func (w worker) retrieveStatus(ctx context.Context, binding stripepay.Binding) (payworker.ChargeResult, string, error) {
	result, err := w.reader.Retrieve(ctx, binding)
	if errors.Is(err, stripeclient.ErrUnavailable) {
		return payworker.ChargeResult{Status: payworker.StatusInsufficient}, blockedStatusUnavailable, nil
	}
	if err != nil {
		return payworker.ChargeResult{}, "", err
	}
	return result, blockedStatusUnconfirmed, nil
}

func unconfirmedDecision(canRetry bool, blockReason, paymentID string) ingest.Decision {
	if canRetry {
		return ingest.RetryAfterCommit(payworker.ErrUnconfirmed)
	}
	return ingest.Blocked(blockReason, paymentID)
}

func blockAttempt(attempt ingest.Attempt, reason string) error {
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
		return ingest.Blocked(blockedBindingChanged, paymentID), nil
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
		return ingest.Blocked(blockedPaymentDispute, paymentID), nil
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
	err := tx.QueryRow(ctx, verifySettlementSQL,
		paymentID, decision.EventID, q.result.ProviderName, q.result.ProviderChargeID).Scan(&disputed, &confirmed)
	if err != nil {
		return ingest.Decision{}, err
	}
	if disputed {
		return ingest.Blocked(blockedPaymentDispute, paymentID), nil
	}
	if !confirmed {
		return ingest.Blocked(blockedStatusUnconfirmed, paymentID), nil
	}
	outcome := decision.Kind
	if q.eventType == stripe.EventProcessing {
		outcome = payworker.DecisionStale
	}
	return ingest.Completed(string(outcome), decision.EventID), nil
}
