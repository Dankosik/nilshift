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
	receipt, err := ingest.LoadForAttempt(ctx, w.pool, job)
	if err != nil {
		return err
	}
	notice, err := Decode(w.source, receipt)
	if err != nil {
		return w.block(ctx, job, "unsupported_projection")
	}
	canRetry := job.Attempt < job.MaxAttempts
	binding, err := stripepay.Lookup(ctx, w.pool, w.source, notice.PaymentIntentID)
	if errors.Is(err, pgx.ErrNoRows) {
		if canRetry {
			return payworker.ErrUnconfirmed
		}
		return w.block(ctx, job, "binding_missing")
	}
	if err != nil {
		return err
	}
	result, err := w.reader.Retrieve(ctx, binding)
	reason := "status_unconfirmed"
	if errors.Is(err, stripeclient.ErrUnavailable) {
		reason = "status_unavailable"
		result = payworker.ChargeResult{Status: payworker.StatusInsufficient}
	} else if err != nil {
		return err
	}
	return ingest.RunAttempt(ctx, w.pool, job, func(tx pgx.Tx) (ingest.Decision, error) {
		return w.apply(ctx, tx, binding, result, notice.Type, reason, canRetry)
	})
}

func (w worker) block(ctx context.Context, job *river.Job[ingest.Args], reason string) error {
	return ingest.RunAttempt(ctx, w.pool, job, func(pgx.Tx) (ingest.Decision, error) {
		return ingest.Blocked(reason, ""), nil
	})
}

func (w worker) apply(ctx context.Context, tx pgx.Tx, b stripepay.Binding, result payworker.ChargeResult,
	eventType, reason string, canRetry bool,
) (ingest.Decision, error) {
	current, err := stripepay.Lookup(ctx, tx, w.source, b.IntentID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && current != b) {
		return ingest.Blocked("binding_changed", b.PaymentID), nil
	}
	if err != nil {
		return ingest.Decision{}, err
	}
	decision, err := payworker.ApplyInquiryTx(ctx, tx, b.PaymentID, result, w.settle)
	if err != nil {
		return ingest.Decision{}, err
	}
	switch decision.Kind {
	case payworker.DecisionConflict, payworker.DecisionBlocked:
		return ingest.Blocked("payment_dispute", b.PaymentID), nil
	case payworker.DecisionAlreadyApplied, payworker.DecisionStale:
		return verifySettlementTx(ctx, tx, b.PaymentID, result, eventType, decision)
	case payworker.DecisionInsufficient, payworker.DecisionApplied:
		awaitingSuccess := eventType == stripe.EventSucceeded && result.Status == payworker.StatusProcessing
		if decision.Kind == payworker.DecisionApplied && !awaitingSuccess {
			return ingest.Completed(string(decision.Kind), cmp.Or(decision.EventID, b.PaymentID)), nil
		}
		if canRetry {
			return ingest.RetryAfterCommit(payworker.ErrUnconfirmed), nil
		}
		return ingest.Blocked(reason, b.PaymentID), nil
	default:
		return ingest.Decision{}, payworker.ErrUnconfirmed
	}
}

func verifySettlementTx(ctx context.Context, tx pgx.Tx, paymentID string, result payworker.ChargeResult,
	eventType string, decision payworker.Decision,
) (ingest.Decision, error) {
	var disputed, confirmed bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.payment_disputes WHERE payment_id=$1),
		EXISTS (SELECT FROM app.payment_facts f JOIN app.payments p USING(payment_id)
			WHERE f.payment_id=$1 AND f.event_id=$2 AND f.outcome=p.status
			AND f.provider_name=$3 AND f.provider_charge_id=$4)`,
		paymentID, decision.EventID, result.ProviderName, result.ProviderChargeID).Scan(&disputed, &confirmed)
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
	if eventType == stripe.EventProcessing {
		outcome = payworker.DecisionStale
	}
	return ingest.Completed(string(outcome), decision.EventID), nil
}
