package stripepay

import (
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stripe/stripe-go/v87"

	payenqueue "example.com/backend/internal/platform/paymentjob"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/stripeclient"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type executor struct {
	pool   *pgxpool.Pool
	source stripehook.Source
	client *stripeclient.Client
	record *payworker.SettlementRecorder
}

type providerObservation struct {
	binding        Binding
	attempt        payworker.ProviderAttempt
	result         payworker.ChargeResult
	requiresAction bool
}

func (e executor) work(ctx context.Context, job *river.Job[payenqueue.StripeArgs]) error {
	if !strict.ValidUUID(job.Args.PaymentID) {
		return river.JobCancel(payworker.ErrRejected)
	}
	d, err := e.claim(ctx, job, nil)
	if err != nil {
		return err
	}
	if d.action == create {
		err = e.createAndBindIntent(ctx, d)
		if errors.Is(err, ErrBindingConflict) {
			return e.persist(ctx, job, providerObservation{attempt: payworker.DirectAttempt, result: bindingConflict()})
		}
		if err != nil {
			return err
		}
		createdTerms := d.terms
		d, err = e.claim(ctx, job, &createdTerms)
		if err != nil {
			return err
		}
	}

	var intent *stripe.PaymentIntent
	var attempt payworker.ProviderAttempt
	switch d.action {
	case confirm:
		intent, err = e.client.Confirm(ctx, d.paymentID, d.intentID)
		attempt = payworker.DirectAttempt
	case inquire:
		intent, err = e.client.Retrieve(ctx, d.intentID)
		attempt = payworker.InquiryAttempt
	default:
		return nil
	}
	if err != nil && !errors.Is(err, stripeclient.ErrUnavailable) {
		return providerError(err)
	}
	binding := Binding{
		PaymentID: d.paymentID, AccountID: e.source.AccountID, IntentID: d.intentID,
		AmountMinor: d.terms.amountMinor, Currency: d.terms.currency,
	}
	result, requiresAction := observe(binding, intent)
	return e.persist(ctx, job, providerObservation{
		binding: binding, attempt: attempt, result: result, requiresAction: requiresAction,
	})
}

func providerError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, stripeclient.ErrAccess):
		return payworker.ErrProviderAccess
	case errors.Is(err, stripeclient.ErrInvalidRequest):
		return payworker.ErrRejected
	default:
		return payworker.ErrUnconfirmed
	}
}

func (e executor) createAndBindIntent(ctx context.Context, d dispatch) error {
	call, cancel := context.WithDeadline(ctx, d.createBy)
	intent, err := e.client.Create(call, d.paymentID, d.terms.amountMinor, d.terms.currency)
	cancel()
	if errors.Is(err, stripeclient.ErrInvalidRequest) {
		return river.JobCancel(payworker.ErrRejected)
	}
	if err != nil {
		return providerError(err)
	}
	if err := validateCreateReply(d.terms, intent); err != nil {
		return err
	}
	return postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		if err := BindTx(ctx, tx, e.source, d.paymentID, intent.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "INSERT INTO app.stripe_dispatch(payment_id) VALUES($1) ON CONFLICT DO NOTHING", d.paymentID)
		return err
	})
}

func validateCreateReply(terms creationTerms, intent *stripe.PaymentIntent) error {
	var proof struct {
		Live     *bool  `json:"livemode"`
		Received *int64 `json:"amount_received"`
	}
	if json.Unmarshal(intent.LastResponse.RawJSON, &proof) != nil || proof.Live == nil || proof.Received == nil ||
		!stripehook.ValidPaymentIntentID(intent.ID) {
		return payworker.ErrUnconfirmed
	}
	if *proof.Live || *proof.Received != 0 || intent.Object != "payment_intent" ||
		!stripeclient.MatchesCreateTerms(intent, terms.amountMinor, terms.currency) ||
		intent.Status != stripe.PaymentIntentStatusRequiresPaymentMethod || intent.LatestCharge != nil || intent.PaymentMethod != nil {
		return ErrBindingConflict
	}
	return nil
}

func (e executor) persist(parent context.Context, job *river.Job[payenqueue.StripeArgs], observation providerObservation) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), payworker.PersistTimeout)
	defer cancel()
	var decision payworker.Decision
	var stopForAction bool
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		result, err := observation.checkedResultTx(ctx, tx)
		if err != nil {
			return err
		}
		decision, err = payworker.ApplyProviderResultForJobTx(ctx, tx, job.Args.PaymentID, result, e.record, job.ID, observation.attempt)
		if err != nil {
			return err
		}
		stopForAction = observation.requiresAction && decision.Kind == payworker.DecisionInsufficient
		if stopForAction {
			return stopTx(ctx, tx, job.Args.PaymentID, "requires_action")
		}
		return nil
	})
	if err != nil {
		return err
	}
	if stopForAction {
		return river.JobCancel(payworker.ErrUnconfirmed)
	}
	return decision.JobResult()
}

func (o providerObservation) checkedResultTx(ctx context.Context, tx pgx.Tx) (payworker.ChargeResult, error) {
	if o.binding.IntentID == "" {
		return o.result, nil
	}
	err := o.binding.LockAndCheckTx(ctx, tx)
	if errors.Is(err, ErrBindingConflict) {
		return bindingConflict(), nil
	}
	return o.result, err
}
