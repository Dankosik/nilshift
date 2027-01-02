package stripepay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stripe/stripe-go/v87"

	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripeclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

const insertDispatchSQL = `INSERT INTO app.stripe_dispatch (payment_id) VALUES ($1) ON CONFLICT DO NOTHING`

type executor struct {
	pool   *pgxpool.Pool
	source stripehook.Source
	client *stripeclient.Client
	record *payworker.SettlementRecorder
}

type providerObservation struct {
	binding        *Binding
	attempt        payworker.ProviderAttempt
	result         payworker.ChargeResult
	requiresAction bool
}

func (e executor) work(ctx context.Context, job *river.Job[payenqueue.StripeArgs]) error {
	if !strict.ValidUUID(job.Args.PaymentID) {
		return river.JobCancel(payworker.ErrRejected)
	}
	d, err := e.claimInitial(ctx, job)
	if err != nil {
		return err
	}
	if d.action == actionCreate {
		if err := e.createAndBindIntent(ctx, d); err != nil {
			if errors.Is(err, ErrBindingConflict) {
				return e.persist(ctx, job, providerObservation{
					attempt: payworker.DirectAttempt,
					result:  conflictResult(),
				})
			}
			return err
		}
		d, err = e.claimAfterCreate(ctx, job, d.terms)
		if err != nil {
			return err
		}
	}
	if d.action != actionConfirm && d.action != actionInquire {
		return nil
	}
	obs, err := e.callStripe(ctx, d)
	if err != nil {
		return err
	}
	return e.persist(ctx, job, obs)
}

func (e executor) callStripe(ctx context.Context, d dispatch) (providerObservation, error) {
	var (
		intent  *stripe.PaymentIntent
		attempt payworker.ProviderAttempt
		err     error
	)
	switch d.action {
	case actionConfirm:
		intent, err = e.client.Confirm(ctx, d.paymentID, d.intentID)
		attempt = payworker.DirectAttempt
	case actionInquire:
		intent, err = e.client.Retrieve(ctx, d.intentID)
		attempt = payworker.InquiryAttempt
	default:
		return providerObservation{}, payworker.ErrUnconfirmed
	}
	switch {
	case err == nil:
	case errors.Is(err, stripeclient.ErrUnavailable):
		intent = nil
	default:
		return providerObservation{}, providerError(err)
	}
	binding := d.binding(e.source.AccountID)
	observed := observe(binding, intent)
	return providerObservation{
		binding:        &binding,
		attempt:        attempt,
		result:         observed.result,
		requiresAction: observed.requiresAction,
	}, nil
}

func (e executor) createAndBindIntent(ctx context.Context, d dispatch) error {
	callCtx, cancel := context.WithDeadline(ctx, d.createBy)
	intentID, err := e.client.Create(callCtx, d.paymentID, d.terms.amountMinor, d.terms.currency)
	cancel()
	switch {
	case errors.Is(err, stripeclient.ErrInvalidRequest):
		return river.JobCancel(payworker.ErrRejected)
	case errors.Is(err, stripeclient.ErrCreateConflict):
		return ErrBindingConflict
	case err != nil:
		return providerError(err)
	}
	return postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		if err := BindTx(ctx, tx, e.source, d.paymentID, intentID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, insertDispatchSQL, d.paymentID)
		return err
	})
}

func (e executor) persist(parent context.Context, job *river.Job[payenqueue.StripeArgs], obs providerObservation) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), payworker.PersistTimeout)
	defer cancel()
	var decision payworker.Decision
	var stopForAction bool
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		result, err := obs.checkedResultTx(ctx, tx)
		if err != nil {
			return err
		}
		decision, err = payworker.ApplyProviderResultForJobTx(ctx, tx, job.Args.PaymentID, result, e.record, job.ID, obs.attempt)
		if err != nil {
			return err
		}
		stopForAction = obs.requiresAction && decision.Kind == payworker.DecisionInsufficient
		if stopForAction {
			return stopTx(ctx, tx, job.Args.PaymentID, stopReasonRequiresAction)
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
	if o.binding == nil {
		return o.result, nil
	}
	err := o.binding.LockAndCheckTx(ctx, tx)
	if errors.Is(err, ErrBindingConflict) {
		return conflictResult(), nil
	}
	return o.result, err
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
