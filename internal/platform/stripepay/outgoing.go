package stripepay

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/stripe/stripe-go/v87"

	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/stripeclient"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type executor struct {
	pool      *pgxpool.Pool
	source    stripehook.Source
	client    *stripeclient.Client
	onSettled payworker.OnSettledTx
}

type step uint8

const (
	_ step = iota
	create
	confirm
	inquire
)

type dispatch struct {
	Binding
	action step
	payBy  time.Time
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
		if err := e.create(ctx, d); err != nil {
			if errors.Is(err, ErrBindingConflict) {
				return e.persist(ctx, job, d.Binding, payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"}, payworker.DirectAttempt, false)
			}
			return err
		}
		d, err = e.claim(ctx, job, &d)
		if err != nil {
			return err
		}
	}
	var intent *stripe.PaymentIntent
	var attempt payworker.ProviderAttempt
	switch d.action {
	case confirm:
		intent, err = e.client.Confirm(ctx, d.PaymentID, d.IntentID)
		attempt = payworker.DirectAttempt
	case inquire:
		intent, err = e.client.Retrieve(ctx, d.IntentID)
		attempt = payworker.InquiryAttempt
	default:
		return nil
	}
	if err != nil {
		return payworker.ErrUnconfirmed
	}
	res := observe(d.Binding, intent)
	return e.persist(ctx, job, d.Binding, res, attempt, res.Status == payworker.StatusInsufficient && intent.Status == stripe.PaymentIntentStatusRequiresAction)
}

func (e executor) claim(ctx context.Context, job *river.Job[payenqueue.StripeArgs], original *dispatch) (dispatch, error) {
	d := dispatch{PaymentID: job.Args.PaymentID, AccountID: e.source.AccountID}
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		var status paymentstate.Status
		var token string
		var review bool
		err := tx.QueryRow(ctx, `SELECT p.amount_minor,p.currency,p.pay_by,p.status,COALESCE(p.payment_token,''),
            p.last_error_code IS NOT DISTINCT FROM $3
            FROM app.payments p JOIN app.stripe_profile s ON s.account_id=p.stripe_account
            WHERE p.payment_id=$1 AND s.account_id=$2 AND NOT s.live_mode AND current_database()='`+paymentstate.StripeOwner+`'
            FOR UPDATE OF p`, d.PaymentID, d.AccountID, paymentstate.ReviewCode).Scan(&d.AmountMinor, &d.Currency, &d.payBy, &status, &token, &review)
		if errors.Is(err, pgx.ErrNoRows) {
			return river.JobCancel(payworker.ErrRejected)
		}
		if err != nil {
			return err
		}
		if review || status == paymentstate.StatusSucceeded || status == paymentstate.StatusDeclined {
			return nil
		}
		return d.authorizeTx(ctx, tx, job.ID, status, token, original)
	})
	return d, err
}

func (d *dispatch) authorizeTx(ctx context.Context, tx pgx.Tx, jobID int64, status paymentstate.Status, token string, original *dispatch) error {
	const createWindowSQL = "interval '24 hours'"
	var disputed, expired, windowEnded, pollEnded, authorized, stopped bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.payment_disputes WHERE payment_id=p.payment_id),
            p.pay_by<=clock_timestamp(),COALESCE(p.uncertain_since + `+createWindowSQL+`<=clock_timestamp(), false),
            COALESCE(p.poll_until,p.pay_by)<=clock_timestamp(), d.confirm_authorized_at IS NOT NULL,
            d.stop_reason IS NOT NULL, COALESCE(i.intent_id,'')
            FROM app.payments p LEFT JOIN app.stripe_intents i USING(payment_id)
            LEFT JOIN app.stripe_dispatch d USING(payment_id) WHERE p.payment_id=$1`, d.PaymentID).Scan(
		&disputed, &expired, &windowEnded, &pollEnded, &authorized, &stopped, &d.IntentID)
	if err != nil || disputed || stopped {
		return err
	}
	if status == paymentstate.StatusProcessing && (pollEnded || d.IntentID == "") {
		return nil
	}
	if d.IntentID != "" {
		if !stripehook.ValidPaymentIntentID(d.IntentID) {
			return ErrBindingConflict
		}
		if authorized || status == paymentstate.StatusProcessing {
			d.action = inquire
			return nil
		}
	}
	if expired || windowEnded {
		return stopTx(ctx, tx, d.PaymentID, "expired")
	}
	if token != payenqueue.StripeTestToken || (original != nil &&
		(original.AmountMinor != d.AmountMinor || original.Currency != d.Currency || !original.payBy.Equal(d.payBy))) {
		return stopTx(ctx, tx, d.PaymentID, "changed_terms")
	}
	if d.IntentID == "" {
		if original != nil {
			return ErrBindingConflict
		}
		tag, err := tx.Exec(ctx, `UPDATE app.payments SET status='uncertain',
                uncertain_since=COALESCE(uncertain_since,clock_timestamp()),river_job_id=$2 WHERE payment_id=$1
                AND pay_by>clock_timestamp() AND dispatch_count=0 AND
                (uncertain_since IS NULL OR uncertain_since+`+createWindowSQL+`>clock_timestamp())`, d.PaymentID, jobID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return stopTx(ctx, tx, d.PaymentID, "expired")
		}
		d.action = create
		return nil
	}
	tag, err := tx.Exec(ctx, `UPDATE app.stripe_dispatch SET confirm_authorized_at=clock_timestamp()
            WHERE payment_id=$1 AND confirm_authorized_at IS NULL AND stop_reason IS NULL
            AND EXISTS (SELECT FROM app.payments WHERE payment_id=$1 AND pay_by>clock_timestamp()
            AND status='uncertain' AND dispatch_count=0)`, d.PaymentID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return river.JobCancel(payworker.ErrRejected)
	}
	d.action = confirm
	_, err = tx.Exec(ctx, `UPDATE app.payments SET dispatch_count=dispatch_count+1, river_job_id=$2 WHERE payment_id=$1`, d.PaymentID, jobID)
	return err
}

func stopTx(ctx context.Context, tx pgx.Tx, id, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE app.stripe_dispatch SET stop_reason=$2 WHERE payment_id=$1 AND stop_reason IS NULL`, id, reason)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE app.payments SET status=CASE WHEN status='pending' THEN 'uncertain' ELSE status END,
        uncertain_since=COALESCE(uncertain_since,clock_timestamp()),last_error_code=$2
        WHERE payment_id=$1 AND status IN ('pending','uncertain','processing')`, id, paymentstate.ReviewCode)
	return err
}

func (e executor) create(ctx context.Context, d dispatch) error {
	intent, err := e.client.Create(ctx, d.PaymentID, d.AmountMinor, d.Currency)
	if err != nil {
		return payworker.ErrUnconfirmed
	}
	if err := validateCreateReply(d.Binding, intent); err != nil {
		return err
	}
	return postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		if err := BindTx(ctx, tx, e.source, d.PaymentID, intent.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "INSERT INTO app.stripe_dispatch(payment_id) VALUES($1) ON CONFLICT DO NOTHING", d.PaymentID)
		return err
	})
}

func validateCreateReply(b Binding, intent *stripe.PaymentIntent) error {
	if intent.LastResponse == nil || intent.LastResponse.StatusCode != http.StatusOK {
		return payworker.ErrUnconfirmed
	}
	var proof struct {
		Live     *bool  `json:"livemode"`
		Received *int64 `json:"amount_received"`
	}
	if json.Unmarshal(intent.LastResponse.RawJSON, &proof) != nil || proof.Live == nil || proof.Received == nil || !stripehook.ValidPaymentIntentID(intent.ID) {
		return payworker.ErrUnconfirmed
	}
	if *proof.Live || *proof.Received != 0 || intent.Object != "payment_intent" ||
		!stripeclient.MatchesCreateParams(intent, b.AmountMinor, b.Currency) || intent.Status != stripe.PaymentIntentStatusRequiresPaymentMethod ||
		intent.LatestCharge != nil || intent.PaymentMethod != nil {
		return ErrBindingConflict
	}
	return nil
}

func (e executor) persist(parent context.Context, job *river.Job[payenqueue.StripeArgs], b Binding, providerResult payworker.ChargeResult, attempt payworker.ProviderAttempt, requiresAction bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 1500*time.Millisecond)
	defer cancel()
	var decision payworker.Decision
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		settlementResult := providerResult
		if b.IntentID != "" {
			if err := b.checkTx(ctx, tx); errors.Is(err, ErrBindingConflict) {
				settlementResult = payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"}
			} else if err != nil {
				return err
			}
		}
		var err error
		decision, err = payworker.ApplyExecutionTx(ctx, tx, job.Args.PaymentID, settlementResult, e.onSettled, job.ID, attempt)
		if err != nil {
			return err
		}
		if requiresAction && decision.Kind == payworker.DecisionInsufficient {
			return stopTx(ctx, tx, job.Args.PaymentID, "requires_action")
		}
		if decision.NewlyFinalized() {
			completed, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
			if err != nil {
				return err
			}
			if completed.State != rivertype.JobStateCompleted || completed.Attempt != job.Attempt {
				return payworker.ErrUnconfirmed
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if requiresAction {
		return river.JobCancel(payworker.ErrUnconfirmed)
	}
	return decision.JobResult()
}
