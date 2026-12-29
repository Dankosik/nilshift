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
	pool   *pgxpool.Pool
	source stripehook.Source
	client *stripeclient.Client
	record *payworker.SettlementRecorder
}

type step uint8

const (
	_ step = iota
	create
	confirm
	inquire
)

const createWindowSQL = "interval '24 hours'"

var errExpired = errors.New("payment dispatch expired")

type creationTerms struct {
	amountMinor int64
	currency    string
	payBy       time.Time
}

type dispatch struct {
	paymentID string
	intentID  string
	terms     creationTerms
	createBy  time.Time
	action    step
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
	initial, err := e.claim(ctx, job, nil)
	if err != nil {
		return err
	}
	current := initial
	if initial.action == create {
		if err := e.createAndBindIntent(ctx, initial); err != nil {
			if errors.Is(err, ErrBindingConflict) {
				return e.persist(ctx, job, providerObservation{
					attempt: payworker.DirectAttempt,
					result:  payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"},
				})
			}
			return err
		}
		current, err = e.claim(ctx, job, &initial.terms)
		if err != nil {
			return err
		}
	}
	var intent *stripe.PaymentIntent
	var attempt payworker.ProviderAttempt
	switch current.action {
	case confirm:
		intent, err = e.client.Confirm(ctx, current.paymentID, current.intentID)
		attempt = payworker.DirectAttempt
	case inquire:
		intent, err = e.client.Retrieve(ctx, current.intentID)
		attempt = payworker.InquiryAttempt
	default:
		return nil
	}
	if err != nil && !errors.Is(err, stripeclient.ErrUnavailable) {
		return providerError(err)
	}
	binding := Binding{
		PaymentID: current.paymentID, AccountID: e.source.AccountID, IntentID: current.intentID,
		AmountMinor: current.terms.amountMinor, Currency: current.terms.currency,
	}
	result, requiresAction := observe(binding, intent)
	return e.persist(ctx, job, providerObservation{
		binding:        binding,
		attempt:        attempt,
		result:         result,
		requiresAction: requiresAction,
	})
}

func (e executor) claim(ctx context.Context, job *river.Job[payenqueue.StripeArgs], originalTerms *creationTerms) (dispatch, error) {
	d := dispatch{paymentID: job.Args.PaymentID}
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		var status paymentstate.Status
		var token string
		var review bool
		err := tx.QueryRow(ctx, `SELECT p.amount_minor,p.currency,p.pay_by,p.status,COALESCE(p.payment_token,''),
            p.last_error_code IS NOT DISTINCT FROM $3
            FROM app.payments p JOIN app.stripe_profile s ON s.account_id=p.stripe_account
            WHERE p.payment_id=$1 AND s.account_id=$2 AND NOT s.live_mode AND current_database()='`+paymentstate.StripeOwner+`'
            FOR UPDATE OF p`, d.paymentID, e.source.AccountID, paymentstate.ReviewCode).Scan(
			&d.terms.amountMinor, &d.terms.currency, &d.terms.payBy, &status, &token, &review)
		if errors.Is(err, pgx.ErrNoRows) {
			return river.JobCancel(payworker.ErrRejected)
		}
		if err != nil {
			return err
		}
		if review || status.IsFinal() {
			return nil
		}
		err = d.authorizeTx(ctx, tx, job.ID, status, token, originalTerms)
		if !errors.Is(err, errExpired) {
			return err
		}
		if status == paymentstate.StatusPending && d.intentID == "" {
			return payworker.RejectBeforeDispatchTx(ctx, tx, d.paymentID, job.ID, "expired_before_dispatch", e.record)
		}
		return stopTx(ctx, tx, d.paymentID, "expired")
	})
	return d, err
}

func (d *dispatch) authorizeTx(ctx context.Context, tx pgx.Tx, jobID int64, status paymentstate.Status, token string, originalTerms *creationTerms) error {
	var disputed, expired, windowEnded, pollEnded, authorized, stopped bool
	err := tx.QueryRow(ctx, `SELECT `+paymentstate.HasDisputeSQL+`,
            p.pay_by<=clock_timestamp(),COALESCE(p.uncertain_since + `+createWindowSQL+`<=clock_timestamp(), false),
            COALESCE(p.poll_until,p.pay_by)<=clock_timestamp(), d.confirm_authorized_at IS NOT NULL,
            d.stop_reason IS NOT NULL, COALESCE(i.intent_id,'')
            FROM app.payments p LEFT JOIN app.stripe_intents i USING(payment_id)
            LEFT JOIN app.stripe_dispatch d USING(payment_id) WHERE p.payment_id=$1`, d.paymentID).Scan(
		&disputed, &expired, &windowEnded, &pollEnded, &authorized, &stopped, &d.intentID)
	if err != nil || disputed || stopped {
		return err
	}
	if status == paymentstate.StatusProcessing && (pollEnded || d.intentID == "") {
		return nil
	}
	if d.intentID != "" {
		if !stripehook.ValidPaymentIntentID(d.intentID) {
			return ErrBindingConflict
		}
		if authorized || status == paymentstate.StatusProcessing {
			d.action = inquire
			return nil
		}
	}
	if expired || windowEnded {
		return errExpired
	}
	if token != payenqueue.StripeTestToken || (originalTerms != nil &&
		(originalTerms.amountMinor != d.terms.amountMinor || originalTerms.currency != d.terms.currency || !originalTerms.payBy.Equal(d.terms.payBy))) {
		return stopTx(ctx, tx, d.paymentID, "changed_terms")
	}
	if d.intentID == "" {
		if originalTerms != nil {
			return ErrBindingConflict
		}
		return d.authorizeCreateTx(ctx, tx, jobID)
	}
	return d.authorizeConfirmTx(ctx, tx, jobID)
}

func (d *dispatch) authorizeCreateTx(ctx context.Context, tx pgx.Tx, jobID int64) error {
	var cutoff, dbNow time.Time
	start := time.Now()
	err := tx.QueryRow(ctx, `UPDATE app.payments SET status='uncertain',
                uncertain_since=COALESCE(uncertain_since,clock_timestamp()),river_job_id=$2 WHERE payment_id=$1
                AND pay_by>clock_timestamp() AND dispatch_count=0 AND
                (uncertain_since IS NULL OR uncertain_since+`+createWindowSQL+`>clock_timestamp())
                RETURNING uncertain_since+`+createWindowSQL+`,clock_timestamp()`, d.paymentID, jobID).Scan(&cutoff, &dbNow)
	if errors.Is(err, pgx.ErrNoRows) {
		return errExpired
	}
	if err != nil {
		return err
	}
	d.createBy = start.Add(cutoff.Sub(dbNow))
	d.action = create
	return nil
}

func (d *dispatch) authorizeConfirmTx(ctx context.Context, tx pgx.Tx, jobID int64) error {
	var authorized bool
	err := tx.QueryRow(ctx, `UPDATE app.stripe_dispatch d
            SET confirm_authorized_at=CASE WHEN p.pay_by > claim.at THEN claim.at END
            FROM app.payments p, (SELECT clock_timestamp() AS at) claim
            WHERE d.payment_id=$1 AND d.confirm_authorized_at IS NULL AND d.stop_reason IS NULL
            AND p.payment_id=d.payment_id AND p.status='uncertain' AND p.dispatch_count=0
            RETURNING d.confirm_authorized_at IS NOT NULL`, d.paymentID).Scan(&authorized)
	if errors.Is(err, pgx.ErrNoRows) {
		return river.JobCancel(payworker.ErrRejected)
	}
	if err != nil {
		return err
	}
	if !authorized {
		return errExpired
	}
	d.action = confirm
	_, err = tx.Exec(ctx, `UPDATE app.payments SET dispatch_count=dispatch_count+1, river_job_id=$2 WHERE payment_id=$1`, d.paymentID, jobID)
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
		!stripeclient.MatchesCreateTerms(intent, terms.amountMinor, terms.currency) || intent.Status != stripe.PaymentIntentStatusRequiresPaymentMethod ||
		intent.LatestCharge != nil || intent.PaymentMethod != nil {
		return ErrBindingConflict
	}
	return nil
}

func (e executor) persist(parent context.Context, job *river.Job[payenqueue.StripeArgs], observation providerObservation) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), payworker.PersistTimeout)
	defer cancel()
	var decision payworker.Decision
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		settlementResult := observation.result
		if observation.binding.IntentID != "" {
			if err := observation.binding.checkTx(ctx, tx); errors.Is(err, ErrBindingConflict) {
				settlementResult = payworker.ChargeResult{Status: payworker.StatusConflict, ProviderName: "stripe"}
			} else if err != nil {
				return err
			}
		}
		var err error
		decision, err = payworker.ApplyProviderResultForJobTx(ctx, tx, job.Args.PaymentID, settlementResult, e.record, job.ID, observation.attempt)
		if err != nil {
			return err
		}
		if observation.requiresAction && decision.Kind == payworker.DecisionInsufficient {
			return stopTx(ctx, tx, job.Args.PaymentID, "requires_action")
		}
		return nil
	})
	if err != nil {
		return err
	}
	if observation.requiresAction && decision.Kind == payworker.DecisionInsufficient {
		return river.JobCancel(payworker.ErrUnconfirmed)
	}
	return decision.JobResult()
}
