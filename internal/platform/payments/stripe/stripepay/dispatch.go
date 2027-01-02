package stripepay

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/postgres"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type dispatchAction uint8

const (
	actionNone dispatchAction = iota
	actionCreate
	actionConfirm
	actionInquire
)

const (
	stopReasonExpired        = "expired"
	stopReasonChangedTerms   = "changed_terms"
	stopReasonRequiresAction = "requires_action"
	declineExpiredBeforeSend = "expired_before_dispatch"
	createWindowSQL          = "interval '24 hours'"
)

const (
	lockPaymentSQL = `SELECT p.amount_minor, p.currency, p.pay_by, p.status, COALESCE(p.payment_token, ''),
		p.last_error_code IS NOT DISTINCT FROM $3
		FROM app.payments p
		JOIN app.stripe_profile s ON s.account_id = p.stripe_account
		WHERE p.payment_id = $1 AND s.account_id = $2 AND NOT s.live_mode AND current_database() = $4
		FOR UPDATE OF p`
	dispatchStateSQL = `SELECT ` + paymentstate.HasDisputeSQL + `,
		p.pay_by <= clock_timestamp(),
		COALESCE(p.uncertain_since + ` + createWindowSQL + ` <= clock_timestamp(), false),
		COALESCE(p.poll_until, p.pay_by) <= clock_timestamp(),
		d.confirm_authorized_at IS NOT NULL,
		d.stop_reason IS NOT NULL,
		COALESCE(i.intent_id, '')
		FROM app.payments p
		LEFT JOIN app.stripe_intents i USING (payment_id)
		LEFT JOIN app.stripe_dispatch d USING (payment_id)
		WHERE p.payment_id = $1`
	authorizeCreateSQL = `UPDATE app.payments
		SET status = 'uncertain',
			uncertain_since = COALESCE(uncertain_since, clock_timestamp()),
			river_job_id = $2
		WHERE payment_id = $1
			AND pay_by > clock_timestamp()
			AND dispatch_count = 0
			AND (uncertain_since IS NULL OR uncertain_since + ` + createWindowSQL + ` > clock_timestamp())
		RETURNING uncertain_since + ` + createWindowSQL + `, clock_timestamp()`
	authorizeConfirmSQL = `UPDATE app.stripe_dispatch d
		SET confirm_authorized_at = CASE WHEN p.pay_by > claim.at THEN claim.at END
		FROM app.payments p, (SELECT clock_timestamp() AS at) claim
		WHERE d.payment_id = $1
			AND d.confirm_authorized_at IS NULL
			AND d.stop_reason IS NULL
			AND p.payment_id = d.payment_id
			AND p.status = 'uncertain'
			AND p.dispatch_count = 0
		RETURNING d.confirm_authorized_at IS NOT NULL`
	recordConfirmDispatchSQL = `UPDATE app.payments
		SET dispatch_count = dispatch_count + 1, river_job_id = $2
		WHERE payment_id = $1`
	stopDispatchSQL = `UPDATE app.stripe_dispatch
		SET stop_reason = $2
		WHERE payment_id = $1 AND stop_reason IS NULL`
	markReviewSQL = `UPDATE app.payments
		SET status = CASE WHEN status = 'pending' THEN 'uncertain' ELSE status END,
			uncertain_since = COALESCE(uncertain_since, clock_timestamp()),
			last_error_code = $2
		WHERE payment_id = $1 AND status IN ('pending', 'uncertain', 'processing')`
)

var errExpired = errors.New("payment dispatch expired")

type creationTerms struct {
	amountMinor int64
	currency    string
	payBy       time.Time
}

func (t creationTerms) equal(other creationTerms) bool {
	return t.amountMinor == other.amountMinor && t.currency == other.currency && t.payBy.Equal(other.payBy)
}

type dispatch struct {
	paymentID string
	intentID  string
	terms     creationTerms
	createBy  time.Time
	action    dispatchAction
}

func (d *dispatch) binding(accountID string) Binding {
	return Binding{
		PaymentID:   d.paymentID,
		AccountID:   accountID,
		IntentID:    d.intentID,
		AmountMinor: d.terms.amountMinor,
		Currency:    d.terms.currency,
	}
}

type lockedPayment struct {
	terms  creationTerms
	status paymentstate.Status
	token  string
	review bool
}

type dispatchState struct {
	disputed          bool
	payByExpired      bool
	createWindowEnded bool
	pollEnded         bool
	confirmAuthorized bool
	stopped           bool
	intentID          string
}

func (e executor) claimInitial(ctx context.Context, job *river.Job[payenqueue.StripeArgs]) (dispatch, error) {
	return e.claim(ctx, job, nil)
}

func (e executor) claimAfterCreate(ctx context.Context, job *river.Job[payenqueue.StripeArgs], createdTerms creationTerms) (dispatch, error) {
	return e.claim(ctx, job, &createdTerms)
}

func (e executor) claim(ctx context.Context, job *river.Job[payenqueue.StripeArgs], originalTerms *creationTerms) (dispatch, error) {
	d := dispatch{paymentID: job.Args.PaymentID}
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		locked, err := lockPaymentForDispatchTx(ctx, tx, d.paymentID, e.source.AccountID)
		if errors.Is(err, pgx.ErrNoRows) {
			return river.JobCancel(payworker.ErrRejected)
		}
		if err != nil {
			return err
		}
		d.terms = locked.terms
		if locked.review || locked.status.IsFinal() {
			return nil
		}
		err = d.authorizeTx(ctx, tx, job.ID, locked, originalTerms)
		if !errors.Is(err, errExpired) {
			return err
		}
		if locked.status == paymentstate.StatusPending && d.intentID == "" {
			return payworker.RejectBeforeDispatchTx(ctx, tx, d.paymentID, job.ID, declineExpiredBeforeSend, e.record)
		}
		return stopTx(ctx, tx, d.paymentID, stopReasonExpired)
	})
	return d, err
}

func lockPaymentForDispatchTx(ctx context.Context, tx pgx.Tx, paymentID, accountID string) (lockedPayment, error) {
	var p lockedPayment
	err := tx.QueryRow(ctx, lockPaymentSQL,
		paymentID, accountID, paymentstate.ReviewCode, paymentstate.StripeOwner).Scan(
		&p.terms.amountMinor, &p.terms.currency, &p.terms.payBy, &p.status, &p.token, &p.review)
	if err != nil {
		return lockedPayment{}, err
	}
	return p, nil
}

func loadDispatchStateTx(ctx context.Context, tx pgx.Tx, paymentID string) (dispatchState, error) {
	var s dispatchState
	err := tx.QueryRow(ctx, dispatchStateSQL, paymentID).Scan(
		&s.disputed, &s.payByExpired, &s.createWindowEnded, &s.pollEnded,
		&s.confirmAuthorized, &s.stopped, &s.intentID)
	if err != nil {
		return dispatchState{}, err
	}
	return s, nil
}

func (d *dispatch) authorizeTx(
	ctx context.Context,
	tx pgx.Tx,
	jobID int64,
	locked lockedPayment,
	originalTerms *creationTerms,
) error {
	state, err := loadDispatchStateTx(ctx, tx, d.paymentID)
	if err != nil {
		return err
	}
	d.intentID = state.intentID
	processing := locked.status == paymentstate.StatusProcessing
	switch {
	case state.disputed || state.stopped:
		return nil
	case processing && (state.pollEnded || d.intentID == ""):
		return nil
	case d.intentID != "" && !stripehook.ValidPaymentIntentID(d.intentID):
		return ErrBindingConflict
	case d.intentID != "" && (state.confirmAuthorized || processing):
		d.action = actionInquire
		return nil
	case state.payByExpired || state.createWindowEnded:
		return errExpired
	case locked.token != payenqueue.StripeTestToken:
		return stopTx(ctx, tx, d.paymentID, stopReasonChangedTerms)
	case originalTerms != nil && !d.terms.equal(*originalTerms):
		return stopTx(ctx, tx, d.paymentID, stopReasonChangedTerms)
	case d.intentID != "":
		return d.authorizeConfirmTx(ctx, tx, jobID)
	case originalTerms != nil:
		return ErrBindingConflict
	default:
		return d.authorizeCreateTx(ctx, tx, jobID)
	}
}

func (d *dispatch) authorizeCreateTx(ctx context.Context, tx pgx.Tx, jobID int64) error {
	var cutoff, dbNow time.Time
	start := time.Now()
	err := tx.QueryRow(ctx, authorizeCreateSQL, d.paymentID, jobID).Scan(&cutoff, &dbNow)
	if errors.Is(err, pgx.ErrNoRows) {
		return errExpired
	}
	if err != nil {
		return err
	}
	d.createBy = start.Add(cutoff.Sub(dbNow))
	d.action = actionCreate
	return nil
}

func (d *dispatch) authorizeConfirmTx(ctx context.Context, tx pgx.Tx, jobID int64) error {
	var authorized bool
	err := tx.QueryRow(ctx, authorizeConfirmSQL, d.paymentID).Scan(&authorized)
	if errors.Is(err, pgx.ErrNoRows) {
		return river.JobCancel(payworker.ErrRejected)
	}
	if err != nil {
		return err
	}
	if !authorized {
		return errExpired
	}
	d.action = actionConfirm
	_, err = tx.Exec(ctx, recordConfirmDispatchSQL, d.paymentID, jobID)
	return err
}

func stopTx(ctx context.Context, tx pgx.Tx, paymentID, reason string) error {
	if _, err := tx.Exec(ctx, stopDispatchSQL, paymentID, reason); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, markReviewSQL, paymentID, paymentstate.ReviewCode)
	return err
}
