package stripepay

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type dispatchAction uint8

const (
	create dispatchAction = iota + 1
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

func (e executor) claim(ctx context.Context, job *river.Job[payenqueue.StripeArgs], originalTerms *creationTerms) (dispatch, error) {
	d := dispatch{paymentID: job.Args.PaymentID}
	err := postgres.Transact(ctx, e.pool, func(tx pgx.Tx) error {
		var status paymentstate.Status
		var token string
		var review bool
		err := tx.QueryRow(ctx, `SELECT p.amount_minor, p.currency, p.pay_by, p.status, COALESCE(p.payment_token,''),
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

func (d *dispatch) authorizeTx(ctx context.Context, tx pgx.Tx, jobID int64,
	status paymentstate.Status, token string, originalTerms *creationTerms,
) error {
	var disputed, expired, windowEnded, pollEnded, confirmAuthorized, stopped bool
	err := tx.QueryRow(ctx, `SELECT `+paymentstate.HasDisputeSQL+`,
		p.pay_by <= clock_timestamp(),
		COALESCE(p.uncertain_since + `+createWindowSQL+` <= clock_timestamp(), false),
		COALESCE(p.poll_until, p.pay_by) <= clock_timestamp(),
		d.confirm_authorized_at IS NOT NULL, d.stop_reason IS NOT NULL, COALESCE(i.intent_id,'')
		FROM app.payments p
		LEFT JOIN app.stripe_intents i USING(payment_id)
		LEFT JOIN app.stripe_dispatch d USING(payment_id)
		WHERE p.payment_id=$1`, d.paymentID).Scan(
		&disputed, &expired, &windowEnded, &pollEnded, &confirmAuthorized, &stopped, &d.intentID)
	if err != nil {
		return err
	}
	if disputed || stopped {
		return nil
	}
	processing := status == paymentstate.StatusProcessing
	if processing && (pollEnded || d.intentID == "") {
		return nil
	}
	if d.intentID != "" && !stripehook.ValidPaymentIntentID(d.intentID) {
		return ErrBindingConflict
	}
	if d.intentID != "" && (confirmAuthorized || processing) {
		d.action = inquire
		return nil
	}
	if expired || windowEnded {
		return errExpired
	}
	if token != payenqueue.StripeTestToken || (originalTerms != nil && !d.terms.equal(*originalTerms)) {
		return stopTx(ctx, tx, d.paymentID, "changed_terms")
	}
	if d.intentID != "" {
		return d.authorizeConfirmTx(ctx, tx, jobID)
	}
	if originalTerms != nil {
		return ErrBindingConflict
	}
	return d.authorizeCreateTx(ctx, tx, jobID)
}

func (d *dispatch) authorizeCreateTx(ctx context.Context, tx pgx.Tx, jobID int64) error {
	var cutoff, dbNow time.Time
	start := time.Now()
	err := tx.QueryRow(ctx, `UPDATE app.payments
		SET status='uncertain', uncertain_since=COALESCE(uncertain_since, clock_timestamp()), river_job_id=$2
		WHERE payment_id=$1 AND pay_by > clock_timestamp() AND dispatch_count=0
		AND (uncertain_since IS NULL OR uncertain_since + `+createWindowSQL+` > clock_timestamp())
		RETURNING uncertain_since + `+createWindowSQL+`, clock_timestamp()`, d.paymentID, jobID).Scan(&cutoff, &dbNow)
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
	_, err = tx.Exec(ctx, `UPDATE app.payments SET dispatch_count=dispatch_count+1, river_job_id=$2
		WHERE payment_id=$1`, d.paymentID, jobID)
	return err
}

func stopTx(ctx context.Context, tx pgx.Tx, id, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE app.stripe_dispatch SET stop_reason=$2 WHERE payment_id=$1 AND stop_reason IS NULL`, id, reason)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE app.payments
		SET status=CASE WHEN status='pending' THEN 'uncertain' ELSE status END,
			uncertain_since=COALESCE(uncertain_since, clock_timestamp()), last_error_code=$2
		WHERE payment_id=$1 AND status IN ('pending','uncertain','processing')`, id, paymentstate.ReviewCode)
	return err
}
