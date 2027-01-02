// Package resenddelivery tracks outbound Resend send authorizations and
// correlates inbound Resend delivery webhooks into durable acceptance and
// delivery evidence, holding conflicts for review.
package resenddelivery

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resenddelivery/internal/privileges"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/worker"
)

// Tracker authorizes outbound Resend attempts using HMAC recipient/request
// witnesses and applies verified Resend webhook notices transactionally.
type Tracker struct {
	Recipients *resendhook.Recipients
	// OnDeliveredTx optionally runs inside the delivery transaction the first time a delivery is marked delivered.
	OnDeliveredTx func(context.Context, pgx.Tx, Delivered) error
}

// Delivered carries the confirmed delivery fact passed to Tracker.OnDeliveredTx.
type Delivered struct {
	DeliveryID  string
	DeliveryKey string
	SourceKind  string
	SourceID    string
	DeliveredAt time.Time
}

// Local binds product privilege checks, local transactional preparation, and
// optional post-delivery hooks to a tracked Resend worker and webhook consumer.
type Local struct {
	CheckAccess   func(context.Context, *pgxpool.Pool) error
	PrepareTx     func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
	OnDeliveredTx func(context.Context, pgx.Tx, Delivered) error
	BeforeIntake  worker.BeforeIntake
}

func (l Local) source() mailworker.LocalSource {
	return mailworker.LocalSource{
		CheckAccess:  l.CheckAccess,
		PrepareTx:    l.PrepareTx,
		BeforeIntake: l.BeforeIntake,
	}
}

func (t Tracker) prepareTx(prepare func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error), sender *resend.Client) func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
	return func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		prepared, err := prepare(ctx, tx, d)
		if err != nil || !prepared.IsReady() {
			return prepared, err
		}
		msg, err := prepared.Message(d)
		if err != nil {
			return mailworker.Prepared{}, mailtemplate.ErrInvalid
		}
		return t.authorize(ctx, tx, prepared, sender.ApplySenderDefaults(msg))
	}
}

func checkDeliveryAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "resend_delivery", `SELECT has_table_privilege('app.resend_attempts','SELECT')
		AND has_column_privilege('app.resend_attempts','hold_reason','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.resend_attempts',col,'INSERT'))
			FROM unnest(ARRAY[`+privileges.AttemptInsertColumns+`]) AS col)
		AND has_table_privilege('app.resend_bindings','SELECT')
		AND has_table_privilege('app.resend_bindings','INSERT')
		AND has_table_privilege('app.mail_delivered','SELECT')
		AND has_table_privilege('app.mail_delivered','INSERT')`)
}

func (t Tracker) authorize(ctx context.Context, tx pgx.Tx, prepared mailworker.Prepared, msg mail.Message) (mailworker.Prepared, error) {
	w, err := t.Recipients.Witness(msg.To)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	request, err := t.Recipients.RequestWitness(msg)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.resend_attempts (delivery_id,source_id,recipient,request_witness)
		SELECT delivery_id,$2,$3,$4 FROM app.mail_deliveries
		WHERE delivery_id=$1 AND status='pending' AND send_by>clock_timestamp()
		ON CONFLICT DO NOTHING`, msg.DeliveryID, t.Recipients.SourceID(), w, request)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	var recipient, original resendhook.Witness
	var held bool
	var authorized, dbNow time.Time
	start := time.Now()
	err = tx.QueryRow(ctx, `SELECT recipient, request_witness, authorized_at, statement_timestamp(), hold_reason IS NOT NULL
		FROM app.resend_attempts WHERE delivery_id=$1 AND source_id=$2`, msg.DeliveryID, t.Recipients.SourceID()).Scan(&recipient, &original, &authorized, &dbNow, &held)
	if errors.Is(err, pgx.ErrNoRows) {
		return mailworker.Cancel("resend_not_authorized"), nil
	}
	if err != nil {
		return mailworker.Prepared{}, err
	}
	expiry := authorized.Add(resend.IdempotencyWindow)
	if !expiry.After(dbNow) {
		return mailworker.Cancel("expired"), nil
	}
	if held {
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	}
	if !t.Recipients.Match(recipient, w) {
		return mailworker.Cancel("recipient_changed"), nil
	}
	if !t.Recipients.Match(original, request) {
		reason := "request_changed"
		if len(original) == 0 {
			reason = "missing_request"
		}
		return mailworker.Cancel(reason), hold(ctx, tx, msg.DeliveryID, reason)
	}
	return prepared.LimitSendDeadline(start.Add(expiry.Sub(dbNow))), nil
}

func (t Tracker) recordResponseTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, r mail.Receipt) error {
	attempt, blockedReason, err := t.lockAttempt(ctx, tx, deliveryID, r.MessageID)
	if err != nil {
		return err
	}
	if blockedReason != "" || attempt.deliveryID != deliveryID ||
		(attempt.receiptEmailID != "" && attempt.receiptEmailID != r.MessageID) {
		return cancelPendingForSendConflictTx(ctx, tx, deliveryID, jobID)
	}
	bound, err := attempt.recordAcceptance(ctx, tx, r.MessageID, &jobID)
	if err != nil || bound {
		return err
	}
	return cancelPendingForSendConflictTx(ctx, tx, deliveryID, jobID)
}

func cancelPendingForSendConflictTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64) error {
	if err := hold(ctx, tx, deliveryID, reasonSendConflict); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries SET
		attempt_count=attempt_count+1, river_job_id=$2,
		status=CASE WHEN status='pending' THEN 'cancelled' ELSE status END,
		last_error_code=CASE WHEN status='pending' THEN $3 ELSE last_error_code END,
		finalized_at=CASE WHEN status='pending' THEN now() ELSE finalized_at END
		WHERE delivery_id=$1`, deliveryID, jobID, reasonSendConflict)
	return err
}
