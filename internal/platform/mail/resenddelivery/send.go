package resenddelivery

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/webhook/resendhook"
)

const (
	cancelNotAuthorized    = "resend_not_authorized"
	cancelExpired          = "expired"
	cancelRecipientChanged = "recipient_changed"
	cancelRequestChanged   = "request_changed"
	cancelMissingRequest   = "missing_request"
)

type authorizedAttempt struct {
	recipient    resendhook.Witness
	request      resendhook.Witness
	authorizedAt time.Time
	dbNow        time.Time
	readAt       time.Time
	held         bool
}

type authOutcome struct {
	prepared   mailworker.Prepared
	holdReason string
}

func (t Tracker) prepareTx(
	prepare func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error),
	sender *resend.Client,
) func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
	return func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		prepared, err := prepare(ctx, tx, d)
		if err != nil || !prepared.IsReady() {
			return prepared, err
		}
		msg, err := prepared.Message(d)
		if err != nil {
			return mailworker.Prepared{}, mailtemplate.ErrInvalid
		}
		return t.authorizeTx(ctx, tx, prepared, sender.ApplySenderDefaults(msg))
	}
}

func (t Tracker) authorizeTx(ctx context.Context, tx pgx.Tx, prepared mailworker.Prepared, msg mail.Message) (mailworker.Prepared, error) {
	recipientWitness, err := t.Recipients.Witness(msg.To)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	requestWitness, err := t.Recipients.RequestWitness(msg)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	attempt, found, err := ensureAttemptTx(ctx, tx, msg.DeliveryID, t.Recipients.SourceID(), recipientWitness, requestWitness)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	if !found {
		return mailworker.Cancel(cancelNotAuthorized), nil
	}
	outcome := t.evaluateAttempt(prepared, attempt, recipientWitness, requestWitness)
	if outcome.holdReason != "" {
		if err := holdAttemptTx(ctx, tx, msg.DeliveryID, outcome.holdReason); err != nil {
			return mailworker.Prepared{}, err
		}
	}
	return outcome.prepared, nil
}

func (t Tracker) evaluateAttempt(
	prepared mailworker.Prepared,
	attempt authorizedAttempt,
	recipientWitness, requestWitness resendhook.Witness,
) authOutcome {
	expiry := attempt.authorizedAt.Add(resend.IdempotencyWindow)
	if !expiry.After(attempt.dbNow) {
		return authOutcome{prepared: mailworker.Cancel(cancelExpired)}
	}
	if attempt.held {
		return authOutcome{prepared: mailworker.Retry(mailworker.ErrSourceUnavailable)}
	}
	if !t.Recipients.Match(attempt.recipient, recipientWitness) {
		return authOutcome{prepared: mailworker.Cancel(cancelRecipientChanged)}
	}
	if !t.Recipients.Match(attempt.request, requestWitness) {
		reason := cancelRequestChanged
		if len(attempt.request) == 0 {
			reason = cancelMissingRequest
		}
		return authOutcome{prepared: mailworker.Cancel(reason), holdReason: reason}
	}
	return authOutcome{prepared: prepared.LimitSendDeadline(attempt.readAt.Add(expiry.Sub(attempt.dbNow)))}
}

func ensureAttemptTx(
	ctx context.Context,
	tx pgx.Tx,
	deliveryID, sourceID string,
	recipientWitness, requestWitness resendhook.Witness,
) (authorizedAttempt, bool, error) {
	_, err := tx.Exec(ctx, `INSERT INTO app.resend_attempts (delivery_id, source_id, recipient, request_witness)
		SELECT delivery_id, $2, $3, $4
		FROM app.mail_deliveries
		WHERE delivery_id = $1 AND status = 'pending' AND send_by > clock_timestamp()
		ON CONFLICT DO NOTHING`, deliveryID, sourceID, recipientWitness, requestWitness)
	if err != nil {
		return authorizedAttempt{}, false, err
	}
	attempt := authorizedAttempt{readAt: time.Now()}
	err = tx.QueryRow(ctx, `SELECT
		recipient,
		request_witness,
		authorized_at,
		statement_timestamp(),
		hold_reason IS NOT NULL
		FROM app.resend_attempts
		WHERE delivery_id = $1 AND source_id = $2`, deliveryID, sourceID).Scan(
		&attempt.recipient,
		&attempt.request,
		&attempt.authorizedAt,
		&attempt.dbNow,
		&attempt.held,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return authorizedAttempt{}, false, nil
	}
	if err != nil {
		return authorizedAttempt{}, false, err
	}
	return attempt, true, nil
}

func (t Tracker) recordResponseTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, receipt mail.Receipt) error {
	lookup, err := t.lockAttemptTx(ctx, tx, deliveryID, receipt.MessageID)
	if err != nil {
		return err
	}
	attempt := lookup.attempt
	if lookup.blockedReason != "" || attempt.deliveryID != deliveryID || attempt.conflictsWithEmail(receipt.MessageID) {
		return cancelPendingForSendConflictTx(ctx, tx, deliveryID, jobID)
	}
	bound, err := attempt.recordAcceptanceTx(ctx, tx, receipt.MessageID, &jobID)
	if err != nil {
		return err
	}
	if !bound {
		return cancelPendingForSendConflictTx(ctx, tx, deliveryID, jobID)
	}
	return nil
}

func cancelPendingForSendConflictTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64) error {
	if err := holdAttemptTx(ctx, tx, deliveryID, reasonSendConflict); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET attempt_count = attempt_count + 1,
			river_job_id = $2,
			status = CASE WHEN status = 'pending' THEN 'cancelled' ELSE status END,
			last_error_code = CASE WHEN status = 'pending' THEN $3 ELSE last_error_code END,
			finalized_at = CASE WHEN status = 'pending' THEN now() ELSE finalized_at END
		WHERE delivery_id = $1`, deliveryID, jobID, reasonSendConflict)
	return err
}
