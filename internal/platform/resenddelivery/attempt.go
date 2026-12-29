package resenddelivery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/webhook/resendhook"
)

type lockedAttempt struct {
	recipient      resendhook.Witness
	provider       string
	receiptEmailID string
	holdReason     string
	boundEmailID   string
	delivered      bool
}

func (t Tracker) lockAttempt(ctx context.Context, tx pgx.Tx, deliveryID, emailID string) (Decision, lockedAttempt, error) {
	var candidates []string
	var attempt lockedAttempt
	source := t.Recipients.SourceID()
	err := tx.QueryRow(ctx, `SELECT ARRAY(
		SELECT d.delivery_id::text FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
		WHERE a.source_id=$1 AND d.delivery_id IN (
			(SELECT delivery_id FROM app.resend_bindings WHERE source_id=$1 AND email_id=$2),
			NULLIF($3::text,'')::uuid)
		ORDER BY d.delivery_id FOR UPDATE OF d)`, source, emailID, deliveryID).Scan(&candidates)
	if err != nil {
		return Decision{}, attempt, err
	}
	if len(candidates) == 0 {
		return Decision{Outcome: Blocked, Reason: ReasonNoAuthorizedAttempt}, attempt, nil
	}
	if len(candidates) > 1 {
		for _, id := range candidates {
			if err := hold(ctx, tx, id, reasonTagConflict); err != nil {
				return Decision{}, attempt, err
			}
		}
		return Decision{Outcome: Blocked, Reason: reasonTagConflict}, attempt, nil
	}
	id := candidates[0]
	err = tx.QueryRow(ctx, `SELECT a.recipient,coalesce(d.provider_name,''),coalesce(d.provider_message_id,''),coalesce(a.hold_reason,''),
		coalesce(b.email_id,''), EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1)
		FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
		LEFT JOIN app.resend_bindings b USING(delivery_id)
		WHERE delivery_id=$1 AND a.source_id=$2`, id, source).Scan(
		&attempt.recipient, &attempt.provider, &attempt.receiptEmailID, &attempt.holdReason, &attempt.boundEmailID, &attempt.delivered)
	if err != nil {
		return Decision{}, attempt, err
	}
	return Decision{Outcome: ready, DeliveryID: id}, attempt, nil
}

func (t Tracker) recordAcceptance(ctx context.Context, tx pgx.Tx, deliveryID, emailID string, jobID *int64) (bool, error) {
	bound, err := bind(ctx, tx, deliveryID, t.Recipients.SourceID(), emailID)
	if err != nil || !bound {
		return false, err
	}
	_, err = tx.Exec(ctx, `UPDATE app.mail_deliveries SET provider_name=$3,provider_message_id=$2,
		status=CASE WHEN status='pending' THEN 'sent' ELSE status END,
		last_error_code=CASE WHEN status='pending' THEN NULL ELSE last_error_code END,
		finalized_at=CASE WHEN status='pending' THEN now() ELSE finalized_at END,
		attempt_count=attempt_count + CASE WHEN $4::bigint IS NULL THEN 0 ELSE 1 END,
		river_job_id=coalesce($4,river_job_id)
		WHERE delivery_id=$1 AND (provider_message_id IS NULL OR provider_message_id=$2)`,
		deliveryID, emailID, resend.ProviderName, jobID)
	if err != nil {
		return false, err
	}
	_, err = tx.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason=NULL WHERE delivery_id=$1
		AND hold_reason IN ('awaiting_binding','resend_unavailable')`, deliveryID)
	return err == nil, err
}

func bind(ctx context.Context, tx pgx.Tx, id, source, emailID string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.resend_bindings (delivery_id,source_id,email_id)
		VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`, id, source, emailID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	var owner string
	err = tx.QueryRow(ctx, `SELECT d.delivery_id::text FROM app.resend_bindings b
		JOIN app.mail_deliveries d USING(delivery_id)
		WHERE b.source_id=$1 AND b.email_id=$2 FOR UPDATE OF d`, source, emailID).Scan(&owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if owner == id {
		return true, nil
	}
	return false, hold(ctx, tx, owner, reasonTagConflict)
}

func hold(ctx context.Context, tx pgx.Tx, id, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason=$2
		WHERE delivery_id=$1 AND hold_reason IS DISTINCT FROM '`+reasonSendConflict+`'`, id, reason)
	return err
}
