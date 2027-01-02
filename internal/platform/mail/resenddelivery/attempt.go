package resenddelivery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/webhook/resendhook"
)

const (
	legacyHoldAwaitingBinding   = "awaiting_binding"
	legacyHoldResendUnavailable = "resend_unavailable"
)

type lockedAttempt struct {
	deliveryID     string
	sourceID       string
	recipient      resendhook.Witness
	provider       string
	receiptEmailID string
	holdReason     string
	boundEmailID   string
	delivered      bool
}

func (a lockedAttempt) isAccepted() bool {
	return a.boundEmailID != "" && a.receiptEmailID != ""
}

func (a lockedAttempt) alreadySatisfies(eventType string) bool {
	return a.delivered || (eventType == resendhook.Sent && a.isAccepted())
}

func (a lockedAttempt) conflictsWithEmail(emailID string) bool {
	return (a.provider != "" && a.provider != resend.ProviderName) ||
		(a.receiptEmailID != "" && a.receiptEmailID != emailID) ||
		(a.boundEmailID != "" && a.boundEmailID != emailID)
}

type attemptLookup struct {
	attempt       lockedAttempt
	blockedReason string
}

func (t Tracker) lockAttemptTx(ctx context.Context, tx pgx.Tx, deliveryID, emailID string) (attemptLookup, error) {
	sourceID := t.Recipients.SourceID()
	var candidates []string
	err := tx.QueryRow(ctx, `SELECT ARRAY(
		SELECT d.delivery_id::text
		FROM app.mail_deliveries d
		JOIN app.resend_attempts a USING (delivery_id)
		WHERE a.source_id = $1
			AND d.delivery_id IN (
				(SELECT delivery_id FROM app.resend_bindings WHERE source_id = $1 AND email_id = $2),
				NULLIF($3::text, '')::uuid
			)
		ORDER BY d.delivery_id
		FOR UPDATE OF d)`, sourceID, emailID, deliveryID).Scan(&candidates)
	if err != nil {
		return attemptLookup{}, err
	}
	if len(candidates) == 0 {
		return attemptLookup{blockedReason: ReasonNoAuthorizedAttempt}, nil
	}
	if len(candidates) > 1 {
		for _, candidateID := range candidates {
			if err := holdAttemptTx(ctx, tx, candidateID, reasonTagConflict); err != nil {
				return attemptLookup{}, err
			}
		}
		return attemptLookup{blockedReason: reasonTagConflict}, nil
	}
	attempt := lockedAttempt{deliveryID: candidates[0], sourceID: sourceID}
	err = tx.QueryRow(ctx, `SELECT
		a.recipient,
		coalesce(d.provider_name, ''),
		coalesce(d.provider_message_id, ''),
		coalesce(a.hold_reason, ''),
		coalesce(b.email_id, ''),
		EXISTS (SELECT FROM app.mail_delivered WHERE delivery_id = $1)
		FROM app.mail_deliveries d
		JOIN app.resend_attempts a USING (delivery_id)
		LEFT JOIN app.resend_bindings b USING (delivery_id)
		WHERE d.delivery_id = $1 AND a.source_id = $2`, attempt.deliveryID, sourceID).Scan(
		&attempt.recipient,
		&attempt.provider,
		&attempt.receiptEmailID,
		&attempt.holdReason,
		&attempt.boundEmailID,
		&attempt.delivered,
	)
	if err != nil {
		return attemptLookup{}, err
	}
	return attemptLookup{attempt: attempt}, nil
}

func (a lockedAttempt) recordAcceptanceTx(ctx context.Context, tx pgx.Tx, emailID string, jobID *int64) (bool, error) {
	bound, err := a.bindEmailTx(ctx, tx, emailID)
	if err != nil || !bound {
		return false, err
	}
	_, err = tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET provider_name = $2,
			provider_message_id = $3,
			status = CASE WHEN status = 'pending' THEN 'sent' ELSE status END,
			last_error_code = CASE WHEN status = 'pending' THEN NULL ELSE last_error_code END,
			finalized_at = CASE WHEN status = 'pending' THEN now() ELSE finalized_at END,
			attempt_count = attempt_count + CASE WHEN $4::bigint IS NULL THEN 0 ELSE 1 END,
			river_job_id = coalesce($4, river_job_id)
		WHERE delivery_id = $1 AND (provider_message_id IS NULL OR provider_message_id = $3)`,
		a.deliveryID, resend.ProviderName, emailID, jobID)
	if err != nil {
		return false, err
	}
	_, err = tx.Exec(ctx, `UPDATE app.resend_attempts
		SET hold_reason = NULL
		WHERE delivery_id = $1 AND hold_reason IN ($2, $3)`,
		a.deliveryID, legacyHoldAwaitingBinding, legacyHoldResendUnavailable)
	if err != nil {
		return false, err
	}
	return true, nil
}

func (a lockedAttempt) bindEmailTx(ctx context.Context, tx pgx.Tx, emailID string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.resend_bindings (delivery_id, source_id, email_id)
		VALUES ($1, $2, $3)
		ON CONFLICT DO NOTHING`, a.deliveryID, a.sourceID, emailID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	var owner string
	err = tx.QueryRow(ctx, `SELECT d.delivery_id::text
		FROM app.resend_bindings b
		JOIN app.mail_deliveries d USING (delivery_id)
		WHERE b.source_id = $1 AND b.email_id = $2
		FOR UPDATE OF d`, a.sourceID, emailID).Scan(&owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if owner == a.deliveryID {
		return true, nil
	}
	if err := holdAttemptTx(ctx, tx, owner, reasonTagConflict); err != nil {
		return false, err
	}
	return false, nil
}

func (a lockedAttempt) blockTx(ctx context.Context, tx pgx.Tx, reason string) (Decision, error) {
	if reason != a.holdReason {
		if err := holdAttemptTx(ctx, tx, a.deliveryID, reason); err != nil {
			return Decision{}, err
		}
	}
	return Decision{Outcome: Blocked, DeliveryID: a.deliveryID, Reason: reason}, nil
}

func holdAttemptTx(ctx context.Context, tx pgx.Tx, deliveryID, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE app.resend_attempts
		SET hold_reason = $2
		WHERE delivery_id = $1 AND hold_reason IS DISTINCT FROM $3`,
		deliveryID, reason, reasonSendConflict)
	return err
}
