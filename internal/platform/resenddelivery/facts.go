package resenddelivery

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/webhook/resendhook"
)

type Outcome string

const (
	ready          Outcome = "ready"
	Applied        Outcome = "applied"
	AlreadyApplied Outcome = "already_applied"
	Blocked        Outcome = "blocked"
)

type Decision struct {
	Outcome    Outcome
	DeliveryID string
	Reason     string
}

const (
	ReasonNoAuthorizedAttempt       = "no_authorized_attempt"
	ReasonInvalidSourceOrProjection = "invalid_source_or_projection"
)

const (
	reasonSendConflict      = "send_conflict"
	reasonTagConflict       = "tag_conflict"
	reasonRecipientConflict = "recipient_conflict"
	reasonEmailConflict     = "email_conflict"
)

type acceptance struct {
	deliveryID  string
	emailID     string
	jobID       *int64
	deliveredAt time.Time
}

type lockedAttempt struct {
	recipient      resendhook.Witness
	provider       string
	receiptEmailID string
	holdReason     string
	boundEmailID   string
	delivered      bool
}

func (t Tracker) assess(ctx context.Context, tx pgx.Tx, event resendhook.Notice) (Decision, error) {
	n := event.Delivery
	if t.Recipients == nil || event.SourceID == "" || event.SourceID != t.Recipients.SourceID() ||
		(event.Type != resendhook.Sent && event.Type != resendhook.Delivered) ||
		n.OccurredAt.IsZero() || !mail.ValidResendEmailID(n.EmailID) || len(n.Recipient) == 0 ||
		(n.DeliveryID != "" && !strict.ValidUUID(n.DeliveryID)) {
		return Decision{Outcome: Blocked, Reason: ReasonInvalidSourceOrProjection}, nil
	}
	d, attempt, err := t.lockAttempt(ctx, tx, n.DeliveryID, n.EmailID)
	if err != nil || d.Outcome != ready {
		return d, err
	}
	decision, writeHold := t.assessAttempt(d.DeliveryID, event, attempt)
	if writeHold {
		return decision, hold(ctx, tx, d.DeliveryID, decision.Reason)
	}
	return decision, nil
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

func (t Tracker) assessAttempt(id string, event resendhook.Notice, attempt lockedAttempt) (Decision, bool) {
	n := event.Delivery
	decision := Decision{Outcome: ready}
	var writeHold bool
	switch {
	case attempt.holdReason == reasonSendConflict || attempt.holdReason == reasonTagConflict ||
		attempt.holdReason == reasonEmailConflict || attempt.holdReason == reasonRecipientConflict:
		decision = Decision{Outcome: Blocked, Reason: attempt.holdReason}
	case n.DeliveryID != "" && n.DeliveryID != id:
		decision, writeHold = Decision{Outcome: Blocked, Reason: reasonTagConflict}, true
	case !t.Recipients.Match(attempt.recipient, n.Recipient):
		decision, writeHold = Decision{Outcome: Blocked, Reason: reasonRecipientConflict}, true
	case attempt.provider != "" && attempt.provider != resend.ProviderName, attempt.receiptEmailID != "" && attempt.receiptEmailID != n.EmailID,
		attempt.boundEmailID != "" && attempt.boundEmailID != n.EmailID:
		decision, writeHold = Decision{Outcome: Blocked, Reason: reasonEmailConflict}, true
	case attempt.delivered || (event.Type == resendhook.Sent && attempt.boundEmailID != "" && attempt.receiptEmailID != ""):
		decision = Decision{Outcome: AlreadyApplied}
	}
	decision.DeliveryID = id
	return decision, writeHold
}

func (t Tracker) ApplyTx(ctx context.Context, tx pgx.Tx, event resendhook.Notice) (Decision, error) {
	d, err := t.assess(ctx, tx, event)
	if err != nil || d.Outcome != ready {
		return d, err
	}
	a := acceptance{deliveryID: d.DeliveryID, emailID: event.Delivery.EmailID}
	if event.Type == resendhook.Delivered {
		a.deliveredAt = event.Delivery.OccurredAt
	}
	ok, err := t.record(ctx, tx, a)
	if err != nil {
		return Decision{}, err
	}
	if !ok {
		d.Outcome, d.Reason = Blocked, reasonTagConflict
		return d, hold(ctx, tx, d.DeliveryID, d.Reason)
	}
	d.Outcome = Applied
	return d, nil
}

func (t Tracker) record(ctx context.Context, tx pgx.Tx, a acceptance) (bool, error) {
	ok, err := bind(ctx, tx, a.deliveryID, t.Recipients.SourceID(), a.emailID)
	if err != nil || !ok {
		return false, err
	}
	_, err = tx.Exec(ctx, `UPDATE app.mail_deliveries SET provider_name=$3,provider_message_id=$2,
		status=CASE WHEN status='pending' THEN 'sent' ELSE status END,
		last_error_code=CASE WHEN status='pending' THEN NULL ELSE last_error_code END,
		finalized_at=CASE WHEN status='pending' THEN now() ELSE finalized_at END,
		attempt_count=attempt_count + CASE WHEN $4::bigint IS NULL THEN 0 ELSE 1 END,
		river_job_id=coalesce($4,river_job_id)
		WHERE delivery_id=$1 AND (provider_message_id IS NULL OR provider_message_id=$2)`,
		a.deliveryID, a.emailID, resend.ProviderName, a.jobID)
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason=NULL WHERE delivery_id=$1
		AND hold_reason IN ('awaiting_binding','resend_unavailable')`, a.deliveryID); err != nil {
		return false, err
	}
	if a.deliveredAt.IsZero() {
		return true, nil
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_delivered(delivery_id,delivered_at) VALUES($1,$2)
		ON CONFLICT DO NOTHING`, a.deliveryID, a.deliveredAt)
	if err != nil || tag.RowsAffected() == 0 || t.OnDeliveredTx == nil {
		return err == nil, err
	}
	fact := Delivered{DeliveryID: a.deliveryID, DeliveredAt: a.deliveredAt}
	err = tx.QueryRow(ctx, `SELECT delivery_key,source_kind,source_id FROM app.mail_deliveries
		WHERE delivery_id=$1`, a.deliveryID).Scan(&fact.DeliveryKey, &fact.SourceKind, &fact.SourceID)
	if err != nil {
		return false, err
	}
	err = t.OnDeliveredTx(ctx, tx, fact)
	return err == nil, err
}
