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

func (t Tracker) ApplyTx(ctx context.Context, tx pgx.Tx, event resendhook.Notice) (Decision, error) {
	d, err := t.assess(ctx, tx, event)
	if err != nil || d.Outcome != ready {
		return d, err
	}
	bound, err := t.recordAcceptance(ctx, tx, d.DeliveryID, event.Delivery.EmailID, nil)
	if err != nil {
		return Decision{}, err
	}
	if !bound {
		d.Outcome, d.Reason = Blocked, reasonTagConflict
		return d, hold(ctx, tx, d.DeliveryID, d.Reason)
	}
	if event.Type == resendhook.Delivered {
		if err := t.recordDelivery(ctx, tx, d.DeliveryID, event.Delivery.OccurredAt); err != nil {
			return Decision{}, err
		}
	}
	d.Outcome = Applied
	return d, nil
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

func (t Tracker) assessAttempt(id string, event resendhook.Notice, attempt lockedAttempt) (Decision, bool) {
	switch attempt.holdReason {
	case reasonSendConflict, reasonTagConflict, reasonEmailConflict, reasonRecipientConflict:
		return Decision{Outcome: Blocked, DeliveryID: id, Reason: attempt.holdReason}, false
	}

	n := event.Delivery
	var conflict string
	switch {
	case n.DeliveryID != "" && n.DeliveryID != id:
		conflict = reasonTagConflict
	case !t.Recipients.Match(attempt.recipient, n.Recipient):
		conflict = reasonRecipientConflict
	case attempt.provider != "" && attempt.provider != resend.ProviderName,
		attempt.receiptEmailID != "" && attempt.receiptEmailID != n.EmailID,
		attempt.boundEmailID != "" && attempt.boundEmailID != n.EmailID:
		conflict = reasonEmailConflict
	case attempt.delivered || (event.Type == resendhook.Sent && attempt.boundEmailID != "" && attempt.receiptEmailID != ""):
		return Decision{Outcome: AlreadyApplied, DeliveryID: id}, false
	default:
		return Decision{Outcome: ready, DeliveryID: id}, false
	}
	return Decision{Outcome: Blocked, DeliveryID: id, Reason: conflict}, true
}

func (t Tracker) recordDelivery(ctx context.Context, tx pgx.Tx, deliveryID string, deliveredAt time.Time) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_delivered(delivery_id,delivered_at) VALUES($1,$2)
		ON CONFLICT DO NOTHING`, deliveryID, deliveredAt)
	if err != nil || tag.RowsAffected() == 0 || t.OnDeliveredTx == nil {
		return err
	}
	fact := Delivered{DeliveryID: deliveryID, DeliveredAt: deliveredAt}
	err = tx.QueryRow(ctx, `SELECT delivery_key,source_kind,source_id FROM app.mail_deliveries
		WHERE delivery_id=$1`, deliveryID).Scan(&fact.DeliveryKey, &fact.SourceKind, &fact.SourceID)
	if err != nil {
		return err
	}
	return t.OnDeliveredTx(ctx, tx, fact)
}
