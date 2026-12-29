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
	if !t.validNotice(event) {
		return Decision{Outcome: Blocked, Reason: ReasonInvalidSourceOrProjection}, nil
	}
	n := event.Delivery
	attempt, blockedReason, err := t.lockAttempt(ctx, tx, n.DeliveryID, n.EmailID)
	if err != nil {
		return Decision{}, err
	}
	if blockedReason != "" {
		return Decision{Outcome: Blocked, Reason: blockedReason}, nil
	}
	if reason := t.conflict(attempt, n); reason != "" {
		return attempt.block(ctx, tx, reason)
	}
	accepted := attempt.boundEmailID != "" && attempt.receiptEmailID != ""
	if attempt.delivered || (event.Type == resendhook.Sent && accepted) {
		return Decision{Outcome: AlreadyApplied, DeliveryID: attempt.deliveryID}, nil
	}

	bound, err := attempt.recordAcceptance(ctx, tx, n.EmailID, nil)
	if err != nil {
		return Decision{}, err
	}
	if !bound {
		return attempt.block(ctx, tx, reasonTagConflict)
	}
	if event.Type == resendhook.Delivered {
		if err := t.recordDelivery(ctx, tx, attempt.deliveryID, n.OccurredAt); err != nil {
			return Decision{}, err
		}
	}
	return Decision{Outcome: Applied, DeliveryID: attempt.deliveryID}, nil
}

func (t Tracker) validNotice(event resendhook.Notice) bool {
	n := event.Delivery
	return t.Recipients != nil && event.SourceID != "" && event.SourceID == t.Recipients.SourceID() &&
		resendhook.SupportsEventType(event.Type) && !n.OccurredAt.IsZero() &&
		mail.ValidResendEmailID(n.EmailID) && len(n.Recipient) > 0 &&
		(n.DeliveryID == "" || strict.ValidUUID(n.DeliveryID))
}

func (t Tracker) conflict(attempt lockedAttempt, n resendhook.Delivery) string {
	switch attempt.holdReason {
	case reasonSendConflict, reasonTagConflict, reasonEmailConflict, reasonRecipientConflict:
		return attempt.holdReason
	}
	switch {
	case n.DeliveryID != "" && n.DeliveryID != attempt.deliveryID:
		return reasonTagConflict
	case !t.Recipients.Match(attempt.recipient, n.Recipient):
		return reasonRecipientConflict
	case attempt.provider != "" && attempt.provider != resend.ProviderName,
		attempt.receiptEmailID != "" && attempt.receiptEmailID != n.EmailID,
		attempt.boundEmailID != "" && attempt.boundEmailID != n.EmailID:
		return reasonEmailConflict
	default:
		return ""
	}
}

func (a lockedAttempt) block(ctx context.Context, tx pgx.Tx, reason string) (Decision, error) {
	var err error
	if reason != a.holdReason {
		err = hold(ctx, tx, a.deliveryID, reason)
	}
	return Decision{Outcome: Blocked, DeliveryID: a.deliveryID, Reason: reason}, err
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
