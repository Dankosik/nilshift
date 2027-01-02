// Package resenddelivery tracks outbound Resend send authorizations and
// correlates inbound Resend delivery webhooks into durable acceptance and
// delivery evidence, holding conflicts for review.
package resenddelivery

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/webhook/resendhook"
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

// Outcome reports how Tracker.ApplyTx resolved a Resend webhook notice.
type Outcome string

const (
	// Applied indicates the notice recorded new acceptance or delivery evidence.
	Applied Outcome = "applied"
	// AlreadyApplied indicates equivalent or later evidence was already recorded.
	AlreadyApplied Outcome = "already_applied"
	// Blocked indicates a missing authorization, source mismatch, or witness/ID conflict held for review.
	Blocked Outcome = "blocked"
)

// Decision holds the outcome, matched delivery UUID (if any), and blocking
// reason returned by Tracker.ApplyTx.
type Decision struct {
	Outcome    Outcome
	DeliveryID string
	Reason     string
}

const (
	// ReasonNoAuthorizedAttempt reports that no app.resend_attempts row matched the notice's email or delivery ID.
	ReasonNoAuthorizedAttempt = "no_authorized_attempt"
	// ReasonInvalidSourceOrProjection reports that the notice failed source, event type, timestamp, or field checks.
	ReasonInvalidSourceOrProjection = "invalid_source_or_projection"
)

const (
	reasonSendConflict      = "send_conflict"
	reasonTagConflict       = "tag_conflict"
	reasonRecipientConflict = "recipient_conflict"
	reasonEmailConflict     = "email_conflict"
)

func isConflictHold(reason string) bool {
	switch reason {
	case reasonSendConflict, reasonTagConflict, reasonEmailConflict, reasonRecipientConflict:
		return true
	default:
		return false
	}
}

// ApplyTx validates event against t.Recipients, locks matching delivery
// attempts FOR UPDATE, binds the Resend email ID, and records acceptance and
// (for resendhook.Delivered) app.mail_delivered plus OnDeliveredTx inside tx.
// Conflicts hold the attempt row and return Outcome Blocked without error.
func (t Tracker) ApplyTx(ctx context.Context, tx pgx.Tx, event resendhook.Notice) (Decision, error) {
	if !t.validNotice(event) {
		return Decision{Outcome: Blocked, Reason: ReasonInvalidSourceOrProjection}, nil
	}
	delivery := event.Delivery
	lookup, err := t.lockAttemptTx(ctx, tx, delivery.DeliveryID, delivery.EmailID)
	if err != nil {
		return Decision{}, err
	}
	if lookup.blockedReason != "" {
		return Decision{Outcome: Blocked, Reason: lookup.blockedReason}, nil
	}
	attempt := lookup.attempt
	if reason := t.conflict(attempt, delivery); reason != "" {
		return attempt.blockTx(ctx, tx, reason)
	}
	if attempt.alreadySatisfies(event.Type) {
		return Decision{Outcome: AlreadyApplied, DeliveryID: attempt.deliveryID}, nil
	}
	bound, err := attempt.recordAcceptanceTx(ctx, tx, delivery.EmailID, nil)
	if err != nil {
		return Decision{}, err
	}
	if !bound {
		return attempt.blockTx(ctx, tx, reasonTagConflict)
	}
	if event.Type == resendhook.Delivered {
		if err := t.recordDeliveryTx(ctx, tx, attempt.deliveryID, delivery.OccurredAt); err != nil {
			return Decision{}, err
		}
	}
	return Decision{Outcome: Applied, DeliveryID: attempt.deliveryID}, nil
}

func (t Tracker) validNotice(event resendhook.Notice) bool {
	if t.Recipients == nil || event.SourceID == "" || event.SourceID != t.Recipients.SourceID() {
		return false
	}
	if !resendhook.SupportsEventType(event.Type) {
		return false
	}
	delivery := event.Delivery
	if delivery.OccurredAt.IsZero() || !mail.ValidResendEmailID(delivery.EmailID) || len(delivery.Recipient) == 0 {
		return false
	}
	return delivery.DeliveryID == "" || strict.ValidUUID(delivery.DeliveryID)
}

func (t Tracker) conflict(attempt lockedAttempt, delivery resendhook.Delivery) string {
	if isConflictHold(attempt.holdReason) {
		return attempt.holdReason
	}
	switch {
	case delivery.DeliveryID != "" && delivery.DeliveryID != attempt.deliveryID:
		return reasonTagConflict
	case !t.Recipients.Match(attempt.recipient, delivery.Recipient):
		return reasonRecipientConflict
	case attempt.conflictsWithEmail(delivery.EmailID):
		return reasonEmailConflict
	default:
		return ""
	}
}

func (t Tracker) recordDeliveryTx(ctx context.Context, tx pgx.Tx, deliveryID string, deliveredAt time.Time) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_delivered (delivery_id, delivered_at)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING`, deliveryID, deliveredAt)
	if err != nil || tag.RowsAffected() == 0 || t.OnDeliveredTx == nil {
		return err
	}
	fact := Delivered{DeliveryID: deliveryID, DeliveredAt: deliveredAt}
	err = tx.QueryRow(ctx, `SELECT delivery_key, source_kind, source_id
		FROM app.mail_deliveries
		WHERE delivery_id = $1`, deliveryID).Scan(&fact.DeliveryKey, &fact.SourceKind, &fact.SourceID)
	if err != nil {
		return err
	}
	return t.OnDeliveredTx(ctx, tx, fact)
}
