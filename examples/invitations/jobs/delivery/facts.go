package delivery

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/resendhook"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/strict"
)

type Outcome string

const (
	Ready          Outcome = "ready"
	Applied        Outcome = "applied"
	AlreadyApplied Outcome = "already_applied"
	Blocked        Outcome = "blocked"
	Waiting        Outcome = "waiting"
)

type Decision struct {
	Outcome    Outcome
	DeliveryID string
	Reason     string
}

type Observation struct {
	recipients *resendhook.Recipients
	notice     resendhook.Delivery
	recovery   Decision
}

var ErrUnconfirmed = errors.New("resend_delivery_unconfirmed")

func (t Tracker) PrepareStatus(ctx context.Context, deliveryID, emailID string) (Observation, error) {
	if t.Recipients == nil || !strict.ValidUUID(deliveryID) || emailID == "" {
		return Observation{}, ErrUnconfirmed
	}
	email, err := t.Client.Retrieve(ctx, emailID)
	if err != nil {
		return Observation{}, err
	}
	if email.LastEvent != "delivered" || (email.DeliveryID != "" && email.DeliveryID != deliveryID) {
		return Observation{}, ErrUnconfirmed
	}
	w, err := t.Recipients.Witness(email.Recipient)
	if err != nil {
		return Observation{}, err
	}
	return Observation{
		recipients: t.Recipients,
		notice:     resendhook.Delivery{DeliveryID: deliveryID, EmailID: emailID, Recipient: w},
		recovery:   Decision{Outcome: Blocked, Reason: "missing_binding"},
	}, nil
}

func (t Tracker) Prepare(ctx context.Context, pool *pgxpool.Pool, sourceID string, n resendhook.Delivery, recoverLost bool) (Observation, error) {
	if t.Recipients == nil || sourceID != t.Recipients.SourceID() || sourceID == "" || n.OccurredAt.IsZero() || n.EmailID == "" ||
		(n.DeliveryID != "" && !strict.ValidUUID(n.DeliveryID)) {
		return Observation{}, nil
	}
	o := Observation{recipients: t.Recipients, notice: n, recovery: Decision{Outcome: Waiting, Reason: "awaiting_binding"}}
	if !recoverLost {
		return o, nil
	}
	o.recovery = Decision{Outcome: Blocked, Reason: "missing_proof"}
	if n.DeliveryID == "" {
		return o, nil
	}
	var recipient resendhook.Witness
	err := pool.QueryRow(ctx, `SELECT a.recipient FROM app.resend_attempts a JOIN app.mail_deliveries d USING(delivery_id)
		WHERE a.source_id=$1 AND a.delivery_id=$2 AND d.provider_message_id IS NULL
		AND NOT EXISTS (SELECT FROM app.resend_bindings WHERE source_id=$1 AND email_id=$3)`, sourceID, n.DeliveryID, n.EmailID).Scan(&recipient)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, nil
	}
	if err != nil {
		return Observation{}, err
	}
	if !t.Recipients.Match(recipient, n.Recipient) {
		return o, nil
	}
	email, err := t.Client.Retrieve(ctx, n.EmailID)
	if err != nil {
		if !errors.Is(err, mail.ErrPermanent) {
			o.recovery = Decision{Outcome: Waiting, Reason: "resend_unavailable"}
		}
		return o, ctx.Err()
	}
	apiRecipient, err := t.Recipients.Witness(email.Recipient)
	if err == nil && email.DeliveryID == n.DeliveryID && t.Recipients.Match(recipient, apiRecipient) && t.Recipients.Match(n.Recipient, apiRecipient) {
		o.recovery = Decision{Outcome: Applied}
	}
	return o, nil
}

func (o Observation) Inspect(ctx context.Context, tx pgx.Tx) (Decision, error) {
	if o.recipients == nil {
		return Decision{Outcome: Blocked, Reason: "invalid_source_or_projection"}, nil
	}
	n := o.notice
	source := o.recipients.SourceID()
	var candidates []string
	var tag *string
	if n.DeliveryID != "" {
		tag = &n.DeliveryID
	}
	err := tx.QueryRow(ctx, `SELECT ARRAY(
		SELECT d.delivery_id::text FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
		WHERE a.source_id=$1 AND d.delivery_id IN (
			(SELECT delivery_id FROM app.resend_bindings WHERE source_id=$1 AND email_id=$2),$3::uuid)
		ORDER BY d.delivery_id FOR UPDATE OF d)`, source, n.EmailID, tag).Scan(&candidates)
	if err != nil {
		return Decision{}, err
	}
	if len(candidates) == 0 {
		if n.DeliveryID == "" && o.recovery.Outcome == Waiting {
			return o.recovery, nil
		}
		return Decision{Outcome: Blocked, Reason: "no_authorized_attempt"}, nil
	}
	if len(candidates) > 1 {
		for _, id := range candidates {
			if err := hold(ctx, tx, id, "tag_conflict"); err != nil {
				return Decision{}, err
			}
		}
		return Decision{Outcome: Blocked, Reason: "tag_conflict"}, nil
	}
	return o.inspectLocked(ctx, tx, candidates[0])
}

func (o Observation) inspectLocked(ctx context.Context, tx pgx.Tx, id string) (Decision, error) {
	n := o.notice
	var recipient resendhook.Witness
	var provider, localID, holdReason, boundID string
	var delivered bool
	err := tx.QueryRow(ctx, `SELECT a.recipient,coalesce(d.provider_name,''),coalesce(d.provider_message_id,''),coalesce(a.hold_reason,''),
		coalesce(b.email_id,''), EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1)
		FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
		LEFT JOIN app.resend_bindings b USING(delivery_id)
		WHERE delivery_id=$1 AND a.source_id=$2`, id, o.recipients.SourceID()).Scan(&recipient, &provider, &localID, &holdReason, &boundID, &delivered)
	if err != nil {
		return Decision{}, err
	}
	switch {
	case holdReason == "send_conflict":
		return Decision{Outcome: Blocked, DeliveryID: id, Reason: holdReason}, nil
	case n.DeliveryID != "" && n.DeliveryID != id:
		return blocked(ctx, tx, id, "tag_conflict")
	case !o.recipients.Match(recipient, n.Recipient):
		return blocked(ctx, tx, id, "recipient_conflict")
	case (provider != "" && provider != "resend") || (localID != "" && localID != n.EmailID) || (boundID != "" && boundID != n.EmailID):
		return blocked(ctx, tx, id, "email_conflict")
	case delivered:
		return Decision{Outcome: AlreadyApplied, DeliveryID: id}, nil
	case localID == "" && boundID == "" && o.recovery.Outcome != Applied:
		result := o.recovery
		result.DeliveryID = id
		return result, hold(ctx, tx, id, result.Reason)
	}
	return Decision{Outcome: Ready, DeliveryID: id}, nil
}

func (o Observation) Apply(ctx context.Context, tx pgx.Tx) (Decision, error) {
	d, err := o.Inspect(ctx, tx)
	if err != nil || d.Outcome != Ready {
		return d, err
	}
	id := d.DeliveryID
	ok, err := bind(ctx, tx, id, o.recipients.SourceID(), o.notice.EmailID)
	if err != nil {
		return Decision{}, err
	}
	if !ok {
		return blocked(ctx, tx, id, "email_conflict")
	}
	return record(ctx, tx, id, o.notice)
}

func blocked(ctx context.Context, tx pgx.Tx, id, reason string) (Decision, error) {
	return Decision{Outcome: Blocked, DeliveryID: id, Reason: reason}, hold(ctx, tx, id, reason)
}

func record(ctx context.Context, tx pgx.Tx, id string, n resendhook.Delivery) (Decision, error) {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries SET provider_name='resend',provider_message_id=$2,
		status=CASE WHEN status='pending' THEN 'sent' ELSE status END,
		last_error_code=CASE WHEN status='pending' THEN NULL ELSE last_error_code END,
		finalized_at=CASE WHEN status='pending' THEN now() ELSE finalized_at END
		WHERE delivery_id=$1 AND (status='pending' OR provider_message_id IS NULL)`, id, n.EmailID)
	if err != nil {
		return Decision{}, err
	}
	if _, err := tx.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason=NULL WHERE delivery_id=$1 AND hold_reason IN ('awaiting_binding','resend_unavailable')`, id); err != nil {
		return Decision{}, err
	}
	var at *time.Time
	if !n.OccurredAt.IsZero() {
		at = &n.OccurredAt
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_delivered(delivery_id,delivered_at) VALUES($1,$2)
		ON CONFLICT DO NOTHING`, id, at)
	if err != nil {
		return Decision{}, err
	}
	if tag.RowsAffected() == 0 {
		return Decision{Outcome: AlreadyApplied, DeliveryID: id}, nil
	}
	return Decision{Outcome: Applied, DeliveryID: id}, nil
}
