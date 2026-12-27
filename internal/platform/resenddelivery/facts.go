package resenddelivery

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/resendhook"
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

const (
	ReasonNoAuthorizedAttempt       = "no_authorized_attempt"
	ReasonMissingProof              = "missing_proof"
	ReasonInvalidSourceOrProjection = "invalid_source_or_projection"
)

const (
	reasonSendConflict      = "send_conflict"
	reasonTagConflict       = "tag_conflict"
	reasonRecipientConflict = "recipient_conflict"
	reasonEmailConflict     = "email_conflict"
	reasonAwaitingBinding   = "awaiting_binding"
	reasonResendUnavailable = "resend_unavailable"
)

func blockedRedriveEffect(reason string) ingest.Effect {
	switch reason {
	case ReasonNoAuthorizedAttempt:
		return ingest.Unbound
	case ReasonMissingProof, ReasonInvalidSourceOrProjection:
		return ingest.Insufficient
	default:
		return ingest.Disputed
	}
}

type BindingMode bool

const (
	AwaitBinding         BindingMode = false
	VerifyMissingBinding BindingMode = true
)

type Observation struct {
	recipients      *resendhook.Recipients
	notice          resendhook.Delivery
	apiDeliveryID   string
	bindingRecovery Decision
}

type lockedAttempt struct {
	recipient      resendhook.Witness
	provider       string
	receiptEmailID string
	holdReason     string
	boundEmailID   string
	delivered      bool
}

var ErrUnconfirmed = errors.New("resend_delivery_unconfirmed")

func (t Tracker) PrepareStatus(ctx context.Context, deliveryID, emailID string) (Observation, error) {
	if t.Recipients == nil || t.Retrieve == nil || !strict.ValidUUID(deliveryID) || emailID == "" {
		return Observation{}, ErrUnconfirmed
	}
	email, err := t.Retrieve(ctx, emailID)
	if err != nil {
		return Observation{}, err
	}
	if email.LastEvent != "delivered" || (email.DeliveryID != "" && !strict.ValidUUID(email.DeliveryID)) {
		return Observation{}, ErrUnconfirmed
	}
	w, err := t.Recipients.Witness(email.Recipient)
	if err != nil {
		return Observation{}, err
	}
	return Observation{
		recipients:      t.Recipients,
		notice:          resendhook.Delivery{DeliveryID: deliveryID, EmailID: emailID, Recipient: w},
		apiDeliveryID:   email.DeliveryID,
		bindingRecovery: Decision{Outcome: Blocked, Reason: "missing_binding"},
	}, nil
}

func (t Tracker) Prepare(ctx context.Context, pool *pgxpool.Pool, sourceID string, n resendhook.Delivery, mode BindingMode) (Observation, error) {
	if t.Recipients == nil || sourceID != t.Recipients.SourceID() || sourceID == "" || n.OccurredAt.IsZero() || n.EmailID == "" ||
		(n.DeliveryID != "" && !strict.ValidUUID(n.DeliveryID)) {
		return Observation{}, nil
	}
	o := Observation{recipients: t.Recipients, notice: n, bindingRecovery: Decision{Outcome: Waiting, Reason: reasonAwaitingBinding}}
	if mode == AwaitBinding {
		return o, nil
	}
	o.bindingRecovery = Decision{Outcome: Blocked, Reason: ReasonMissingProof}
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
	if t.Retrieve == nil {
		return o, nil
	}
	email, err := t.Retrieve(ctx, n.EmailID)
	if err != nil {
		if !errors.Is(err, mail.ErrPermanent) {
			o.bindingRecovery = Decision{Outcome: Waiting, Reason: reasonResendUnavailable}
		}
		return o, ctx.Err()
	}
	if !strict.ValidUUID(email.DeliveryID) {
		return o, nil
	}
	o.apiDeliveryID = email.DeliveryID
	apiRecipient, err := t.Recipients.Witness(email.Recipient)
	if err == nil && o.apiDeliveryID == n.DeliveryID && t.Recipients.Match(recipient, apiRecipient) && t.Recipients.Match(n.Recipient, apiRecipient) {
		o.bindingRecovery = Decision{Outcome: Ready}
	}
	return o, nil
}

func (o Observation) AssessAndRecordHoldsTx(ctx context.Context, tx pgx.Tx) (Decision, error) {
	if o.recipients == nil {
		return Decision{Outcome: Blocked, Reason: ReasonInvalidSourceOrProjection}, nil
	}
	n := o.notice
	source := o.recipients.SourceID()
	var candidates []string
	err := tx.QueryRow(ctx, `SELECT ARRAY(
		SELECT d.delivery_id::text FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
		WHERE a.source_id=$1 AND d.delivery_id IN (
			(SELECT delivery_id FROM app.resend_bindings WHERE source_id=$1 AND email_id=$2),
			NULLIF($3::text,'')::uuid, NULLIF($4::text,'')::uuid)
		ORDER BY d.delivery_id FOR UPDATE OF d)`, source, n.EmailID, n.DeliveryID, o.apiDeliveryID).Scan(&candidates)
	if err != nil {
		return Decision{}, err
	}
	if len(candidates) == 0 {
		if n.DeliveryID == "" && o.bindingRecovery.Outcome == Waiting {
			return o.bindingRecovery, nil
		}
		return Decision{Outcome: Blocked, Reason: ReasonNoAuthorizedAttempt}, nil
	}
	if len(candidates) > 1 {
		for _, id := range candidates {
			if err := hold(ctx, tx, id, reasonTagConflict); err != nil {
				return Decision{}, err
			}
		}
		return Decision{Outcome: Blocked, Reason: reasonTagConflict}, nil
	}
	return o.assessAndHoldLocked(ctx, tx, candidates[0])
}

func (o Observation) assessAndHoldLocked(ctx context.Context, tx pgx.Tx, id string) (Decision, error) {
	var attempt lockedAttempt
	err := tx.QueryRow(ctx, `SELECT a.recipient,coalesce(d.provider_name,''),coalesce(d.provider_message_id,''),coalesce(a.hold_reason,''),
		coalesce(b.email_id,''), EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1)
		FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
		LEFT JOIN app.resend_bindings b USING(delivery_id)
		WHERE delivery_id=$1 AND a.source_id=$2`, id, o.recipients.SourceID()).Scan(
		&attempt.recipient, &attempt.provider, &attempt.receiptEmailID, &attempt.holdReason, &attempt.boundEmailID, &attempt.delivered)
	if err != nil {
		return Decision{}, err
	}
	decision, writeHold := o.assessAttempt(id, attempt)
	if writeHold {
		return decision, hold(ctx, tx, id, decision.Reason)
	}
	return decision, nil
}

func (o Observation) assessAttempt(id string, attempt lockedAttempt) (Decision, bool) {
	n := o.notice
	decision := Decision{Outcome: Ready}
	var writeHold bool
	switch {
	case attempt.holdReason == reasonSendConflict || attempt.holdReason == reasonTagConflict ||
		attempt.holdReason == reasonEmailConflict || attempt.holdReason == reasonRecipientConflict:
		decision = Decision{Outcome: Blocked, Reason: attempt.holdReason}
	case n.DeliveryID != "" && n.DeliveryID != id, o.apiDeliveryID != "" && o.apiDeliveryID != id:
		decision, writeHold = Decision{Outcome: Blocked, Reason: reasonTagConflict}, true
	case !o.recipients.Match(attempt.recipient, n.Recipient):
		decision, writeHold = Decision{Outcome: Blocked, Reason: reasonRecipientConflict}, true
	case attempt.provider != "" && attempt.provider != "resend", attempt.receiptEmailID != "" && attempt.receiptEmailID != n.EmailID,
		attempt.boundEmailID != "" && attempt.boundEmailID != n.EmailID:
		decision, writeHold = Decision{Outcome: Blocked, Reason: reasonEmailConflict}, true
	case attempt.delivered:
		decision = Decision{Outcome: AlreadyApplied}
	case attempt.receiptEmailID == "" && attempt.boundEmailID == "" && o.bindingRecovery.Outcome != Ready:
		decision, writeHold = o.bindingRecovery, true
	}
	decision.DeliveryID = id
	return decision, writeHold
}

func (o Observation) Apply(ctx context.Context, tx pgx.Tx) (Decision, error) {
	d, err := o.AssessAndRecordHoldsTx(ctx, tx)
	if err != nil || d.Outcome != Ready {
		return d, err
	}
	id := d.DeliveryID
	ok, err := bind(ctx, tx, id, o.recipients.SourceID(), o.notice.EmailID)
	if err != nil {
		return Decision{}, err
	}
	if !ok {
		d = Decision{Outcome: Blocked, DeliveryID: id, Reason: reasonEmailConflict}
		return d, hold(ctx, tx, id, d.Reason)
	}
	return record(ctx, tx, id, o.notice)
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
	if _, err := tx.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason=NULL WHERE delivery_id=$1
		AND hold_reason IN ('`+reasonAwaitingBinding+`','`+reasonResendUnavailable+`')`, id); err != nil {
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
