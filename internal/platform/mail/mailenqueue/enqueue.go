// Package mailenqueue records transactional email delivery rows in
// app.mail_deliveries and enqueues their River send jobs in the caller's
// transaction.
package mailenqueue

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/internal/privileges"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// Kind is the River job kind for mail delivery jobs.
	Kind = "mail_send_v1"
	// Queue is the River queue dedicated to mail delivery jobs.
	Queue = "mail"

	// DeliveryAccess is a PostgreSQL boolean expression verifying INSERT privileges on producer columns of app.mail_deliveries.
	DeliveryAccess = `(SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'INSERT'))
		FROM unnest(ARRAY[` + privileges.DeliveryInsertColumns + `]) AS col)`

	maxDeliveryKeyBytes = 256
	maxSourceKindBytes  = 64
)

var (
	// ErrInvalid indicates a nil transaction/client or invalid Spec field.
	ErrInvalid = errors.New("mail_spec_invalid")
	// ErrNotCreated indicates an app.mail_deliveries row with the same DeliveryKey already exists; no River job was inserted.
	ErrNotCreated = errors.New("mail_delivery_not_created")
)

// Args is the River job payload identifying an app.mail_deliveries row.
type Args struct {
	DeliveryID string `json:"delivery_id"`
	// RetryAt carries a computed in-memory wake time for Worker.NextRetry and is not serialized.
	RetryAt time.Time `json:"-"`
}

// Kind returns Kind.
func (Args) Kind() string { return Kind }

// InsertOpts routes mail delivery jobs to Queue.
func (Args) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

// Spec describes a transactional email delivery obligation to record atomically
// with product state.
type Spec struct {
	// DeliveryKey uniquely identifies this delivery obligation across retries (max 256 bytes).
	DeliveryKey string
	// SourceKind identifies the owning domain entity kind (max 64 bytes).
	SourceKind string
	// SourceID is the UUID of the domain record used to render the email.
	SourceID string
	// Template selects the template name and version used to render the email.
	Template mail.TemplateRef
	// SendBy is the non-zero deadline after which workers cancel the pending delivery as expired.
	SendBy time.Time
}

// Validate checks all Spec fields and Template bounds, wrapping ErrInvalid on failure.
func (s Spec) Validate() error {
	switch {
	case !strict.CleanBounded(s.DeliveryKey, maxDeliveryKeyBytes):
		return fmt.Errorf("DeliveryKey: %w", ErrInvalid)
	case !strict.CleanBounded(s.SourceKind, maxSourceKindBytes):
		return fmt.Errorf("SourceKind: %w", ErrInvalid)
	case !strict.ValidUUID(s.SourceID):
		return fmt.Errorf("SourceID: %w", ErrInvalid)
	case s.SendBy.IsZero():
		return fmt.Errorf("SendBy: %w", ErrInvalid)
	}
	if err := s.Template.Validate(); err != nil {
		return fmt.Errorf("%w: %w", err, ErrInvalid)
	}
	return nil
}

// RecordTx validates spec, inserts a pending app.mail_deliveries row with a new
// UUIDv7 delivery_id using ON CONFLICT DO NOTHING, and enqueues the matching
// River job in tx. Duplicate delivery keys return ErrNotCreated without
// inserting a job.
func RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec) error {
	if tx == nil || client == nil {
		return fmt.Errorf("missing transaction or River client: %w", ErrInvalid)
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	deliveryID := uuid.NewV7().String()
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT DO NOTHING`,
		deliveryID, spec.DeliveryKey, spec.SourceKind, spec.SourceID,
		spec.Template.Name, spec.Template.Version, spec.SendBy.UTC())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotCreated
	}
	_, err = client.InsertTx(ctx, tx, Args{DeliveryID: deliveryID}, nil)
	return err
}
