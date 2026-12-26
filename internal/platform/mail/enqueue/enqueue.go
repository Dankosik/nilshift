package mailenqueue

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	Kind  = "mail_send_v1"
	Queue = "mail"

	AccessSQL = enqueue.InsertAccess + `
	AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'INSERT'))
		FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
			'template_name','template_version','send_by']) AS col)`
)

var (
	ErrInvalid   = errors.New("mail_spec_invalid")
	templateName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
)

type Args struct {
	DeliveryID string    `json:"delivery_id"`
	RetryAt    time.Time `json:"-"`
}

func (Args) Kind() string { return Kind }

func (Args) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

type Spec struct {
	DeliveryKey     string
	SourceKind      string
	SourceID        string
	TemplateName    string
	TemplateVersion int64
	SendBy          time.Time
}

func (s Spec) Validate() error {
	switch {
	case !strict.CleanBounded(s.DeliveryKey, 256):
		return fmt.Errorf("DeliveryKey: %w", ErrInvalid)
	case !strict.CleanBounded(s.SourceKind, 64):
		return fmt.Errorf("SourceKind: %w", ErrInvalid)
	case !strict.ValidUUID(s.SourceID):
		return fmt.Errorf("SourceID: %w", ErrInvalid)
	case !templateName.MatchString(s.TemplateName):
		return fmt.Errorf("TemplateName: %w", ErrInvalid)
	case s.TemplateVersion < 1:
		return fmt.Errorf("TemplateVersion: %w", ErrInvalid)
	case s.SendBy.IsZero():
		return fmt.Errorf("SendBy: %w", ErrInvalid)
	}
	return nil
}

func RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec) (created bool, err error) {
	if tx == nil || client == nil {
		return false, fmt.Errorf("missing transaction or River client: %w", ErrInvalid)
	}
	if err := spec.Validate(); err != nil {
		return false, err
	}
	deliveryID := uuid.NewV7().String()
	tag, err := tx.Exec(ctx, `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT DO NOTHING`,
		deliveryID, spec.DeliveryKey, spec.SourceKind, spec.SourceID,
		spec.TemplateName, spec.TemplateVersion, spec.SendBy.UTC())
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if _, err := client.InsertTx(ctx, tx, Args{DeliveryID: deliveryID}, nil); err != nil {
		return false, err
	}
	return true, nil
}
