package audit

import (
	"context"
	"embed"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox/consume"
	"example.com/backend/tests/integration/invitations/events/contract"
)

//go:embed *.sql
var MigrationsFS embed.FS

func Handler() inbox.Handler {
	return inbox.Handle("audit", contract.DecodeCreated, record)
}

func record(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, created contract.InvitationCreated) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitation_created (logical_consumer,event_id,invitation_id)
        VALUES ($1,$2,$3)`, d.LogicalConsumer, id.ID, created.InvitationID)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("missing invitation audit entry")
	}
	return err
}
