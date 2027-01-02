package producer

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail/mailjob"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/integration/invitations/jobs/intent"
	"example.com/backend/tests/integration/invitations/notice"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, notice.Mail) error, error) {
	return mailjob.Attach(extra, pool, intent.DeliverySpec)
}
