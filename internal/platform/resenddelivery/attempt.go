package resenddelivery

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func bind(ctx context.Context, tx pgx.Tx, id, source, emailID string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.resend_bindings (delivery_id,source_id,email_id)
		VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`, id, source, emailID)
	if err != nil || tag.RowsAffected() == 1 {
		return err == nil, err
	}
	var matches bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.resend_bindings
		WHERE delivery_id=$1 AND source_id=$2 AND email_id=$3)`, id, source, emailID).Scan(&matches)
	return matches, err
}

func hold(ctx context.Context, tx pgx.Tx, id, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason=$2
		WHERE delivery_id=$1 AND hold_reason IS DISTINCT FROM '`+reasonSendConflict+`'`, id, reason)
	return err
}
