package resenddelivery

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

func bind(ctx context.Context, tx pgx.Tx, id, source, emailID string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.resend_bindings (delivery_id,source_id,email_id)
		VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`, id, source, emailID)
	if err != nil || tag.RowsAffected() == 1 {
		return err == nil, err
	}
	var owner string
	err = tx.QueryRow(ctx, `SELECT d.delivery_id::text FROM app.resend_bindings b
		JOIN app.mail_deliveries d USING(delivery_id)
		WHERE b.source_id=$1 AND b.email_id=$2 FOR UPDATE OF d`, source, emailID).Scan(&owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil || owner == id {
		return err == nil, err
	}
	return false, hold(ctx, tx, owner, reasonTagConflict)
}

func hold(ctx context.Context, tx pgx.Tx, id, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE app.resend_attempts SET hold_reason=$2
		WHERE delivery_id=$1 AND hold_reason IS DISTINCT FROM '`+reasonSendConflict+`'`, id, reason)
	return err
}
