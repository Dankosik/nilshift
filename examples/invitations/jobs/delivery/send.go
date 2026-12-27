package delivery

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/resendhook"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

type Tracker struct {
	Recipients *resendhook.Recipients
	Client     *resend.Client
}

func (t Tracker) Outgoing() resendworker.Local {
	if t.Recipients == nil || t.Recipients.SourceID() == "" {
		return resendworker.Local{}
	}
	return resendworker.Local{CheckAccess: checkAccess, PrepareTx: t.prepareTx, BeforeMarkSentTx: t.recordSendReceiptTx}
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := prepare.CheckSourceAccess(ctx, pool); err != nil {
		return err
	}
	return jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.resend_attempts','SELECT')
		AND has_column_privilege('app.resend_attempts','hold_reason','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.resend_attempts',col,'INSERT'))
			FROM unnest(ARRAY['delivery_id','source_id','recipient']) AS col)
		AND has_table_privilege('app.resend_bindings','SELECT')
		AND has_table_privilege('app.resend_bindings','INSERT')
		AND has_table_privilege('app.mail_delivered','SELECT')
		AND has_table_privilege('app.mail_delivered','INSERT')`)
}

func (t Tracker) prepareTx(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
	prepared, err := prepare.Prepare(ctx, tx, d)
	to, _, ready := prepared.IsReady()
	if err != nil || !ready {
		return prepared, err
	}
	w, err := t.Recipients.Witness(to)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.resend_attempts (delivery_id,source_id,recipient)
		SELECT delivery_id,$2,$3 FROM app.mail_deliveries
		WHERE delivery_id=$1 AND status='pending' AND send_by>clock_timestamp()
		ON CONFLICT DO NOTHING`, d.ID, t.Recipients.SourceID(), w)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	var recipient resendhook.Witness
	var allowed, held bool
	err = tx.QueryRow(ctx, `SELECT recipient, authorized_at+interval '24 hours'>clock_timestamp(), hold_reason IS NOT NULL
		FROM app.resend_attempts WHERE delivery_id=$1 AND source_id=$2`, d.ID, t.Recipients.SourceID()).Scan(&recipient, &allowed, &held)
	if errors.Is(err, pgx.ErrNoRows) {
		return mailworker.Cancel("resend_not_authorized"), nil
	}
	if err != nil {
		return mailworker.Prepared{}, err
	}
	if !allowed {
		return mailworker.Cancel("expired"), nil
	}
	if held {
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	}
	if !t.Recipients.Match(recipient, w) {
		return mailworker.Cancel("recipient_changed"), nil
	}
	return prepared, nil
}

func (t Tracker) recordSendReceiptTx(ctx context.Context, tx pgx.Tx, deliveryID string, r mail.Receipt) error {
	var existing string
	if err := tx.QueryRow(ctx, `SELECT coalesce(provider_message_id,'') FROM app.mail_deliveries
		WHERE delivery_id=$1 FOR UPDATE`, deliveryID).Scan(&existing); err != nil {
		return err
	}
	if r.Provider == "resend" && !strings.ContainsAny(r.MessageID, " @") && (existing == "" || existing == r.MessageID) {
		ok, err := bind(ctx, tx, deliveryID, t.Recipients.SourceID(), r.MessageID)
		if err != nil || ok {
			return err
		}
	}
	if err := hold(ctx, tx, deliveryID, "send_conflict"); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries SET status='cancelled',last_error_code='send_conflict',finalized_at=now()
		WHERE delivery_id=$1 AND status='pending'`, deliveryID)
	return err
}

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
		WHERE delivery_id=$1 AND hold_reason IS DISTINCT FROM 'send_conflict'`, id, reason)
	return err
}
