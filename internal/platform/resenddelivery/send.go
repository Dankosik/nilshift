package resenddelivery

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/webhook/resendhook"
)

type Tracker struct {
	Recipients *resendhook.Recipients
	Retrieve   func(context.Context, string) (resend.Email, error)
}

type Local struct {
	CheckAccess func(context.Context, *pgxpool.Pool) error
	PrepareTx   func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
}

func (t Tracker) Outgoing(source Local, sender *resend.Client) resendworker.Local {
	if t.Recipients == nil || t.Recipients.SourceID() == "" || sender == nil || source.CheckAccess == nil || source.PrepareTx == nil {
		return resendworker.Local{}
	}
	return resendworker.Local{
		CheckAccess: source.checkAccess,
		PrepareTx: func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
			prepared, err := source.PrepareTx(ctx, tx, d)
			if _, _, ready := prepared.IsReady(); err != nil || !ready {
				return prepared, err
			}
			msg, err := prepared.Message(d)
			if err != nil {
				return mailworker.Prepared{}, mailtemplate.ErrInvalid
			}
			return t.authorize(ctx, tx, prepared, sender.Resolve(msg))
		},
		BeforeMarkSentTx: t.recordSendReceiptTx,
	}
}

func (l Local) checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := l.CheckAccess(ctx, pool); err != nil {
		return err
	}
	return jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.resend_attempts','SELECT')
		AND has_column_privilege('app.resend_attempts','hold_reason','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.resend_attempts',col,'INSERT'))
			FROM unnest(ARRAY['delivery_id','source_id','recipient','request_witness']) AS col)
		AND has_table_privilege('app.resend_bindings','SELECT')
		AND has_table_privilege('app.resend_bindings','INSERT')
		AND has_table_privilege('app.mail_delivered','SELECT')
		AND has_table_privilege('app.mail_delivered','INSERT')`)
}

func (t Tracker) authorize(ctx context.Context, tx pgx.Tx, prepared mailworker.Prepared, msg mail.Message) (mailworker.Prepared, error) {
	w, err := t.Recipients.Witness(msg.To)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	request, err := t.Recipients.RequestWitness(msg)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.resend_attempts (delivery_id,source_id,recipient,request_witness)
		SELECT delivery_id,$2,$3,$4 FROM app.mail_deliveries
		WHERE delivery_id=$1 AND status='pending' AND send_by>clock_timestamp()
		ON CONFLICT DO NOTHING`, msg.DeliveryID, t.Recipients.SourceID(), w, request)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	var recipient, original resendhook.Witness
	var held bool
	var expiry, dbNow time.Time
	start := time.Now()
	err = tx.QueryRow(ctx, `SELECT recipient, request_witness, authorized_at+interval '24 hours', statement_timestamp(), hold_reason IS NOT NULL
		FROM app.resend_attempts WHERE delivery_id=$1 AND source_id=$2`, msg.DeliveryID, t.Recipients.SourceID()).Scan(&recipient, &original, &expiry, &dbNow, &held)
	if errors.Is(err, pgx.ErrNoRows) {
		return mailworker.Cancel("resend_not_authorized"), nil
	}
	if err != nil {
		return mailworker.Prepared{}, err
	}
	if !expiry.After(dbNow) {
		return mailworker.Cancel("expired"), nil
	}
	if held {
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	}
	if !t.Recipients.Match(recipient, w) {
		return mailworker.Cancel("recipient_changed"), nil
	}
	if !t.Recipients.Match(original, request) {
		reason := "request_changed"
		if len(original) == 0 {
			reason = "missing_request"
		}
		return mailworker.Cancel(reason), hold(ctx, tx, msg.DeliveryID, reason)
	}
	return prepared.WithSendDeadline(start.Add(expiry.Sub(dbNow))), nil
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
	if err := hold(ctx, tx, deliveryID, reasonSendConflict); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries SET status='cancelled',last_error_code='`+reasonSendConflict+`',finalized_at=now()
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
		WHERE delivery_id=$1 AND hold_reason IS DISTINCT FROM '`+reasonSendConflict+`'`, id, reason)
	return err
}
