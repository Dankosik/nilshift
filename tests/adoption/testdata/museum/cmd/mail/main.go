package main

import (
	"context"
	"errors"
	"html"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/museum/internal/platform/jobs"
	"example.org/museum/internal/platform/mail"
	"example.org/museum/internal/platform/mail/resendworker"
	"example.org/museum/internal/platform/mail/mailtemplate"
	"example.org/museum/internal/platform/mail/mailworker"
)

func main() {
	resendworker.Local{
		CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
			return jobs.CheckAccess(ctx, pool, "SELECT has_table_privilege('app.contacts','SELECT')")
		},
		PrepareTx: prepare,
	}.Command("museum", "etc/mail.yaml").Main()
}

func prepare(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
	if d.SourceKind != "exhibition" || d.Template != (mail.TemplateRef{Name: "renamed", Version: 1}) {
		return mailworker.Prepared{}, mailtemplate.ErrUnknown
	}
	var address string
	err := tx.QueryRow(ctx, "SELECT address FROM app.contacts WHERE exhibition=$1", d.SourceID).Scan(&address)
	if errors.Is(err, pgx.ErrNoRows) {
		return mailworker.Cancel("recipient_withdrawn"), nil
	}
	if err != nil {
		return mailworker.Prepared{}, err
	}
	body := "Review the current exhibition at https://museum.test/exhibitions/" + d.SourceID
	return mailworker.Ready(address, mailtemplate.Rendered{Subject: "Exhibition title changed", Text: body, HTML: html.EscapeString(body)}), nil
}
