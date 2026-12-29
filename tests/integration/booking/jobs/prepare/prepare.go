package prepare

import (
	"context"
	"embed"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/tests/integration/booking/jobs/intent"
)

//go:embed templates/*
var templateFiles embed.FS

type bookingTemplateData struct {
	ReservationID string
	Office        string
	Room          string
}

var templates = mustTemplates()

func mustTemplates() *mailtemplate.Set {
	set := new(mailtemplate.Set)
	if err := set.AddFS(templateFiles, intent.ConfirmationV1(), mailtemplate.Files{
		Subject: "templates/booking_confirmation.v1.subject.txt",
		Text:    "templates/booking_confirmation.v1.txt",
		HTML:    "templates/booking_confirmation.v1.html",
	}); err != nil {
		panic(err)
	}
	return set
}

const readSource = `SELECT email, office, room, still_eligible
	FROM app.booking_mail_source
	WHERE reservation_id = $1`

func CheckSourceAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "mail_source", "SELECT NOT EXISTS ("+readSource+" LIMIT 0)", nil)
}

func Prepare(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
	var (
		email    *string
		office   string
		room     string
		eligible bool
	)
	err := tx.QueryRow(ctx, readSource, d.SourceID).Scan(&email, &office, &room, &eligible)
	if errors.Is(err, pgx.ErrNoRows) {
		return mailworker.Cancel("reservation_inactive"), nil
	}
	if err != nil {
		return mailworker.Prepared{}, err
	}
	if !eligible {
		return mailworker.Cancel("room_access_revoked"), nil
	}
	if email == nil || strings.TrimSpace(*email) == "" {
		return mailworker.Retry(mailworker.ErrRecipientMissing), nil
	}
	return d.Render(templates, *email, bookingTemplateData{
		ReservationID: d.SourceID,
		Office:        office,
		Room:          room,
	})
}
