package paymentschema

import (
	"io/fs"

	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

func stripeNoticeMigration() migrate.Input {
	files, err := fs.Sub(profiles, "profiles/stripe")
	if err != nil {
		return migrate.Input{}
	}
	return migrate.Input{FS: files, VerifySQL: schema.VerifyRecoverySQL}
}
