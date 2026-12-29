package paymentschema

import (
	"embed"
	"io/fs"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

//go:embed publications.sql
var verifyPublications string

//go:embed profiles/*/*.sql
var profiles embed.FS

func LocalMigrations() migrate.Options {
	return migrationOptions(paymentstate.SettlementLocal)
}

func EventsMigrations() migrate.Options {
	return migrationOptions(paymentstate.SettlementEvents)
}

func profile(name, verify string) migrate.Input {
	files, err := fs.Sub(profiles, "profiles/"+name)
	if err != nil {
		return migrate.Input{}
	}
	return migrate.Input{FS: files, VerifySQL: verify}
}

func migrationOptions(expectedMode string) migrate.Options {
	verifyMode := "SELECT (SELECT mode FROM app.settlement_mode) = '" + expectedMode + "'"
	if expectedMode == paymentstate.SettlementEvents {
		verifyMode += " AND (" + verifyPublications + ")"
	}
	opts := jobsmigrate.AppProducer(paymentstate.Owner, migrate.Input{
		FS:        migrationFiles,
		VerifySQL: verifySQL + " AND " + paymentstate.AcceptanceChecksSQL,
	})
	opts.Extra = []migrate.Input{profile(expectedMode, verifyMode)}
	return migrate.WithReceiptVerification(opts)
}
