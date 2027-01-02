package schema_test

import (
	"errors"
	"slices"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/mail/resenddelivery/schema"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestTrackedMailRetainsProductHistory(t *testing.T) {
	files := func(name string) fstest.MapFS {
		return fstest.MapFS{name: &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")}}
	}
	base := migrate.Input{FS: files("00001_river.sql")}
	mail := migrate.Input{FS: files("00002_letters.sql")}
	if _, err := schema.AppProducer("rentals", base, mail, files("00002_tracking.sql")).Plan(); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("reused mail migration number: %v", err)
	}
	plan, err := schema.AppProducer("rentals", base, mail, files("00003_tracking.sql")).Plan()
	if err != nil || !plan.River || !slices.Equal(plan.Roles, []string{"app", "worker"}) ||
		!slices.Equal(plan.Files, []string{"00001_river.sql", "00002_letters.sql", "00003_tracking.sql"}) {
		t.Fatalf("tracking plan %+v: %v", plan, err)
	}
	for _, want := range []string{
		"app.resend_attempts.worker_privileges",
		"app.resend_bindings.worker_privileges",
		"app.mail_delivered.worker_privileges",
		"app.resend_attempts.authorized_at.required",
		"app.resend_attempts.authorized_at.default",
	} {
		if !slices.Contains(plan.Checks, want) {
			t.Errorf("missing check %q in %v", want, plan.Checks)
		}
	}
}
