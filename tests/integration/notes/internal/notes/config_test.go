package notes_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/notes/internal/notes"
)

func TestCheckWithoutPool(t *testing.T) {
	if err := (notes.Notes{}).Check(t.Context()); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Check without a pool = %v, want ErrTarget", err)
	}
}

func TestRenameDeadlineBeforePostgres(t *testing.T) {
	c, err := service.Load[bearerapi.Config]("../../etc/notes.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Postgres = postgres.Config{}
	for _, ms := range []int64{550, 575, 600, 601} {
		c.TimeoutMillis = ms
		err := bearerapi.Run(t.Context(), notes.Options(), c, notes.Mount)
		if ms == 601 {
			if !errors.Is(err, postgres.ErrConfig) {
				t.Fatalf("positive work window failed before PostgreSQL validation: %v", err)
			}
		} else if !errors.Is(err, bearerapi.ErrConfig) {
			t.Errorf("%dms reached PostgreSQL validation: %v", ms, err)
		}
	}
}

func TestLoadsCheckedInConfig(t *testing.T) {
	c, err := service.Load[bearerapi.Config]("../../etc/notes.yaml")
	if err != nil {
		t.Fatalf("load notes.yaml: %v", err)
	}
	if c.Postgres.Database != "notes" || c.Postgres.User != "notes_app" || c.Identity.Audience != "notes-api" {
		t.Fatal("wrong owner or audience")
	}
	if _, err := service.Load[bearerapi.Config]("../../integration/notes.yaml"); err == nil {
		t.Fatal("accepted the public test profile for protected storage")
	}
}
