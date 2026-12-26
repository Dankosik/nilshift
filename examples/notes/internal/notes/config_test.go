package notes_test

import (
	"errors"
	"testing"

	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
)

func TestCheckWithoutPool(t *testing.T) {
	if err := (notes.Notes{}).Check(t.Context()); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Check without a pool = %v, want ErrTarget", err)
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
