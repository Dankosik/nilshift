package notes_test

import (
	"testing"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/service"
)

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
