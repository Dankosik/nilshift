package notes_test

import (
	"testing"

	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/service"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	c, err := service.Load[notes.Config]("../../etc/notes.yaml")
	if err != nil {
		t.Fatalf("load notes.yaml: %v", err)
	}
	if c.Postgres == nil || c.Postgres.Database != "notes" || c.Cache == nil || c.Cache.User != "notes_display" {
		t.Fatalf("unexpected notes.yaml values: %+v", c)
	}
}
