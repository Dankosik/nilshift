package command_test

import (
	"errors"
	"math"
	"testing"
	"uuid"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func TestExplicitRenameWithoutPool(t *testing.T) {
	service := Service{DB: postgres.DefaultWriteBudget().Operation(postgres.Observer{})}
	editor := Editor{TenantID: uuid.New().String(), AccountID: uuid.New().String()}
	key := uuid.New().String()
	input := Rename{HallID: uuid.New().String(), ExpectedRevision: 4, Name: "Atrium"}

	refuse := func(actor Editor, request Rename, want error) {
		t.Helper()
		got, outcome, err := service.Rename(t.Context(), actor, key, request)
		if !errors.Is(err, want) || got != (Confirmation{}) || outcome != "" {
			t.Fatalf("unconfirmed change returned %+v, %q, %v, want %v", got, outcome, err, want)
		}
	}
	refuse(editor, input, postgres.ErrTarget)
	refuse(Editor{}, input, command.ErrInvalid)
	refuse(editor, Rename{ExpectedRevision: 4, Name: "Atrium"}, command.ErrInvalid)
	refuse(editor, Rename{HallID: input.HallID, ExpectedRevision: 4, Name: " "}, command.ErrInvalid)
	refuse(editor, Rename{HallID: input.HallID, ExpectedRevision: math.MaxInt64, Name: "Atrium"}, command.ErrInvalid)
}
