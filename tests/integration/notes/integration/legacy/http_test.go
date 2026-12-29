//go:build integration

package legacy

import (
	"errors"
	"testing"

	"example.com/backend/tests/integration/notes/internal/notes"
)

func TestNoGrant(t *testing.T) {
	if err := new(ServiceContext).run(t.Context()); !errors.Is(err, notes.ErrPermission) {
		t.Fatal("missing permission check was accepted")
	}
}
