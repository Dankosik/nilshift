//go:build integration

package legacy

import (
	"errors"
	"testing"

	"example.com/backend/examples/notes/internal/notes"
)

func TestNoGrant(t *testing.T) {
	if s, err := Open(t.Context(), Config{}, nil); s != nil || !errors.Is(err, notes.ErrPermission) {
		t.Fatal("missing permission check was accepted")
	}
}
