package trustassembly_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/proc"
)

func TestAttachedTrustClosesWithScope(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	source := issuer.TrustSource(t)
	var trust *identity.Trust
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		trust, err = trustassembly.AttachTrust(life, source)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatalf("trust before scope close: %v", err)
	}
	if err := resources.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("trust after scope close: %v", err)
	}
}
