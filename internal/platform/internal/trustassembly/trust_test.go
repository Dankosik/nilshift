package trustassembly_test

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/proc"
)

func TestTrustVerifiesUntilDrainCompletes(t *testing.T) {
	t.Parallel()
	issuer := bearertest.NewIssuer(t)
	source := issuer.TrustSource(t)
	profile := identity.Profile{ClientID: "web", Audience: "orders"}
	token := issuer.AccessToken(t, profile, "alice", "orders.read")
	var trust *identity.Trust
	var duringDrain identity.Access
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		trust, err = trustassembly.Attach(life, source)
		if err != nil {
			return err
		}
		return life.OnDrain(func(ctx context.Context) error {
			access, err := trust.Access(ctx, token, profile)
			duringDrain = access
			return err
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	if err := resources.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if duringDrain.Subject != "alice" {
		t.Fatal("drain lost the verified caller")
	}
	if access, err := trust.Access(t.Context(), token, profile); !errors.Is(err, identity.ErrUnavailable) || access != (identity.Access{}) {
		t.Fatalf("cached signing keys still usable after release, error = %v", err)
	}
}

func TestAttachRejectsInvalidSourceAndScope(t *testing.T) {
	t.Parallel()
	issuer := bearertest.NewIssuer(t)
	source := issuer.TrustSource(t)

	if trust, err := trustassembly.Attach(nil, source); trust != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("nil scope = (%v, %v), want nil and ErrRegistration", trust, err)
	}

	var sealed *proc.Scope
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		sealed = life
		if trust, err := trustassembly.Attach(life, identity.TrustSource{}); trust != nil || !errors.Is(err, identity.ErrConfig) {
			t.Fatalf("invalid source = (%v, %v), want nil and ErrConfig", trust, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resources.Close(t.Context()) })

	if trust, err := trustassembly.Attach(sealed, source); trust != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("sealed scope = (%v, %v), want nil and ErrRegistration", trust, err)
	}
}
