// Package trustassembly attaches an OIDC identity.Trust instance to a
// process proc.Scope so its background refresh and transport close during
// reverse-order shutdown.
package trustassembly

import (
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/proc"
)

// Attach opens an *identity.Trust from source and transfers its Close lifetime
// to life. On registration failure life.OwnClose releases the trust immediately.
func Attach(life *proc.Scope, source identity.TrustSource) (*identity.Trust, error) {
	trust, err := identity.OpenTrust(source)
	if err != nil {
		return nil, err
	}
	if err := life.OwnClose(trust.Close); err != nil {
		return nil, err
	}
	return trust, nil
}
