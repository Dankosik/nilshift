package trustassembly

import (
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
)

func AttachTrust(life *proc.Scope, source identity.TrustSource) (*identity.Trust, error) {
	trust, err := identity.OpenTrust(source)
	if err != nil {
		return nil, err
	}
	if err := life.OwnClose(trust.Close); err != nil {
		return nil, err
	}
	return trust, nil
}
