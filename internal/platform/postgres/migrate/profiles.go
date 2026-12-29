package migrate

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

var checkName = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`)

func WithReceiptVerification(o Options) Options {
	return o.withCheck("receipts", "app", VerifyReceiptSQL)
}

func WithSessionVerification(o Options) Options {
	return o.withCheck("sessions", "app", VerifySessionsSQL)
}

func WithInboxVerification(o Options) Options {
	return o.withCheck("inbox", "worker", VerifyInboxSQL)
}

func (o Options) withCheck(name, role, query string) Options {
	o.Roles = slices.Clone(o.Roles)
	o.Extra = slices.Clone(o.Extra)
	o.Checks = slices.Clone(o.Checks)
	for _, check := range o.Checks {
		if check.Name == name && check.Requires == role && check.SQL == query {
			return o
		}
	}
	o.Checks = append(o.Checks, Check{Name: name, SQL: query, Requires: role})
	return o
}

func (o Options) validateProfile() error {
	if !postgres.ValidOwner(o.Owner) {
		return fmt.Errorf("invalid owner: %w", ErrSources)
	}
	seen := map[string]bool{indexCheckName: true, "runtime_roles": true}
	for i, check := range o.Checks {
		if !checkName.MatchString(check.Name) || seen[check.Name] || strings.TrimSpace(check.SQL) == "" {
			return fmt.Errorf("invalid or duplicate check at position %d: %w", i, ErrSources)
		}
		if check.Requires != "" && !slices.Contains(o.Roles, check.Requires) {
			return fmt.Errorf("missing role for %s: %w", check.Name, ErrSources)
		}
		seen[check.Name] = true
	}
	return validRoles(o.Roles, o.River != nil)
}
