package migrate

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

var checkName = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`)

func Receipts() Check {
	return Check{Name: "receipts", Requires: "app", SQL: verifyReceiptSQL}
}

func Sessions() Check {
	return Check{Name: "sessions", Requires: "app", SQL: verifySessionsSQL}
}

func Inbox() Check {
	return Check{Name: "inbox", Requires: "worker", SQL: verifyInboxSQL}
}

func (o Options) WithChecks(checks ...Check) Options {
	o.Roles = slices.Clone(o.Roles)
	o.Extra = slices.Clone(o.Extra)
	o.Checks = slices.Clone(o.Checks)
	for _, check := range checks {
		if len(check.args) == 0 && slices.ContainsFunc(o.Checks, func(existing Check) bool {
			return len(existing.args) == 0 && existing.Name == check.Name && existing.Requires == check.Requires && existing.SQL == check.SQL
		}) {
			continue
		}
		o.Checks = append(o.Checks, check)
	}
	return o
}

func (o Options) validateProfile() error {
	if !postgres.ValidOwner(o.Owner) {
		return fmt.Errorf("invalid owner: %w", ErrSources)
	}
	if err := validRoles(o.Roles, o.River.Apply != nil); err != nil {
		return err
	}
	seen := map[string]bool{indexCheckName: true, roleCheckName: true}
	for i, check := range o.Checks {
		if !checkName.MatchString(check.Name) || seen[check.Name] || strings.TrimSpace(check.SQL) == "" {
			return fmt.Errorf("invalid or duplicate check at position %d: %w", i, ErrSources)
		}
		if check.Requires != "" && !slices.Contains(o.Roles, check.Requires) {
			return fmt.Errorf("missing role for %s: %w", check.Name, ErrSources)
		}
		seen[check.Name] = true
	}
	return nil
}

func validRoles(roles []string, hasRiver bool) error {
	if slices.Equal(roles, []string{"worker"}) || slices.Equal(roles, []string{"app", "worker"}) {
		return nil
	}
	if hasRiver {
		if slices.Equal(roles, []string{"app", "worker", "webhook"}) {
			return nil
		}
		return fmt.Errorf("invalid Roles, River requires [worker], [app worker] or [app worker webhook]: %w", ErrSources)
	}
	if slices.Equal(roles, []string{"app"}) {
		return nil
	}
	return fmt.Errorf("invalid Roles, expected [app], [worker], or [app worker]: %w", ErrSources)
}
