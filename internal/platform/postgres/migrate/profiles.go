package migrate

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

var checkName = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`)

// Receipts returns a postcondition Check verifying app.request_receipt schema,
// constraints, and least-privilege grants for the app role.
func Receipts() Check {
	return Check{Name: "receipts", Requires: "app", SQL: verifyReceiptSQL}
}

// Sessions returns a postcondition Check verifying app.identity_sessions and
// app.identity_session_revocations schema, indexes, and grants for the app role.
func Sessions() Check {
	return Check{Name: "sessions", Requires: "app", SQL: verifySessionsSQL}
}

// Inbox returns a postcondition Check verifying app.inbox and
// app.inbox_quarantine schema, defaults, and grants for the worker role.
func Inbox() Check {
	return Check{Name: "inbox", Requires: "worker", SQL: verifyInboxSQL}
}

// WithChecks returns a copy of o with checks appended, deduplicating identical
// parameterless checks.
func (o Options) WithChecks(checks ...Check) Options {
	o.Roles = slices.Clone(o.Roles)
	o.Extra = slices.Clone(o.Extra)
	o.checks = slices.Clone(o.checks)
	for _, check := range checks {
		if len(check.args) == 0 && slices.ContainsFunc(o.checks, func(existing Check) bool {
			return len(existing.args) == 0 && existing.Name == check.Name && existing.Requires == check.Requires && existing.SQL == check.SQL
		}) {
			continue
		}
		o.checks = append(o.checks, check)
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
	for i, check := range o.checks {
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
