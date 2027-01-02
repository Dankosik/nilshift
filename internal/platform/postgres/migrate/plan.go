package migrate

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

var (
	checkName            = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`)
	standardRoleProfiles = [][]string{
		{"app"},
		{"worker"},
		{"app", "worker"},
	}
	riverRoleProfiles = [][]string{
		{"worker"},
		{"app", "worker"},
		{"app", "worker", "webhook"},
	}
)

type preparedPlan struct {
	sources []source
	checks  []Check
}

func (p preparedPlan) fileNames() []string {
	names := make([]string, len(p.sources))
	for i, src := range p.sources {
		names[i] = src.name
	}
	return names
}

func (p preparedPlan) checkNames() []string {
	names := make([]string, 0, 1+len(p.checks))
	names = append(names, indexCheckName)
	for _, check := range p.checks {
		names = append(names, check.Name)
	}
	return names
}

// WithChecks returns a copy of o with checks appended, deduplicating identical
// parameterless checks.
func (o Options) WithChecks(checks ...Check) Options {
	o.Roles = slices.Clone(o.Roles)
	o.Extra = slices.Clone(o.Extra)
	o.checks = slices.Clone(o.checks)
	for _, check := range checks {
		if slices.ContainsFunc(o.checks, check.sameStaticCheck) {
			continue
		}
		o.checks = append(o.checks, check)
	}
	return o
}

// Plan validates o without connecting to PostgreSQL and returns the ordered
// migration filenames and postcondition check names.
func (o Options) Plan() (Plan, error) {
	prepared, err := o.prepare()
	if err != nil {
		return Plan{}, err
	}
	return Plan{
		Owner:  o.Owner,
		Roles:  slices.Clone(o.Roles),
		River:  o.River.Apply != nil,
		Files:  prepared.fileNames(),
		Checks: prepared.checkNames(),
	}, nil
}

func (o Options) prepare() (preparedPlan, error) {
	customChecks, err := o.resolveChecks()
	if err != nil {
		return preparedPlan{}, err
	}
	if err := o.validateProfile(customChecks); err != nil {
		return preparedPlan{}, err
	}
	sources, err := o.collectSources()
	if err != nil {
		return preparedPlan{}, err
	}
	return preparedPlan{
		sources: sources,
		checks:  o.postconditions(customChecks),
	}, nil
}

func (o Options) resolveChecks() ([]Check, error) {
	privileges := o.River.Privileges
	if o.River.Apply == nil {
		if !privileges.isZero() {
			return nil, fmt.Errorf("River privileges without Apply: %w", ErrSources)
		}
		return o.checks, nil
	}
	if privileges.Requires == "" {
		return nil, fmt.Errorf("missing required role for River privileges: %w", ErrSources)
	}
	return slices.Concat([]Check{privileges}, o.checks), nil
}

func (o Options) validateProfile(checks []Check) error {
	if !postgres.ValidOwner(o.Owner) {
		return fmt.Errorf("invalid owner: %w", ErrSources)
	}
	if err := validRoles(o.Roles, o.River.Apply != nil); err != nil {
		return err
	}
	seen := map[string]bool{indexCheckName: true, roleCheckName: true}
	for i, check := range checks {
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
	allowed := standardRoleProfiles
	if hasRiver {
		allowed = riverRoleProfiles
	}
	if slices.ContainsFunc(allowed, func(profile []string) bool {
		return slices.Equal(roles, profile)
	}) {
		return nil
	}
	if hasRiver {
		return fmt.Errorf("invalid Roles, River requires [worker], [app worker] or [app worker webhook]: %w", ErrSources)
	}
	return fmt.Errorf("invalid Roles, expected [app], [worker], or [app worker]: %w", ErrSources)
}

func (o Options) postconditions(custom []Check) []Check {
	checks := make([]Check, 0, 2+len(o.Extra)+len(custom))
	checks = append(checks, runtimeRolesCheck(o.Roles))
	if q := strings.TrimSpace(o.Base.VerifySQL); q != "" {
		checks = append(checks, Check{Name: "Base.VerifySQL", SQL: q})
	}
	for i, input := range o.Extra {
		if q := strings.TrimSpace(input.VerifySQL); q != "" {
			checks = append(checks, Check{Name: fmt.Sprintf("Extra[%d].VerifySQL", i), SQL: q})
		}
	}
	return append(checks, custom...)
}
