package postgres

import (
	"context"

	"example.com/backend/internal/platform/service/configerr"
)

// Checks pairs one-time startup schema verification with recurring runtime
// privilege checks. Both Schema and Access must be non-nil; otherwise Startup
// returns configerr.ErrAssembly and Ready returns false.
type Checks struct {
	// Schema verifies required tables, columns, or migration state at startup.
	Schema func(context.Context) error
	// Access verifies runtime privileges and primary connectivity.
	Access func(context.Context) error
}

// Startup runs Schema followed by Access, stopping on the first error or
// context cancellation.
func (c Checks) Startup(ctx context.Context) error {
	return c.run(ctx, c.Schema, c.Access)
}

// Ready runs Access without re-running Schema and reports whether it succeeded.
func (c Checks) Ready(ctx context.Context) bool {
	return c.run(ctx, c.Access) == nil
}

func (c Checks) run(ctx context.Context, checks ...func(context.Context) error) error {
	if c.Schema == nil || c.Access == nil {
		return configerr.ErrAssembly
	}
	for _, check := range checks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := check(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}
