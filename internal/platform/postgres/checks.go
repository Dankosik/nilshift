package postgres

import (
	"context"

	"example.com/backend/internal/platform/service/configerr"
)

type Checks struct {
	Schema func(context.Context) error
	Access func(context.Context) error
}

func (c Checks) Startup(ctx context.Context) error {
	return c.run(ctx, c.Schema, c.Access)
}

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
