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
	if c.Schema == nil || c.Access == nil {
		return configerr.ErrAssembly
	}
	if err := c.Schema(ctx); err != nil {
		return err
	}
	return c.Access(ctx)
}

func (c Checks) Ready(ctx context.Context) bool {
	return c.Schema != nil && c.Access != nil && c.Access(ctx) == nil
}
