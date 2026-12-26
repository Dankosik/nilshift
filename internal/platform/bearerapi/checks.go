package bearerapi

import (
	"context"
	"fmt"

	"example.com/backend/internal/platform/service/configerr"
)

type Checks struct {
	Schema func(context.Context) error
	Access func(context.Context) error
}

func (c Checks) startup(ctx context.Context) error {
	if c.Schema == nil || c.Access == nil {
		return fmt.Errorf("schema and access checks required: %w", configerr.ErrAssembly)
	}
	if err := c.Schema(ctx); err != nil {
		return err
	}
	return c.Access(ctx)
}

func (c Checks) ready(ctx context.Context) bool {
	return c.Schema != nil && c.Access != nil && c.Access(ctx) == nil
}
