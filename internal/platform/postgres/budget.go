package postgres

import (
	"context"

	"example.com/backend/internal/platform/service/budget"
)

type WriteBudget struct{ budget.Write }

func DefaultWriteBudget() WriteBudget {
	return WriteBudget{Write: budget.DefaultWrite()}
}

func (b WriteBudget) Bind(timeoutMillis int64, observer Observer) (Operation, error) {
	if err := b.ValidateTimeout(timeoutMillis); err != nil {
		return Operation{}, err
	}
	if observer.Pool == nil {
		return Operation{}, ErrTarget
	}
	return Operation{Observer: observer, WriteBudget: b}, nil
}

func (b WriteBudget) Operation(observer Observer) Operation {
	if b.Validate() != nil {
		return Operation{}
	}
	return Operation{Observer: observer, WriteBudget: b}
}

func (db Operation) OperationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return budget.OperationContext(parent, db.Timeout)
}
