package postgres

import (
	"context"

	"example.com/backend/internal/platform/service/budget"
)

// WriteBudget pairs a write timeout budget with PostgreSQL operation binding.
type WriteBudget struct{ budget.Write }

// DefaultWriteBudget returns the platform default write budget.
func DefaultWriteBudget() WriteBudget {
	return WriteBudget{Write: budget.DefaultWrite()}
}

// Bind validates b against timeoutMillis and requires a non-nil observer.Pool
// before returning a bound Operation.
func (b WriteBudget) Bind(timeoutMillis int64, observer Observer) (Operation, error) {
	if err := b.ValidateTimeout(timeoutMillis); err != nil {
		return Operation{}, err
	}
	if observer.Pool == nil {
		return Operation{}, ErrTarget
	}
	return Operation{Observer: observer, WriteBudget: b}, nil
}

// Operation binds observer to b when b is valid, returning the zero Operation
// if b fails validation.
func (b WriteBudget) Operation(observer Observer) Operation {
	if b.Validate() != nil {
		return Operation{}
	}
	return Operation{Observer: observer, WriteBudget: b}
}

// OperationContext derives a child context bounded by db.Timeout.
func (db Operation) OperationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return budget.OperationContext(parent, db.Timeout)
}
