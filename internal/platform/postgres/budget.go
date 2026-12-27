package postgres

import (
	"context"

	"example.com/backend/internal/platform/service/budget"
)

type WriteBudget struct{ budget.Write }

func DefaultWriteBudget() WriteBudget {
	return WriteBudget{Write: budget.DefaultWrite()}
}

func (b WriteBudget) Operation(observer Observer) Operation {
	if b.Validate() != nil {
		return Operation{}
	}
	return Operation{
		Observer: observer, Timeout: b.Timeout, CommitReserve: b.CommitReserve,
		AcquireTimeout: b.AcquireTimeout, SlowAcquireThreshold: b.SlowAcquireThreshold,
	}
}

func (db Operation) OperationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return budget.OperationContext(parent, db.Timeout)
}
