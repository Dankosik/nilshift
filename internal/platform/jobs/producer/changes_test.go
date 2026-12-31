package producer_test

import (
	"errors"
	"math"
	"testing"
	"uuid"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func TestEstimateReviseAndRevokeWithoutPool(t *testing.T) {
	var service Service
	manager := Employee{TenantID: uuid.New().String(), ID: uuid.New().String()}
	id := uuid.New().String()
	key := uuid.New().String()
	for _, change := range []Revision{
		{Revision: 3, AmountMinor: 61000},
		{EstimateID: id, Revision: 0, AmountMinor: 61000},
		{EstimateID: id, Revision: math.MaxInt64},
		{EstimateID: id, Revision: 3, AmountMinor: -1},
	} {
		if got, err := service.Revise(t.Context(), manager, key, change); !errors.Is(err, command.ErrInvalid) || got != (command.Result[Revision]{}) {
			t.Fatalf("invalid revision = %+v, %v", got, err)
		}
	}
	change := Revision{EstimateID: id, Revision: 3, AmountMinor: 0}
	if got, err := service.Revise(t.Context(), manager, key, change); !errors.Is(err, postgres.ErrTarget) || got != (command.Result[Revision]{}) {
		t.Fatalf("zero price without a pool = %+v, %v", got, err)
	}
	target := Revocation{EstimateID: id, EmployeeID: uuid.New().String()}
	if got, err := service.Revoke(t.Context(), manager, uuid.New().String(), target); !errors.Is(err, postgres.ErrTarget) || got != (command.Result[Revocation]{}) {
		t.Fatalf("unconfirmed revocation = %+v, %v", got, err)
	}
	if got, err := service.Revoke(t.Context(), manager, key, Revocation{EstimateID: id}); !errors.Is(err, command.ErrInvalid) || got != (command.Result[Revocation]{}) {
		t.Fatalf("empty revocation target = %+v, %v", got, err)
	}
}
