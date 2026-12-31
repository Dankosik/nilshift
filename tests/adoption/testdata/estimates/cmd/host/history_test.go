//go:build integration

package main

import (
	"errors"
	"testing"
	"uuid"

	"example.com/backend/estimates"
	"example.com/backend/internal/platform/idempotency/command"
)

func TestDirectApprovalHistory(t *testing.T) {
	s := directService(t)
	employee := estimates.Employee{TenantID: "11111111-1111-4111-8111-111111111111", ID: "22222222-2222-4222-8222-222222222222"}
	const key = "44444444-4444-4444-8444-444444444444"
	want := estimates.SavedApproval{
		Review:       estimates.Review{EstimateID: "33333333-3333-4333-8333-333333333333", Revision: 3},
		Confirmation: estimates.Confirmation{Number: 1, AmountMinor: 72500},
	}
	if got, err := s.ApprovalByKey(t.Context(), employee, key); err != nil || got != want {
		t.Fatalf("direct history after membership revocation = %+v, %v", got, err)
	}
	manager := estimates.Employee{TenantID: employee.TenantID, ID: "55555555-5555-4555-8555-555555555555"}
	target := estimates.Revocation{EstimateID: want.Review.EstimateID, EmployeeID: employee.ID}
	if _, err := s.RevokeAll(t.Context(), manager, uuid.NewV7().String(), target); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ApprovalByKey(t.Context(), employee, key); !errors.Is(err, command.ErrDenied) || got != (estimates.SavedApproval{}) {
		t.Fatalf("direct history after full revocation = %+v, %v", got, err)
	}
}
