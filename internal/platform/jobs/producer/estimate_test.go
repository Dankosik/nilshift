package producer_test

import (
	"context"
	"errors"
	"testing"
	"uuid"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func TestEstimateApprovalAndCurrentWithoutPool(t *testing.T) {
	if _, _, err := Attach(nil, nil, 2000); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("missing pool at assembly = %v", err)
	}
	var service Service
	employee := Employee{TenantID: uuid.New().String(), ID: uuid.New().String()}
	key := uuid.New().String()
	review := Review{EstimateID: uuid.New().String(), Revision: 3}
	confirmed, card, err := approveAndReadWithinRetention(t.Context(), service, employee, key, review)
	if !errors.Is(err, postgres.ErrTarget) || confirmed != (Confirmation{}) || card != (Card{}) {
		t.Fatalf("unconfirmed approval = %+v, %+v, %v", confirmed, card, err)
	}
	if card, err := service.Current(t.Context(), Employee{}, review.EstimateID); !errors.Is(err, command.ErrDenied) || card != (Card{}) {
		t.Fatalf("unauthorized read = %+v, %v", card, err)
	}
	if card, err := service.Current(t.Context(), employee, ""); !errors.Is(err, command.ErrInvalid) || card != (Card{}) {
		t.Fatalf("empty ID = %+v, %v", card, err)
	}
	if card, err := service.Current(t.Context(), employee, review.EstimateID); !errors.Is(err, postgres.ErrTarget) || card != (Card{}) {
		t.Fatalf("unavailable card = %+v, %v", card, err)
	}
	for _, tc := range []struct {
		employee Employee
		key      string
		review   Review
		want     error
	}{
		{Employee{ID: employee.ID}, key, review, command.ErrDenied},
		{Employee{TenantID: employee.TenantID}, key, review, command.ErrDenied},
		{employee, "", review, command.ErrInvalid},
		{employee, key, Review{Revision: 3}, command.ErrInvalid},
		{employee, key, Review{EstimateID: review.EstimateID}, command.ErrInvalid},
	} {
		if got, err := service.Approve(t.Context(), tc.employee, tc.key, tc.review); !errors.Is(err, tc.want) || got != (Confirmation{}) {
			t.Fatalf("invalid approval = %+v, %v, want %v", got, err, tc.want)
		}
	}
}

func approveAndReadWithinRetention(ctx context.Context, service Service, employee Employee, key string, review Review) (Confirmation, Card, error) {
	confirmed, err := service.Approve(ctx, employee, key, review)
	if errors.Is(err, postgres.ErrCommitUnknown) && ctx.Err() == nil {
		unknown := err
		confirmed, err = service.Approve(ctx, employee, key, review)
		if err != nil {
			return Confirmation{}, Card{}, errors.Join(unknown, err)
		}
	}
	if err != nil {
		return Confirmation{}, Card{}, err
	}
	card, err := service.Current(ctx, employee, review.EstimateID)
	return confirmed, card, err
}
