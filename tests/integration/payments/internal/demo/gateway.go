package demo

import (
	"context"
	"strings"

	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/proc"
)

type Gateway struct{}

func (Gateway) Charge(_ context.Context, req payworker.ChargeRequest) (payworker.ChargeResult, error) {
	if strings.HasPrefix(req.PaymentToken, "tok_decline_") {
		return payworker.ChargeResult{
			Status:           payworker.StatusDeclined,
			ProviderName:     "demo",
			ProviderChargeID: "chg_" + req.PaymentID,
			DeclineCode:      "card_declined",
		}, nil
	}
	return payworker.ChargeResult{
		Status:           payworker.StatusSucceeded,
		ProviderName:     "demo",
		ProviderChargeID: "chg_" + req.PaymentID,
	}, nil
}

func (Gateway) Status(context.Context, payworker.Inquiry) (payworker.ChargeResult, bool, error) {
	return payworker.ChargeResult{}, false, nil
}

func Open(context.Context, *proc.Scope) (payworker.Gateway, error) { return Gateway{}, nil }
