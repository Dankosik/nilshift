package main

import (
	"context"
	"os"
	"time"

	"example.com/backend/examples/payments/events/jobregistry"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/proc"
)

type Gateway struct{}

func (Gateway) Charge(_ context.Context, req payworker.ChargeRequest) (payworker.ChargeResult, error) {
	f, err := os.OpenFile("charge-"+req.PaymentID, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return payworker.ChargeResult{}, err
	}
	if err := f.Close(); err != nil {
		return payworker.ChargeResult{}, err
	}
	if req.PaymentToken == "hold" {
		var release [1]byte
		if _, err := os.Stdin.Read(release[:]); err != nil {
			return payworker.ChargeResult{}, err
		}
	}
	return processing(req.PaymentID), nil
}

func (Gateway) Status(_ context.Context, id string) (payworker.ChargeResult, bool, error) {
	result := processing(id)
	if _, err := os.Stat(id + ".settled"); err == nil {
		result.Status = payworker.StatusSucceeded
		result.PollAfter = 0
	}
	return result, true, nil
}

func processing(id string) payworker.ChargeResult {
	return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "rolling", ProviderChargeID: "chg_" + id, PollAfter: time.Hour}
}

func Open(context.Context, *proc.Scope) (payworker.Gateway, error) { return Gateway{}, nil }

func main() {
	assemble := payworker.LocalWorker
	switch os.Args[1] {
	case "local/bridge-worker":
		assemble = payworker.LocalBridgeWorker
	case "events/worker":
		assemble = jobregistry.PaymentWorker
	case "events/bridge-worker":
		assemble = jobregistry.PaymentBridgeWorker
	case "local/worker":
	default:
		panic("unknown test profile")
	}
	os.Args = append(os.Args[:1], os.Args[2:]...)
	payworker.WorkerCommand("", Open, assemble).Main()
}
