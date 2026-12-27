package main

import (
	"errors"
	"testing"

	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/internal/demo"
	"example.com/backend/internal/platform/jobs"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/service"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	t.Parallel()
	c, err := service.Load[payworker.WorkerConfig]("worker.yaml")
	if err != nil {
		t.Fatalf("load worker.yaml: %v", err)
	}
	if c.Postgres.Database != "payments" || c.MaxWorkers != 2 {
		t.Fatalf("unexpected worker.yaml values: %+v", c)
	}
}

func TestWorkerCommandValidatesMaxWorkers(t *testing.T) {
	t.Parallel()
	command := payworker.WorkerCommand("worker.yaml", demo.Open, jobregistry.PaymentWorker)
	for _, bad := range []int{-1, 11} {
		if _, err := command.Assemble(t.Context(), nil, payworker.WorkerConfig{MaxWorkers: bad}, nil); !errors.Is(err, jobs.ErrConfig) {
			t.Fatalf("MaxWorkers=%d got %v, want jobs.ErrConfig", bad, err)
		}
	}
	if _, err := command.Assemble(t.Context(), nil, payworker.WorkerConfig{MaxWorkers: 2}, nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("valid config with nil pool got %v, want jobs.ErrAccess", err)
	}
}
