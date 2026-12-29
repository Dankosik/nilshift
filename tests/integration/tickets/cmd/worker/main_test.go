package main

import (
	"testing"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/service"
)

func TestWorkerConfig(t *testing.T) {
	cfg, err := service.Load[jobs.Config]("worker.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Postgres.Database != "tickets" || cfg.Postgres.User != "tickets_worker" {
		t.Fatal("expected the dedicated tickets worker role and database")
	}
}
